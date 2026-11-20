"""Batch-layer analytics over the HDFS Parquet archive."""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streaming.metrics import f1, ratio
from streaming.rules import RULE_TARGETS
from streaming.schema import enrich

HOUR_MS = 3_600_000


def utc_date(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")


def load_events(spark: SparkSession, path: str, since_ms: int, until_ms: int) -> DataFrame:
    """Events in [since_ms, until_ms), pruned to the date partitions that can contain them."""
    df = spark.read.parquet(path)
    in_range = (
        (F.col("date").cast("string") >= utc_date(since_ms))
        & (F.col("date").cast("string") <= utc_date(until_ms))
        & (F.col("timestamp") >= since_ms)
        & (F.col("timestamp") < until_ms)
    )
    return enrich(df.where(in_range))


def hourly_volume(events: DataFrame) -> list[dict]:
    rows = (
        events.groupBy(F.date_trunc("hour", "event_time").alias("hour_ts"), "source")
        .agg(
            F.count(F.lit(1)).alias("events"),
            F.sum("amount").alias("volume"),
            F.sum(F.col("is_injected").cast("int")).alias("injected"),
            F.approx_count_distinct("sender").alias("senders"),
        )
        .withColumn("hour", F.unix_millis("hour_ts"))
        .drop("hour_ts")
        .collect()
    )
    return [
        {"doc_id": f"hourly_volume:{r.hour}:{r.source}", "kind": "hourly_volume", **r.asDict()}
        for r in rows
    ]


QUANTILES = (0.99, 0.995, 0.999, 0.9995, 0.9999)


def fit_thresholds(events: DataFrame, quantiles: tuple[float, ...] = QUANTILES, min_samples: int = 200) -> list[dict]:
    """Per-asset amount threshold, tuned on the labeled history.

    Candidates are quantiles of legitimate traffic only (labeled events stand in for
    confirmed fraud cases, so injected large amounts cannot drag them up). Each asset keeps
    the candidate with the best F1 against labeled `large_amount` events; ties and assets
    without labeled cases go to the highest candidate, i.e. the fewest alerts.
    """
    candidates = (
        events.where(~F.col("is_injected"))
        .groupBy("asset")
        .agg(
            F.percentile_approx("amount", list(quantiles), 10_000).alias("qs"),
            F.count(F.lit(1)).alias("samples"),
        )
        .where(F.col("samples") >= min_samples)
        .select("asset", "samples", F.posexplode("qs").alias("i", "threshold"))
    )
    above = F.col("amount") > F.col("threshold")
    target = F.coalesce(F.col("fraud_pattern") == "large_amount", F.lit(False))
    scored = (
        events.join(F.broadcast(candidates), "asset")
        .groupBy("asset", "samples", "i", "threshold")
        .agg(
            F.sum((above & target).cast("int")).alias("tp"),
            F.sum((above & ~F.col("is_injected")).cast("int")).alias("fp"),
            F.sum((~above & target).cast("int")).alias("fn"),
        )
        .collect()
    )
    best: dict[str, tuple] = {}
    for r in scored:
        score = (2 * r.tp / (2 * r.tp + r.fp + r.fn) if r.tp else 0.0, r.i)
        if r.asset not in best or score > best[r.asset][0]:
            best[r.asset] = (score, r)
    return [
        {
            "asset": r.asset,
            "threshold": float(r.threshold),
            "quantile": quantiles[r.i],
            "samples": r.samples,
            "tp": r.tp,
            "fp": r.fp,
            "fn": r.fn,
        }
        for _, r in best.values()
    ]


def evaluate(events: DataFrame, alerts: DataFrame, hours: float) -> tuple[list[dict], list[dict]]:
    """Per-rule precision/recall and per-pattern detection/alert rates on historical data."""
    incidents = (
        events.where(F.col("is_injected"))
        .groupBy("incident_key")
        .agg(F.first("fraud_pattern").alias("pattern"))
        .cache()
    )
    per_pattern = {r.pattern: r["count"] for r in incidents.groupBy("pattern").count().collect()}

    hits = (
        alerts.select("rule", F.explode("incident_keys").alias("incident_key"))
        .distinct()
        .join(incidents, "incident_key")
        .cache()
    )
    detected_by_rule = {
        (r.rule, r.pattern): r["count"] for r in hits.groupBy("rule", "pattern").count().collect()
    }
    detected_any = {
        r.pattern: r["count"]
        for r in hits.select("incident_key", "pattern").distinct().groupBy("pattern").count().collect()
    }
    per_rule = {
        r.rule: (r.alerts, r.tp)
        for r in alerts.groupBy("rule")
        .agg(F.count(F.lit(1)).alias("alerts"), F.sum(F.col("is_true_positive").cast("int")).alias("tp"))
        .collect()
    }
    alerts_by_pattern = {
        r.pattern: r["count"]
        for r in alerts.select(F.explode("fraud_patterns").alias("pattern")).groupBy("pattern").count().collect()
    }

    def rule_doc(rule: str, n_alerts: int, tp: int, target: str | None, incidents_n: int, detected: int) -> dict:
        precision = ratio(tp, n_alerts)
        recall = ratio(detected, incidents_n)
        return {
            "kind": "rule_eval",
            "rule": rule,
            "target_pattern": target,
            "alerts": n_alerts,
            "alerts_per_hour": n_alerts / hours,
            "tp": tp,
            "fp": n_alerts - tp,
            "incidents": incidents_n,
            "detected": detected,
            "fn": incidents_n - detected,
            "precision": precision,
            "recall": recall,
            "f1": f1(precision, recall),
        }

    rule_docs = []
    for rule, target in RULE_TARGETS.items():
        n_alerts, tp = per_rule.get(rule, (0, 0))
        rule_docs.append(
            rule_doc(rule, n_alerts, tp or 0, target, per_pattern.get(target, 0), detected_by_rule.get((rule, target), 0))
        )
    total_alerts = sum(n for n, _ in per_rule.values())
    total_tp = sum(tp or 0 for _, tp in per_rule.values())
    rule_docs.append(
        rule_doc("all", total_alerts, total_tp, None, sum(per_pattern.values()), sum(detected_any.values()))
    )

    pattern_docs = []
    for pattern in sorted(set(per_pattern) | set(RULE_TARGETS.values())):
        n = per_pattern.get(pattern, 0)
        detected = detected_any.get(pattern, 0)
        pattern_docs.append(
            {
                "kind": "pattern_rate",
                "pattern": pattern,
                "incidents": n,
                "detected": detected,
                "detection_rate": ratio(detected, n),
                "alerts": alerts_by_pattern.get(pattern, 0),
                "alerts_per_hour": alerts_by_pattern.get(pattern, 0) / hours,
            }
        )
    incidents.unpersist()
    hits.unpersist()
    return rule_docs, pattern_docs

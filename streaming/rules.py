"""Fraud rules shared by the speed layer (streaming) and the batch layer (historical evaluation).

Every rule maps a DataFrame of enriched events (streaming.schema.enrich) to alerts with
ALERT_COLUMNS. Rules only look at observable fields; `is_injected`, `fraud_pattern` and
`incident_key` are carried through for scoring and never used as a condition.
No balance-based rules: live sources have no account balances.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

DEFAULT_THRESHOLDS: dict[str, float] = {
    "BTC": 20.0,  # BTC per transfer output
    "PAYSIM": 1_000_000.0,
}
DEFAULT_TRADE_THRESHOLD = 50_000.0  # USDT notional, for pairs without a fitted threshold

RULE_TARGETS = {
    "amount": "large_amount",
    "burst": "burst",
    "smurfing": "smurfing",
    "relay": "rapid_relay",
}

ALERT_COLUMNS = [
    "alert_id",
    "rule",
    "entity",
    "sources",
    "window_start",
    "window_end",
    "first_event_ms",
    "last_event_ms",
    "n_events",
    "n_injected",
    "amount_total",
    "max_amount",
    "threshold",
    "event_ids",
    "incident_keys",
    "fraud_patterns",
    "is_true_positive",
]


@dataclass(frozen=True)
class RuleConfig:
    window: str = "5 minutes"
    slide: str = "1 minute"
    burst_min_events: int = 15
    burst_min_times: int = 5
    smurf_min_receivers: int = 8
    smurf_max_cv: float = 0.1
    relay_max_gap_s: int = 60
    relay_min_ratio: float = 0.95
    max_event_ids: int = 50


def threshold_frame(spark: SparkSession, published: Mapping[str, float] | None = None) -> DataFrame:
    merged = {**DEFAULT_THRESHOLDS, **(published or {})}
    return spark.createDataFrame(sorted(merged.items()), "asset string, threshold double")


def _finalize(alerts: DataFrame, *key: Column) -> DataFrame:
    return (
        alerts.withColumn("alert_id", F.sha1(F.concat_ws("|", F.col("rule"), *[k.cast("string") for k in key])))
        .withColumn("is_true_positive", (F.col("n_injected") > 0) & (F.col("n_injected") * 2 >= F.col("n_events")))
        .select(*ALERT_COLUMNS)
    )


def _labels(*cols: str) -> tuple[Column, Column]:
    """incident_keys / fraud_patterns arrays of the injected events among `cols` prefixes."""
    keys = F.array_distinct(F.filter(F.array(*[F.col(f"{c}incident_key") for c in cols]), lambda x: x.isNotNull()))
    patterns = F.array_distinct(F.filter(F.array(*[F.col(f"{c}fraud_pattern") for c in cols]), lambda x: x.isNotNull()))
    return keys, patterns


def amount_alerts(events: DataFrame, thresholds: DataFrame) -> DataFrame:
    """Single event whose amount exceeds the fitted threshold of its asset."""
    fallback = F.when(F.col("price").isNotNull(), F.lit(DEFAULT_TRADE_THRESHOLD))
    hits = (
        events.join(F.broadcast(thresholds), "asset", "left")
        .withColumn("threshold", F.coalesce(F.col("threshold"), fallback))
        .where(F.col("amount") > F.col("threshold"))
    )
    keys, patterns = _labels("")
    return _finalize(
        hits.select(
            F.lit("amount").alias("rule"),
            F.col("sender").alias("entity"),
            F.array("source").alias("sources"),
            F.col("timestamp").alias("window_start"),
            F.col("timestamp").alias("window_end"),
            F.col("timestamp").alias("first_event_ms"),
            F.col("timestamp").alias("last_event_ms"),
            F.lit(1).alias("n_events"),
            F.col("is_injected").cast("int").alias("n_injected"),
            F.col("amount").alias("amount_total"),
            F.col("amount").alias("max_amount"),
            F.col("threshold"),
            F.array("event_id").alias("event_ids"),
            keys.alias("incident_keys"),
            patterns.alias("fraud_patterns"),
        ),
        F.col("event_ids")[0],
    )


def window_alerts(events: DataFrame, cfg: RuleConfig = RuleConfig(), watermark: str | None = None) -> DataFrame:
    """Per-sender sliding-window rules over transfers.

    burst:    many separate transfers (distinct event times) from one sender in the window.
    smurfing: one sender fanning out near-identical amounts to many receivers.
    Alerts are keyed by sender + first event so overlapping slides of one incident collapse
    into a single alert id.
    """
    transfers = events.where(F.col("type") == "transfer")
    if watermark:
        transfers = transfers.withWatermark("event_time", watermark)
    agg = transfers.groupBy(F.window("event_time", cfg.window, cfg.slide).alias("w"), F.col("sender")).agg(
        F.count(F.lit(1)).alias("n_events"),
        F.approx_count_distinct("receiver").alias("n_receivers"),
        F.approx_count_distinct("timestamp").alias("n_times"),
        F.sum("amount").alias("amount_total"),
        F.max("amount").alias("max_amount"),
        F.avg("amount").alias("avg_amount"),
        F.stddev_pop("amount").alias("std_amount"),
        F.min("timestamp").alias("first_event_ms"),
        F.max("timestamp").alias("last_event_ms"),
        F.sum(F.col("is_injected").cast("int")).alias("n_injected"),
        F.collect_set("source").alias("sources"),
        F.slice(F.collect_list("event_id"), 1, cfg.max_event_ids).alias("event_ids"),
        F.collect_set("incident_key").alias("incident_keys"),
        F.collect_set("fraud_pattern").alias("fraud_patterns"),
    )
    is_burst = (F.col("n_events") >= cfg.burst_min_events) & (F.col("n_times") >= cfg.burst_min_times)
    cv = F.when(F.col("avg_amount") > 0, F.col("std_amount") / F.col("avg_amount"))
    is_smurf = (F.col("n_receivers") >= cfg.smurf_min_receivers) & (cv <= cfg.smurf_max_cv)
    rules = F.filter(
        F.array(F.when(is_burst, F.lit("burst")), F.when(is_smurf, F.lit("smurfing"))),
        lambda r: r.isNotNull(),
    )
    hits = agg.withColumn("rule", F.explode(rules))
    return _finalize(
        hits.select(
            F.col("rule"),
            F.col("sender").alias("entity"),
            F.col("sources"),
            F.unix_millis(F.col("w.start")).alias("window_start"),
            F.unix_millis(F.col("w.end")).alias("window_end"),
            F.col("first_event_ms"),
            F.col("last_event_ms"),
            F.col("n_events").cast("int").alias("n_events"),
            F.col("n_injected").cast("int").alias("n_injected"),
            F.col("amount_total"),
            F.col("max_amount"),
            F.lit(None).cast("double").alias("threshold"),
            F.col("event_ids"),
            F.col("incident_keys"),
            F.col("fraud_patterns"),
        ),
        F.col("entity"),
        F.col("first_event_ms"),
    )


RELAY_COLUMNS = ["event_id", "timestamp", "event_time", "source", "sender", "receiver", "amount",
                 "is_injected", "incident_key", "fraud_pattern"]


def relay_alerts(events: DataFrame, cfg: RuleConfig = RuleConfig(), watermark: str | None = None) -> DataFrame:
    """Funds forwarded almost whole (minus a fee) by the receiver within `relay_max_gap_s`.

    One alert per hop pair a -> b -> c; a chain of n hops yields n - 1 alerts.
    """
    transfers = events.where((F.col("type") == "transfer") & (F.col("sender") != F.col("receiver")))
    a = transfers.select(*[F.col(c).alias(f"a_{c}") for c in RELAY_COLUMNS])
    b = transfers.select(*[F.col(c).alias(f"b_{c}") for c in RELAY_COLUMNS])
    if watermark:
        a = a.withWatermark("a_event_time", watermark)
        b = b.withWatermark("b_event_time", watermark)
    cond = (
        (F.col("a_receiver") == F.col("b_sender"))
        & (F.col("a_event_id") != F.col("b_event_id"))
        & (F.col("b_event_time") >= F.col("a_event_time"))
        & (F.col("b_event_time") <= F.col("a_event_time") + F.expr(f"INTERVAL {cfg.relay_max_gap_s} SECONDS"))
        & (F.col("b_amount") <= F.col("a_amount"))
        & (F.col("b_amount") >= F.col("a_amount") * cfg.relay_min_ratio)
        & (F.col("b_receiver") != F.col("a_sender"))
    )
    pairs = a.join(b, cond, "inner")
    keys, patterns = _labels("a_", "b_")
    return _finalize(
        pairs.select(
            F.lit("relay").alias("rule"),
            F.col("b_sender").alias("entity"),
            F.array_distinct(F.array("a_source", "b_source")).alias("sources"),
            F.col("a_timestamp").alias("window_start"),
            F.col("b_timestamp").alias("window_end"),
            F.col("a_timestamp").alias("first_event_ms"),
            F.col("b_timestamp").alias("last_event_ms"),
            F.lit(2).alias("n_events"),
            (F.col("a_is_injected").cast("int") + F.col("b_is_injected").cast("int")).alias("n_injected"),
            (F.col("a_amount") + F.col("b_amount")).alias("amount_total"),
            F.col("a_amount").alias("max_amount"),
            F.lit(None).cast("double").alias("threshold"),
            F.array("a_event_id", "b_event_id").alias("event_ids"),
            keys.alias("incident_keys"),
            patterns.alias("fraud_patterns"),
        ),
        F.col("event_ids")[0],
        F.col("event_ids")[1],
    )


def all_alerts(events: DataFrame, thresholds: DataFrame, cfg: RuleConfig = RuleConfig()) -> DataFrame:
    """Batch-mode union of every rule (the speed layer runs each rule as its own query).

    Overlapping slides of one window incident share an alert id; keep one row per id.
    """
    alerts = amount_alerts(events, thresholds).unionByName(window_alerts(events, cfg)).unionByName(relay_alerts(events, cfg))
    return alerts.dropDuplicates(["alert_id"])

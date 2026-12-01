"""Spark MLlib fraud detection pipeline (training, evaluation, and streaming inference).

Trains a leak-free behavioral classifier (`RandomForestClassifier` & `GBTClassifier`)
over enriched events (streaming.schema.enrich). Strictly uses ONLY observable features
(never `source`, `event_id`, `is_injected`, `fraud_pattern`, or `incident_key`) so the
model learns genuine transaction behavior rather than synthetic injector tags.

Closed-loop Lambda integration:
  - Batch layer (`batch/run.py`) trains on the HDFS archive, saves the winning
    `PipelineModel` to `/pigdata/models/fraud_ml`, and publishes comparison metrics
    (`kind="ml_eval"`) to Elasticsearch `batch_view`.
  - Speed layer (`streaming/job.py`) periodically reloads the saved `PipelineModel`
    (`ModelCache`) and runs `ml_alerts()` as a parallel streaming query emitting
    `rule="ml"` alerts into Elasticsearch `alerts`.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from streaming.metrics import f1, ratio
from streaming.rules import (
    ALERT_COLUMNS,
    DEFAULT_TRADE_THRESHOLD,
    RuleConfig,
    all_alerts,
)

log = logging.getLogger(__name__)

FEATURE_COLUMNS: tuple[str, ...] = (
    "log_amount",
    "amount_to_threshold_ratio",
    "is_trade",
    "is_self_transfer",
    "sender_tx_count",
    "sender_distinct_receivers",
    "sender_distinct_times",
    "sender_amount_cv",
    "sender_amount_ratio",
    "relay_in_ratio",
    "relay_gap_s",
)


@dataclass(frozen=True)
class MLConfig:
    prob_threshold: float = 0.65
    test_fraction: float = 0.2
    seed: int = 42
    min_positives: int = 10
    min_negatives: int = 50
    rf_trees: int = 40
    rf_depth: int = 7
    gbt_iter: int = 30
    gbt_depth: int = 5
    max_class_weight: float = 25.0


def extract_features(events: DataFrame, thresholds: DataFrame) -> DataFrame:
    """Compute 11 leak-free behavioral features per enriched event.

    Uses only observable transaction attributes (`amount`, `price`, `sender`,
    `receiver`, `timestamp`, `type`, `asset`) plus per-asset thresholds.
    """
    fallback = F.when(F.col("price").isNotNull(), F.lit(DEFAULT_TRADE_THRESHOLD))
    base = (
        events.join(F.broadcast(thresholds), "asset", "left")
        .withColumn("_thr", F.coalesce(F.col("threshold"), fallback, F.lit(1.0)))
        .withColumn("_is_transfer", F.col("type") == "transfer")
    )

    # Sender-level behavioral context over transfers (burst / smurfing signals).
    # For exchange trades (sender == trading pair like BTCUSDT), sender-level fan-out
    # counts represent market activity rather than a single actor, so zero them out.
    transfers = base.where(F.col("_is_transfer"))
    sender_stats = transfers.groupBy("sender").agg(
        F.count(F.lit(1)).cast("double").alias("_s_cnt"),
        F.approx_count_distinct("receiver").cast("double").alias("_s_recvs"),
        F.approx_count_distinct("timestamp").cast("double").alias("_s_times"),
        F.avg("amount").alias("_s_avg"),
        F.stddev_pop("amount").alias("_s_std"),
    )

    # Incoming transfer context per address for rapid-relay detection:
    # compare each outgoing non-self transfer from W against the nearest prior
    # incoming transfer into W within <= 60s.
    non_self = transfers.where(F.col("sender") != F.col("receiver"))
    incoming = non_self.select(
        F.col("receiver").alias("_in_addr"),
        F.col("sender").alias("_in_sender"),
        F.col("event_id").alias("_in_id"),
        F.col("timestamp").alias("_in_ts"),
        F.col("amount").alias("_in_amt"),
    )
    outgoing = non_self.select(
        F.col("event_id").alias("_out_id"),
        F.col("sender").alias("_out_addr"),
        F.col("receiver").alias("_out_recv"),
        F.col("timestamp").alias("_out_ts"),
        F.col("amount").alias("_out_amt"),
    )
    relay_pairs = (
        outgoing.join(
            incoming,
            (F.col("_out_addr") == F.col("_in_addr"))
            & (F.col("_out_id") != F.col("_in_id"))
            & (F.col("_out_recv") != F.col("_in_sender"))
            & (F.col("_out_ts") >= F.col("_in_ts"))
            & (F.col("_out_ts") <= F.col("_in_ts") + F.lit(60_000))
            & (F.col("_in_amt") > 0),
            "inner",
        )
        .withColumn("_gap_s", (F.col("_out_ts") - F.col("_in_ts")) / F.lit(1000.0))
        .withColumn("_ratio", F.col("_out_amt") / F.col("_in_amt"))
        .withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("_out_id").orderBy(F.abs(F.col("_ratio") - F.lit(0.99)), F.col("_gap_s"))
            ),
        )
        .where(F.col("_rn") == 1)
        .select(
            F.col("_out_id").alias("event_id"),
            F.least(F.col("_ratio"), F.lit(2.0)).alias("_relay_ratio"),
            F.col("_gap_s").alias("_relay_gap_s"),
        )
    )

    joined = base.join(sender_stats, "sender", "left").join(relay_pairs, "event_id", "left")

    cv = F.when(
        F.col("_is_transfer") & (F.col("_s_cnt") >= 2) & (F.col("_s_avg") > 0),
        F.coalesce(F.col("_s_std"), F.lit(0.0)) / F.col("_s_avg"),
    ).otherwise(F.lit(1.0))

    amt_ratio = F.when(
        F.col("_is_transfer") & (F.col("_s_avg") > 0),
        F.least(F.col("amount") / F.col("_s_avg"), F.lit(100.0)),
    ).otherwise(F.lit(1.0))

    return (
        joined.withColumn("log_amount", F.log1p(F.greatest(F.col("amount"), F.lit(0.0))))
        .withColumn(
            "amount_to_threshold_ratio",
            F.least(F.col("amount") / F.greatest(F.col("_thr"), F.lit(1e-6)), F.lit(50.0)),
        )
        .withColumn("is_trade", F.when(F.col("price").isNotNull(), F.lit(1.0)).otherwise(F.lit(0.0)))
        .withColumn("is_self_transfer", F.when(F.col("sender") == F.col("receiver"), F.lit(1.0)).otherwise(F.lit(0.0)))
        .withColumn("sender_tx_count", F.when(F.col("_is_transfer"), F.coalesce(F.col("_s_cnt"), F.lit(1.0))).otherwise(F.lit(0.0)))
        .withColumn(
            "sender_distinct_receivers",
            F.when(F.col("_is_transfer"), F.coalesce(F.col("_s_recvs"), F.lit(1.0))).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "sender_distinct_times",
            F.when(F.col("_is_transfer"), F.coalesce(F.col("_s_times"), F.lit(1.0))).otherwise(F.lit(0.0)),
        )
        .withColumn("sender_amount_cv", cv)
        .withColumn("sender_amount_ratio", amt_ratio)
        .withColumn("relay_in_ratio", F.coalesce(F.col("_relay_ratio"), F.lit(0.0)))
        .withColumn("relay_gap_s", F.coalesce(F.col("_relay_gap_s"), F.lit(-1.0)))
        .drop("threshold", "_thr", "_is_transfer", "_s_cnt", "_s_recvs", "_s_times", "_s_avg", "_s_std", "_relay_ratio", "_relay_gap_s")
    )


def _add_class_weights(df: DataFrame, max_weight: float) -> tuple[DataFrame, int, int]:
    counts = {int(r["label"]): int(r["count"]) for r in df.groupBy("label").count().collect()}
    pos = counts.get(1, 0)
    neg = counts.get(0, 0)
    pos_weight = min(neg / max(pos, 1), max_weight)
    weighted = df.withColumn(
        "class_weight",
        F.when(F.col("label") == 1.0, F.lit(float(pos_weight))).otherwise(F.lit(1.0)),
    )
    return weighted, pos, neg


def _evaluate_predictions(scored: DataFrame, prob_threshold: float) -> dict[str, Any]:
    with_prob = scored.withColumn("fraud_prob", vector_to_array(F.col("probability"))[1]).withColumn(
        "pred", F.when(F.col("fraud_prob") >= prob_threshold, F.lit(1.0)).otherwise(F.lit(0.0))
    )
    agg = with_prob.agg(
        F.sum(((F.col("pred") == 1.0) & (F.col("label") == 1.0)).cast("int")).alias("tp"),
        F.sum(((F.col("pred") == 1.0) & (F.col("label") == 0.0)).cast("int")).alias("fp"),
        F.sum(((F.col("pred") == 0.0) & (F.col("label") == 1.0)).cast("int")).alias("fn"),
        F.sum(((F.col("pred") == 0.0) & (F.col("label") == 0.0)).cast("int")).alias("tn"),
    ).first()
    tp, fp, fn, tn = int(agg.tp or 0), int(agg.fp or 0), int(agg.fn or 0), int(agg.tn or 0)

    # Incident-level recall (same ground-truth definition as LiveScore & batch evaluate)
    incidents_df = with_prob.where(F.col("incident_key").isNotNull()).select("incident_key").distinct()
    detected_df = (
        with_prob.where((F.col("pred") == 1.0) & F.col("incident_key").isNotNull())
        .select("incident_key")
        .distinct()
    )
    total_inc = incidents_df.count()
    detected_inc = detected_df.count()

    roc_eval = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    pr_eval = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
    auc_roc = float(roc_eval.evaluate(with_prob)) if (tp + fn > 0 and fp + tn > 0) else None
    auc_pr = float(pr_eval.evaluate(with_prob)) if (tp + fn > 0 and fp + tn > 0) else None

    event_p = ratio(tp, tp + fp)
    event_r = ratio(tp, tp + fn)
    inc_r = ratio(detected_inc, total_inc)
    return {
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "event_precision": event_p,
        "event_recall": event_r,
        "event_f1": f1(event_p, event_r),
        "incidents": total_inc,
        "detected_incidents": detected_inc,
        "incident_recall": inc_r,
        "hybrid_f1": f1(event_p, inc_r),
        "auc_roc": auc_roc,
        "auc_pr": auc_pr,
    }


def train_and_evaluate(
    events: DataFrame,
    thresholds: DataFrame,
    cfg: MLConfig = MLConfig(),
) -> tuple[PipelineModel | None, dict[str, Any] | None]:
    """Train RandomForest and GBT on 80% split, compare vs Rule-Based on 20% holdout.

    Returns `(best_model, report_dict)` or `(None, None)` if class counts are too small.
    """
    featured = (
        extract_features(events, thresholds)
        .withColumn("label", F.col("is_injected").cast("double"))
        .cache()
    )
    try:
        weighted, total_pos, total_neg = _add_class_weights(featured, cfg.max_class_weight)
        if total_pos < cfg.min_positives or total_neg < cfg.min_negatives:
            log.warning("skipping ML training: insufficient samples (pos=%d, neg=%d)", total_pos, total_neg)
            return None, None

        # Stratified 80/20 split by incident_key so events of one fraud incident
        # never straddle train and test sets (prevents incident leakage across split).
        split_key = F.coalesce(F.col("incident_key"), F.col("event_id"))
        bucketed = weighted.withColumn("_bucket", F.abs(F.hash(split_key, F.lit(cfg.seed))) % F.lit(100))
        cutoff = int((1.0 - cfg.test_fraction) * 100)
        train_df = bucketed.where(F.col("_bucket") < cutoff).cache()
        test_df = bucketed.where(F.col("_bucket") >= cutoff).cache()

        train_pos = train_df.where(F.col("label") == 1.0).count()
        test_pos = test_df.where(F.col("label") == 1.0).count()
        if train_pos < 5 or test_pos < 2:
            log.warning("skipping ML training: skewed split (train_pos=%d, test_pos=%d)", train_pos, test_pos)
            train_df.unpersist()
            test_df.unpersist()
            return None, None

        assembler = VectorAssembler(inputCols=list(FEATURE_COLUMNS), outputCol="features", handleInvalid="keep")
        candidates = {
            "random_forest": RandomForestClassifier(
                labelCol="label",
                featuresCol="features",
                weightCol="class_weight",
                numTrees=cfg.rf_trees,
                maxDepth=cfg.rf_depth,
                seed=cfg.seed,
            ),
            "gbt": GBTClassifier(
                labelCol="label",
                featuresCol="features",
                weightCol="class_weight",
                maxIter=cfg.gbt_iter,
                maxDepth=cfg.gbt_depth,
                seed=cfg.seed,
            ),
        }

        models: dict[str, PipelineModel] = {}
        results: dict[str, dict[str, Any]] = {}
        for name, clf in candidates.items():
            model = Pipeline(stages=[assembler, clf]).fit(train_df)
            preds = model.transform(test_df)
            metrics = _evaluate_predictions(preds, cfg.prob_threshold)
            importances = [float(v) for v in model.stages[-1].featureImportances.toArray()]
            metrics["feature_importances"] = {
                col: round(val, 4) for col, val in sorted(zip(FEATURE_COLUMNS, importances), key=lambda kv: -kv[1])
            }
            models[name] = model
            results[name] = metrics

        best_name = max(results, key=lambda k: (results[k]["event_f1"] or 0.0, results[k]["auc_pr"] or 0.0))
        best_model = models[best_name]

        # Compare against Rule-Based & Hybrid (Rule OR ML) on the exact same held-out test set
        rule_alerts_df = all_alerts(test_df, thresholds, RuleConfig()).cache()
        rule_tp = rule_alerts_df.where(F.col("is_true_positive")).count()
        rule_total = rule_alerts_df.count()
        rule_detected = rule_alerts_df.select(F.explode("incident_keys").alias("ik")).distinct().count()
        test_incidents = test_df.where(F.col("incident_key").isNotNull()).select("incident_key").distinct().count()
        rule_p = ratio(rule_tp, rule_total)
        rule_r = ratio(rule_detected, test_incidents)

        best_preds = best_model.transform(test_df).withColumn("fraud_prob", vector_to_array(F.col("probability"))[1])
        ml_detected_ids = best_preds.where(
            (F.col("fraud_prob") >= cfg.prob_threshold) & F.col("incident_key").isNotNull()
        ).select(F.col("incident_key").alias("ik"))
        rule_detected_ids = rule_alerts_df.select(F.explode("incident_keys").alias("ik"))
        hybrid_detected = ml_detected_ids.union(rule_detected_ids).distinct().count()
        hybrid_r = ratio(hybrid_detected, test_incidents)

        n_train = train_df.count()
        n_test = test_df.count()
        rule_alerts_df.unpersist()
        train_df.unpersist()
        test_df.unpersist()

        report = {
            "kind": "ml_eval",
            "best_model": best_name,
            "prob_threshold": cfg.prob_threshold,
            "train_events": n_train,
            "test_events": n_test,
            "total_events": total_pos + total_neg,
            "total_positives": total_pos,
            "test_incidents": test_incidents,
            "models": results,
            "rule_baseline": {
                "alerts": rule_total,
                "tp": rule_tp,
                "fp": rule_total - rule_tp,
                "precision": rule_p,
                "incident_recall": rule_r,
                "f1": f1(rule_p, rule_r),
            },
            "hybrid": {
                "detected_incidents": hybrid_detected,
                "incident_recall": hybrid_r,
            },
            "feature_columns": list(FEATURE_COLUMNS),
        }
        return best_model, report
    finally:
        featured.unpersist()


def save_model(model: PipelineModel, path: str) -> None:
    model.write().overwrite().save(path)
    log.info("saved MLlib model to %s", path)


def load_model(path: str) -> PipelineModel | None:
    try:
        return PipelineModel.load(path)
    except Exception as exc:
        log.warning("no MLlib model available at %s: %s", path, exc)
        return None


def ml_alerts(
    events: DataFrame,
    thresholds: DataFrame,
    model: PipelineModel,
    prob_threshold: float = 0.65,
) -> DataFrame:
    """Score events with a trained Spark MLlib PipelineModel and emit standard ALERT_COLUMNS."""
    featured = extract_features(events, thresholds)
    scored = model.transform(featured).withColumn("fraud_prob", vector_to_array(F.col("probability"))[1])
    hits = scored.where(F.col("fraud_prob") >= prob_threshold)

    keys = F.when(F.col("incident_key").isNotNull(), F.array("incident_key")).otherwise(F.array().cast("array<string>"))
    patterns = F.when(F.col("fraud_pattern").isNotNull(), F.array("fraud_pattern")).otherwise(
        F.array().cast("array<string>")
    )
    return (
        hits.select(
            F.lit("ml").alias("rule"),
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
            F.col("fraud_prob").alias("threshold"),
            F.array("event_id").alias("event_ids"),
            keys.alias("incident_keys"),
            patterns.alias("fraud_patterns"),
        )
        .withColumn("alert_id", F.sha1(F.concat_ws("|", F.col("rule"), F.col("event_ids")[0])))
        .withColumn("is_true_positive", F.col("n_injected") > 0)
        .select(*ALERT_COLUMNS)
    )

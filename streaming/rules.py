"""Fraud rules for the speed layer.

Every rule maps a DataFrame of enriched events (streaming.schema.enrich) to alerts with
ALERT_COLUMNS. Rules only look at observable fields; `is_injected`, `fraud_pattern` and
`incident_key` are carried through for scoring and never used as a condition.
No balance-based rules: live sources have no account balances.
"""

from __future__ import annotations

from typing import Mapping

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

DEFAULT_THRESHOLDS: dict[str, float] = {
    "BTC": 20.0,  # BTC per transfer output
    "PAYSIM": 1_000_000.0,
}
DEFAULT_TRADE_THRESHOLD = 50_000.0  # USDT notional, for pairs without a fitted threshold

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


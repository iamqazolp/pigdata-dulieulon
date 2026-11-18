"""Batch-layer analytics over the HDFS Parquet archive."""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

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


def fit_thresholds(events: DataFrame, quantile: float = 0.995, min_samples: int = 200) -> list[dict]:
    """Per-asset amount quantile, fitted on legitimate traffic only.

    Labeled events stand in for confirmed fraud cases and are excluded so injected
    large amounts cannot drag the threshold up.
    """
    rows = (
        events.where(~F.col("is_injected"))
        .groupBy("asset")
        .agg(
            F.percentile_approx("amount", quantile, 10_000).alias("threshold"),
            F.count(F.lit(1)).alias("samples"),
        )
        .where(F.col("samples") >= min_samples)
        .collect()
    )
    return [{"asset": r.asset, "threshold": float(r.threshold), "quantile": quantile, "samples": r.samples} for r in rows]


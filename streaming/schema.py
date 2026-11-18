"""Spark-side view of the unified Event schema (see ingestion/schema.py)."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

TOPIC = "transactions"

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("timestamp", LongType(), False),
        StructField("source", StringType(), False),
        StructField("sender", StringType(), False),
        StructField("receiver", StringType(), False),
        StructField("amount", DoubleType(), False),
        StructField("price", DoubleType(), True),
        StructField("type", StringType(), False),
        StructField("is_injected", BooleanType(), False),
        StructField("fraud_pattern", StringType(), True),
    ]
)
EVENT_COLUMNS = [f.name for f in EVENT_SCHEMA.fields]


def read_kafka(
    spark: SparkSession,
    bootstrap: str,
    topic: str = TOPIC,
    starting_offsets: str = "earliest",
    max_offsets_per_trigger: int | None = None,
) -> DataFrame:
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
    )
    if max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
    return reader.load()


def decode(raw: DataFrame, keep_kafka_meta: bool = False) -> DataFrame:
    """Parse Kafka JSON values into typed Event columns plus `event_time`."""
    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_time"),
    )
    cols = [F.col(f"e.{c}").alias(c) for c in EVENT_COLUMNS]
    if keep_kafka_meta:
        cols += [F.col("kafka_partition"), F.col("kafka_offset"), F.col("kafka_time")]
    events = parsed.select(*cols).where(F.col("event_id").isNotNull() & F.col("timestamp").isNotNull())
    return with_event_time(events)


def with_event_time(events: DataFrame) -> DataFrame:
    return events.withColumn("event_time", F.timestamp_millis(F.col("timestamp")))


def partition_columns(events: DataFrame) -> DataFrame:
    """HDFS layout: date=yyyy-MM-dd/hour=H (UTC, from event time)."""
    return events.withColumn("date", F.date_format("event_time", "yyyy-MM-dd")).withColumn(
        "hour", F.hour("event_time")
    )


def asset_expr() -> Column:
    """Key that amount thresholds are fitted on: the trading pair for trades, the chain otherwise."""
    return (
        F.when(F.col("price").isNotNull(), F.col("sender"))
        .when(F.col("source") == "paysim", F.lit("PAYSIM"))
        .otherwise(F.lit("BTC"))
    )


def incident_key_expr() -> Column:
    """Ground-truth incident a labeled event belongs to. Evaluation only, never used by rules.

    Injector event ids look like injector:<pattern>:<incident>:<seq>; every other labeled
    event (PaySim fraud) is its own incident.
    """
    return F.when(
        F.col("is_injected"),
        F.when(
            F.col("source") == "injector",
            F.regexp_extract(F.col("event_id"), r"^(injector:[^:]+:[^:]+)", 1),
        ).otherwise(F.col("event_id")),
    )


def enrich(events: DataFrame) -> DataFrame:
    return events.withColumn("asset", asset_expr()).withColumn("incident_key", incident_key_expr())

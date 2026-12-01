"""Replay a slice of the HDFS archive back into Kafka (load tests, reprocessing).

    spark-submit batch/replay.py --since 2026-11-12T00:00 --until 2026-11-12T06:00 --shift-to-now

With --shift-to-now the slice is moved so its last event lands at the current time and
event ids get a replay suffix, so the speed layer treats it as fresh traffic.
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from batch.jobs import utc_date
from streaming.schema import EVENT_COLUMNS, TOPIC

HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:8020")


def to_ms(value: str) -> int:
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="replay")
    p.add_argument("--events", default=f"{HDFS}/pigdata/events")
    p.add_argument("--since", required=True, type=to_ms, help="ISO time, UTC if no offset")
    p.add_argument("--until", required=True, type=to_ms)
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092"))
    p.add_argument("--topic", default=TOPIC)
    p.add_argument("--shift-to-now", action="store_true")
    p.add_argument("--multiplier", type=int, default=1, help="duplicate slice N times with unique ids for load tests")
    return p.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    spark = SparkSession.builder.appName("pigdata-replay").getOrCreate()
    events = spark.read.parquet(args.events).where(
        (F.col("date").cast("string") >= utc_date(args.since))
        & (F.col("date").cast("string") <= utc_date(args.until))
        & (F.col("timestamp") >= args.since)
        & (F.col("timestamp") < args.until)
    )
    if args.multiplier > 1:
        copies = spark.range(args.multiplier).withColumnRenamed("id", "_copy")
        events = (
            events.crossJoin(F.broadcast(copies))
            .withColumn("event_id", F.concat(F.col("event_id"), F.lit("-x"), F.col("_copy")))
            .drop("_copy")
        )
    if args.shift_to_now:
        last = events.agg(F.max("timestamp")).first()[0]
        if last is None:
            logging.warning("nothing to replay")
            return
        run = int(time.time() * 1000)
        events = events.withColumn("timestamp", F.col("timestamp") + F.lit(run - last)).withColumn(
            "event_id", F.concat(F.col("event_id"), F.lit(f"#replay-{run}"))
        )
    # Same keying as ingestion.producer.partition_key.
    key = F.when(F.col("source") == "binance", F.col("event_id")).otherwise(F.col("sender"))
    out = events.select(
        key.alias("key"), F.to_json(F.struct(*EVENT_COLUMNS)).alias("value"), F.col("timestamp")
    ).sortWithinPartitions("timestamp").drop("timestamp")
    out.write.format("kafka").option("kafka.bootstrap.servers", args.bootstrap).option("topic", args.topic).save()
    logging.info("replayed %s events into %s", out.count(), args.topic)


if __name__ == "__main__":
    main()

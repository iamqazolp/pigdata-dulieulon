"""Kafka -> HDFS sink: archives every event as Parquet partitioned by date/hour.

The archive is the batch layer's master dataset and can be replayed back into
Kafka with batch/replay.py.
"""

from __future__ import annotations

import argparse
import logging
import os

from pyspark.sql import SparkSession

from streaming.schema import TOPIC, decode, partition_columns, read_kafka

HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:8020")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="hdfs_sink")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092"))
    p.add_argument("--topic", default=TOPIC)
    p.add_argument("--output", default=f"{HDFS}/pigdata/events")
    p.add_argument("--checkpoint", default=f"{HDFS}/pigdata/checkpoints/hdfs_sink")
    p.add_argument("--trigger", default="30 seconds")
    p.add_argument("--max-offsets", type=int, default=200_000, help="max Kafka records per micro-batch")
    p.add_argument("--starting-offsets", default="earliest")
    return p.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    spark = SparkSession.builder.appName("pigdata-hdfs-sink").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    raw = read_kafka(spark, args.bootstrap, args.topic, args.starting_offsets, args.max_offsets)
    events = partition_columns(decode(raw, keep_kafka_meta=True))
    query = (
        events.writeStream.format("parquet")
        .option("path", args.output)
        .option("checkpointLocation", args.checkpoint)
        .partitionBy("date", "hour")
        .trigger(processingTime=args.trigger)
        .queryName("hdfs_sink")
        .start()
    )
    logging.info("archiving %s -> %s", args.topic, args.output)
    query.awaitTermination()


if __name__ == "__main__":
    main()

"""Speed layer: Spark Structured Streaming fraud detection over the Kafka `transactions` topic.

Each streaming query keeps its own checkpoint, so the job resumes from the last
committed Kafka offsets after a restart.

    spark-submit streaming/job.py --es http://elasticsearch:9200
"""

from __future__ import annotations

import argparse
import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession

from serving.es import Elastic
from streaming.rules import amount_alerts, threshold_frame
from streaming.schema import TOPIC, decode, enrich, read_kafka

HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:8020")

log = logging.getLogger("speed")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="speed")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092"))
    p.add_argument("--topic", default=TOPIC)
    p.add_argument("--es", default=os.environ.get("ES_URL", "http://elasticsearch:9200"))
    p.add_argument("--checkpoint", default=f"{HDFS}/pigdata/checkpoints/speed")
    p.add_argument("--starting-offsets", default="latest")
    p.add_argument("--max-offsets", type=int, default=50_000, help="max Kafka records per micro-batch")
    p.add_argument("--trigger", default="10 seconds")
    p.add_argument("--shuffle-partitions", type=int, default=4)
    return p.parse_args()


class AlertSink:
    """foreachBatch sink: upserts alerts into Elasticsearch."""

    def __init__(self, es: Elastic) -> None:
        self.es = es

    def write(self, alerts: DataFrame, batch_id: int) -> None:
        rows = alerts.collect()
        if not rows:
            return
        now = int(time.time() * 1000)
        docs = {}
        for row in rows:
            doc = row.asDict(recursive=True)
            doc["detected_at"] = now
            doc["latency_ms"] = now - doc["last_event_ms"]
            docs[doc["alert_id"]] = doc
        self.es.bulk("alerts", docs.values(), id_field="alert_id", upsert_only=("detected_at", "latency_ms"))
        log.info("batch %d: %d alerts", batch_id, len(docs))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    spark = SparkSession.builder.appName("pigdata-speed").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", str(args.shuffle_partitions))

    es = Elastic(args.es)
    es.ensure_indices()
    sink = AlertSink(es)

    raw = read_kafka(spark, args.bootstrap, args.topic, args.starting_offsets, args.max_offsets)
    events = enrich(decode(raw))

    def amount_batch(batch: DataFrame, batch_id: int) -> None:
        sink.write(amount_alerts(batch, threshold_frame(batch.sparkSession)), batch_id)

    query = (
        events.writeStream.queryName("amount")
        .foreachBatch(amount_batch)
        .option("checkpointLocation", f"{args.checkpoint}/amount")
        .trigger(processingTime=args.trigger)
        .start()
    )
    log.info("speed layer running")
    query.awaitTermination()


if __name__ == "__main__":
    main()

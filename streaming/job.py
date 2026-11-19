"""Speed layer: Spark Structured Streaming fraud detection over the Kafka `transactions` topic.

Runs one streaming query per rule plus a traffic query; each has its own checkpoint so
the job resumes from the last committed Kafka offsets after a restart.

    spark-submit streaming/job.py --es http://elasticsearch:9200
"""

from __future__ import annotations

import argparse
import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from serving.es import Elastic, ElasticError
from streaming.metrics import LiveScore
from streaming.rules import RuleConfig, amount_alerts, relay_alerts, threshold_frame, window_alerts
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
    p.add_argument("--watermark", default="2 minutes")
    p.add_argument("--threshold-refresh", type=float, default=300, help="seconds between threshold reloads")
    p.add_argument("--shuffle-partitions", type=int, default=4)
    return p.parse_args()


class ThresholdCache:
    """Amount thresholds published by the batch layer, reloaded every `refresh_s` seconds."""

    def __init__(self, es: Elastic, refresh_s: float) -> None:
        self.es = es
        self.refresh_s = refresh_s
        self.published: dict[str, float] = {}
        self._loaded_at: float | None = None

    def current(self) -> dict[str, float]:
        now = time.monotonic()
        if self._loaded_at is None or now - self._loaded_at >= self.refresh_s:
            try:
                docs = self.es.search_all("thresholds")
                self.published = {d["asset"]: float(d["threshold"]) for d in docs}
                log.info("loaded %d published thresholds", len(self.published))
            except ElasticError as exc:
                log.warning("keeping previous thresholds: %s", exc)
            self._loaded_at = now
        return self.published


class AlertSink:
    """foreachBatch sink: upserts alerts into Elasticsearch and feeds the live score."""

    def __init__(self, es: Elastic, score: LiveScore) -> None:
        self.es = es
        self.score = score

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
        new = self.score.observe_alerts(docs.values())
        if new:
            log.info("batch %d: %d new alerts", batch_id, len(new))


def start(df: DataFrame, name: str, fn, args: argparse.Namespace, mode: str = "append") -> StreamingQuery:
    return (
        df.writeStream.queryName(name)
        .outputMode(mode)
        .foreachBatch(fn)
        .option("checkpointLocation", f"{args.checkpoint}/{name}")
        .trigger(processingTime=args.trigger)
        .start()
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    spark = SparkSession.builder.appName("pigdata-speed").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", str(args.shuffle_partitions))

    es = Elastic(args.es)
    es.ensure_indices()
    score = LiveScore()
    sink = AlertSink(es, score)
    thresholds = ThresholdCache(es, args.threshold_refresh)
    cfg = RuleConfig()

    raw = read_kafka(spark, args.bootstrap, args.topic, args.starting_offsets, args.max_offsets)
    events = enrich(decode(raw))

    def amount_batch(batch: DataFrame, batch_id: int) -> None:
        table = threshold_frame(batch.sparkSession, thresholds.current())
        sink.write(amount_alerts(batch, table), batch_id)

    def traffic_batch(batch: DataFrame, batch_id: int) -> None:
        row = batch.agg(
            F.count(F.lit(1)).alias("events"),
            F.sum(F.col("is_injected").cast("int")).alias("injected"),
            F.collect_set("incident_key").alias("incident_keys"),
        ).first()
        rate = score.observe_traffic(row.events, row.injected or 0, row.incident_keys)
        doc = {
            "@timestamp": int(time.time() * 1000),
            "batch_id": batch_id,
            "batch_events": row.events,
            "batch_injected": row.injected or 0,
            "events_per_sec": rate,
            **score.snapshot(),
        }
        es.bulk("metrics", [doc])
        log.info(
            "batch %d: %d events, precision=%s recall=%s",
            batch_id, row.events, doc["precision"], doc["recall"],
        )

    queries = [
        start(events, "amount", amount_batch, args),
        start(window_alerts(events, cfg, args.watermark), "window", sink.write, args, mode="update"),
        start(relay_alerts(events, cfg, args.watermark), "relay", sink.write, args),
        start(events, "traffic", traffic_batch, args),
    ]
    log.info("speed layer running: %s", ", ".join(q.name for q in queries))
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()

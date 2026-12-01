"""Batch layer entrypoint: hourly recompute of the batch view and amount thresholds.

    spark-submit batch/run.py --hours 24 --every 3600
"""

from __future__ import annotations

import argparse
import logging
import os
import time

from pyspark.sql import SparkSession

from batch.jobs import HOUR_MS, QUANTILES, evaluate, fit_thresholds, hourly_volume, load_events
from batch.ml import MLConfig, save_model, train_and_evaluate
from serving.es import Elastic
from streaming.rules import RuleConfig, all_alerts, threshold_frame

HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:8020")

log = logging.getLogger("batch")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="batch")
    p.add_argument("--events", default=f"{HDFS}/pigdata/events")
    p.add_argument("--thresholds-history", default=f"{HDFS}/pigdata/thresholds")
    p.add_argument("--model-path", default=f"{HDFS}/pigdata/models/fraud_ml")
    p.add_argument("--skip-ml", action="store_true", help="skip Spark MLlib training step")
    p.add_argument("--es", default=os.environ.get("ES_URL", "http://elasticsearch:9200"))
    p.add_argument("--hours", type=float, default=24.0, help="lookback window")
    p.add_argument("--quantiles", type=float, nargs="+", default=list(QUANTILES), help="threshold candidates")
    p.add_argument("--min-samples", type=int, default=200)
    p.add_argument("--every", type=float, default=0, help="seconds between runs; 0 runs once")
    return p.parse_args()


def run_once(spark: SparkSession, es: Elastic, args: argparse.Namespace) -> None:
    run_at = int(time.time() * 1000)
    since = run_at - int(args.hours * HOUR_MS)
    try:
        events = load_events(spark, args.events, since, run_at).cache()
    except Exception as exc:  # no archive yet
        if "PATH_NOT_FOUND" in str(exc) or "UNABLE_TO_INFER_SCHEMA" in str(exc):
            log.warning("no events under %s yet", args.events)
            return
        raise
    n = events.count()
    if n == 0:
        log.warning("no events in the last %.1fh", args.hours)
        events.unpersist()
        return

    thresholds = fit_thresholds(events, tuple(args.quantiles), args.min_samples)
    published = {t["asset"]: t["threshold"] for t in thresholds}
    thr_df = threshold_frame(spark, published)
    alerts = all_alerts(events, thr_df, RuleConfig()).cache()

    run_hour = run_at - run_at % HOUR_MS
    window = {"run_at": run_at, "from_ms": since, "to_ms": run_at}
    rule_docs, pattern_docs = evaluate(events, alerts, args.hours)
    docs = [{**d, **window} for d in hourly_volume(events)]
    docs += [{**d, **window, "doc_id": f"rule_eval:{run_hour}:{d['rule']}"} for d in rule_docs]
    docs += [{**d, **window, "doc_id": f"pattern_rate:{run_hour}:{d['pattern']}"} for d in pattern_docs]

    if not args.skip_ml:
        ml_model, ml_report = train_and_evaluate(events, thr_df, MLConfig())
        if ml_model is not None and ml_report is not None:
            save_model(ml_model, args.model_path)
            best_name = ml_report["best_model"]
            best_m = ml_report["models"][best_name]
            docs.append(
                {
                    "doc_id": f"ml_eval:{run_hour}:{best_name}",
                    "kind": "ml_eval",
                    "best_model": best_name,
                    "precision": best_m["event_precision"],
                    "recall": best_m["incident_recall"],
                    "f1": best_m["hybrid_f1"],
                    "auc_roc": best_m["auc_roc"],
                    "auc_pr": best_m["auc_pr"],
                    "rule_f1": ml_report["rule_baseline"]["f1"],
                    "hybrid_recall": ml_report["hybrid"]["incident_recall"],
                    **window,
                }
            )
            log.info(
                "MLlib (%s): event_f1=%s incident_recall=%s auc_pr=%s -> %s",
                best_name,
                best_m["event_f1"],
                best_m["incident_recall"],
                best_m["auc_pr"],
                args.model_path,
            )

    es.bulk("batch_view", docs, id_field="doc_id")

    threshold_docs = [{**t, "run_at": run_at} for t in thresholds]
    es.bulk("thresholds", threshold_docs, id_field="asset")
    if threshold_docs:
        spark.createDataFrame(threshold_docs).write.mode("append").parquet(args.thresholds_history)

    overall = next(d for d in rule_docs if d["rule"] == "all")
    log.info(
        "batch run: %d events, %d alerts, precision=%s recall=%s, %d thresholds published",
        n, overall["alerts"], overall["precision"], overall["recall"], len(thresholds),
    )
    alerts.unpersist()
    events.unpersist()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    spark = SparkSession.builder.appName("pigdata-batch").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    es = Elastic(args.es)
    es.ensure_indices()
    while True:
        started = time.monotonic()
        run_once(spark, es, args)
        if not args.every:
            break
        time.sleep(max(0.0, args.every - (time.monotonic() - started)))
    spark.stop()


if __name__ == "__main__":
    main()

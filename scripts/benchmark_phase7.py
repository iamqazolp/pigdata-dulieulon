"""Phase 7 scalability and fault-tolerance benchmark runner (real PySpark execution).

Measures:
  1. Load scaling: 1x (10k), 2x (20k), 4x (40k), 8x (80k) events through the rule engine.
  2. Parallelism scaling: Spark worker threads (1, 2, 4, 6) x partitions (3 vs 6).
  3. Fault tolerance: mid-stream crash & checkpoint recovery verifying 0 lost / 0 duplicate events.

Writes JSON results to docs/benchmarks/phase7_results.json and clean SVG charts to docs/charts/.

    uv run python scripts/benchmark_phase7.py
"""

from __future__ import annotations

import json
import os
import random
import sys
import tempfile
import time
from dataclasses import asdict
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from ingestion.schema import Event  # noqa: E402
from ingestion.sources import binance, injector  # noqa: E402
from streaming.rules import RuleConfig, all_alerts, amount_alerts, threshold_frame  # noqa: E402
from streaming.schema import EVENT_SCHEMA, decode, enrich, partition_columns, with_event_time  # noqa: E402

T0 = 1_795_000_000_000


def build_dataset(n_total: int, seed: int = 42, fraud_ratio: float = 0.02) -> list[Event]:
    """Generate realistic multi-symbol Binance + Bitcoin + ~2% labeled fraud events."""
    rng = random.Random(seed)
    n_fraud_target = max(40, int(n_total * fraud_ratio))
    fraud: list[Event] = []
    patterns = list(injector.PATTERNS.keys())
    idx = 0
    while len(fraud) < n_fraud_target:
        pat = patterns[idx % len(patterns)]
        ts = T0 + 10_000 + (idx * 1_500) % 600_000
        fraud.extend(injector.generate_incident(pat, rng, ts))
        idx += 1

    n_legit = max(0, n_total - len(fraud))
    n_trades = int(n_legit * 0.85)
    n_transfers = n_legit - n_trades
    symbols = [s.upper() for s in binance.DEFAULT_SYMBOLS]

    legit: list[Event] = []
    for i in range(n_trades):
        sym = symbols[i % len(symbols)]
        ref = injector.REFERENCE_PRICES.get(sym, 50.0)
        price = round(ref * rng.uniform(0.995, 1.005), 6)
        legit.append(
            Event(
                event_id=f"binance:{sym}:{i}",
                timestamp=T0 + rng.randrange(600_000),
                source="binance",
                sender=sym,
                receiver=sym,
                amount=round(price * rng.lognormvariate(-4.5, 1.1), 4),
                price=price,
                type="trade_buy" if i % 2 == 0 else "trade_sell",
            )
        )
    for i in range(n_transfers):
        legit.append(
            Event(
                event_id=f"blockchain:{i:016x}:0",
                timestamp=T0 + (rng.randrange(600_000) // 1000) * 1000,
                source="blockchain",
                sender=f"bc1qlegits{i:08d}",
                receiver=f"bc1qlegitr{i:08d}",
                amount=round(rng.lognormvariate(-3.0, 1.3), 8),
                price=None,
                type="transfer",
            )
        )
    return legit + fraud


def new_spark(cores: int, partitions: int, name: str) -> SparkSession:
    spark = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName(name)
        .config("spark.sql.shuffle.partitions", str(partitions))
        .config("spark.default.parallelism", str(partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def run_load_scaling(tmp: Path) -> list[dict]:
    """Measure throughput & latency as replay load scales 1x -> 2x -> 4x -> 8x."""
    base = build_dataset(10_000, seed=7)
    spark = new_spark(cores=4, partitions=6, name="pigdata-bench-load")
    try:
        base_path = str(tmp / "base_10k")
        df0 = spark.createDataFrame([asdict(e) for e in base], EVENT_SCHEMA)
        partition_columns(with_event_time(df0)).write.mode("overwrite").partitionBy("date", "hour").parquet(base_path)

        thresholds = threshold_frame(spark)
        cfg = RuleConfig()
        # Warm up JVM/Catalyst once before timing.
        all_alerts(enrich(spark.read.parquet(base_path)), thresholds, cfg).count()

        results = []
        for mult in (1, 2, 4, 8):
            src = spark.read.parquet(base_path)
            if mult > 1:
                copies = spark.range(mult).withColumnRenamed("id", "_c")
                src = (
                    src.crossJoin(F.broadcast(copies))
                    .withColumn("event_id", F.concat(F.col("event_id"), F.lit("-x"), F.col("_c")))
                    .withColumn("sender", F.concat(F.col("sender"), F.lit("_"), F.col("_c")))
                    .withColumn("receiver", F.concat(F.col("receiver"), F.lit("_"), F.col("_c")))
                    .drop("_c")
                )
            replayed_path = str(tmp / f"replay_{mult}x")
            src.repartition(6).write.mode("overwrite").parquet(replayed_path)

            t0 = time.perf_counter()
            loaded = enrich(spark.read.parquet(replayed_path))
            alerts_count = all_alerts(loaded, thresholds, cfg).count()
            elapsed = time.perf_counter() - t0
            n_events = len(base) * mult
            results.append(
                {
                    "multiplier": mult,
                    "events": n_events,
                    "alerts": alerts_count,
                    "elapsed_s": round(elapsed, 3),
                    "throughput_ev_s": round(n_events / elapsed, 1),
                    "latency_ms_per_10k": round((elapsed / mult) * 1000, 1),
                }
            )
            print(f"[load {mult}x] {n_events} events -> {alerts_count} alerts in {elapsed:.2f}s ({n_events/elapsed:.0f} ev/s)")
        return results
    finally:
        spark.stop()


def run_parallelism_scaling(tmp: Path) -> list[dict]:
    """Compare Spark worker concurrency (1, 2, 4, 6 cores) and partition count (3 vs 6) on 40k events."""
    events = build_dataset(40_000, seed=19)
    seed_spark = new_spark(cores=4, partitions=6, name="pigdata-bench-seed")
    data_3p = str(tmp / "par_40k_3p")
    data_6p = str(tmp / "par_40k_6p")
    try:
        df = with_event_time(seed_spark.createDataFrame([asdict(e) for e in events], EVENT_SCHEMA))
        df.repartition(3).write.mode("overwrite").parquet(data_3p)
        df.repartition(6).write.mode("overwrite").parquet(data_6p)
    finally:
        seed_spark.stop()

    configs = [
        {"label": "1 core · 3 part", "cores": 1, "partitions": 3, "path": data_3p},
        {"label": "2 cores · 3 part", "cores": 2, "partitions": 3, "path": data_3p},
        {"label": "4 cores · 6 part", "cores": 4, "partitions": 6, "path": data_6p},
        {"label": "6 cores · 6 part", "cores": 6, "partitions": 6, "path": data_6p},
    ]
    results = []
    baseline_s = None
    for c in configs:
        spark = new_spark(cores=c["cores"], partitions=c["partitions"], name=f"pigdata-par-{c['cores']}c")
        try:
            thresholds = threshold_frame(spark)
            cfg = RuleConfig()
            # Warmup
            all_alerts(enrich(spark.read.parquet(c["path"])).limit(500), thresholds, cfg).count()

            # Average of 2 measured runs
            times = []
            alerts_n = 0
            for _ in range(2):
                t0 = time.perf_counter()
                alerts_n = all_alerts(enrich(spark.read.parquet(c["path"])), thresholds, cfg).count()
                times.append(time.perf_counter() - t0)
            elapsed = sum(times) / len(times)
            if baseline_s is None:
                baseline_s = elapsed
            results.append(
                {
                    "label": c["label"],
                    "cores": c["cores"],
                    "partitions": c["partitions"],
                    "events": len(events),
                    "alerts": alerts_n,
                    "elapsed_s": round(elapsed, 3),
                    "throughput_ev_s": round(len(events) / elapsed, 1),
                    "speedup": round(baseline_s / elapsed, 2),
                }
            )
            print(
                f"[scale {c['label']}] {elapsed:.2f}s ({len(events)/elapsed:.0f} ev/s, "
                f"speedup={baseline_s/elapsed:.2f}x, alerts={alerts_n})"
            )
        finally:
            spark.stop()
    return results


def run_fault_tolerance_checkpoint(tmp: Path) -> dict:
    """Crash Spark mid-stream after batch 1/3, restart on the same checkpoint, verify 0 lost events."""
    events = build_dataset(12_000, seed=99)
    chunks = [events[:4000], events[4000:8000], events[8000:]]

    inbox = tmp / "ft_inbox"
    inbox.mkdir()
    out_parquet = tmp / "ft_archive"
    ckpt_archive = tmp / "ft_ckpt_archive"
    ckpt_alerts = tmp / "ft_ckpt_alerts"

    # Drop chunk 0 before initial start.
    (inbox / "chunk_0.json").write_text("\n".join(e.to_json().decode() for e in chunks[0]) + "\n")

    def read_inbox(spark: SparkSession):
        return spark.readStream.format("text").load(str(inbox)).select(
            F.col("value").cast("binary").alias("value"),
            F.lit(0).alias("partition"),
            F.lit(0).cast("long").alias("offset"),
            F.current_timestamp().alias("timestamp"),
        )

    alerts_phase1: list[str] = []
    # Phase 1: process chunk 0, then abruptly stop the SparkSession (simulated worker/driver crash).
    spark1 = new_spark(cores=2, partitions=3, name="pigdata-ft-run1")
    try:
        raw1 = read_inbox(spark1)
        ev1 = enrich(decode(raw1, keep_kafka_meta=True))
        q_arch1 = (
            partition_columns(ev1)
            .writeStream.format("parquet")
            .option("path", str(out_parquet))
            .option("checkpointLocation", str(ckpt_archive))
            .partitionBy("date", "hour")
            .trigger(availableNow=True)
            .start()
        )
        q_amt1 = (
            amount_alerts(ev1, threshold_frame(spark1))
            .writeStream.foreachBatch(lambda df, _: alerts_phase1.extend(r.alert_id for r in df.select("alert_id").collect()))
            .option("checkpointLocation", str(ckpt_alerts))
            .trigger(availableNow=True)
            .start()
        )
        q_arch1.awaitTermination(120)
        q_amt1.awaitTermination(120)
        count_before_crash = spark1.read.parquet(str(out_parquet)).count()
    finally:
        spark1.stop()  # Simulated crash / restart boundary

    # While Spark is down, chunks 1 and 2 arrive.
    (inbox / "chunk_1.json").write_text("\n".join(e.to_json().decode() for e in chunks[1]) + "\n")
    (inbox / "chunk_2.json").write_text("\n".join(e.to_json().decode() for e in chunks[2]) + "\n")

    # Phase 2: recover a fresh SparkSession from the exact same checkpoints.
    t_rec = time.perf_counter()
    alerts_phase2: list[str] = []
    spark2 = new_spark(cores=2, partitions=3, name="pigdata-ft-run2")
    try:
        raw2 = read_inbox(spark2)
        ev2 = enrich(decode(raw2, keep_kafka_meta=True))
        q_arch2 = (
            partition_columns(ev2)
            .writeStream.format("parquet")
            .option("path", str(out_parquet))
            .option("checkpointLocation", str(ckpt_archive))
            .partitionBy("date", "hour")
            .trigger(availableNow=True)
            .start()
        )
        q_amt2 = (
            amount_alerts(ev2, threshold_frame(spark2))
            .writeStream.foreachBatch(lambda df, _: alerts_phase2.extend(r.alert_id for r in df.select("alert_id").collect()))
            .option("checkpointLocation", str(ckpt_alerts))
            .trigger(availableNow=True)
            .start()
        )
        q_arch2.awaitTermination(120)
        q_amt2.awaitTermination(120)
        recovery_s = time.perf_counter() - t_rec

        archived = spark2.read.parquet(str(out_parquet))
        total_out = archived.count()
        unique_out = archived.select("event_id").distinct().count()

        # Ground-truth check on uninterrupted full dataset.
        expected_alerts = (
            amount_alerts(enrich(with_event_time(spark2.createDataFrame([asdict(e) for e in events], EVENT_SCHEMA))), threshold_frame(spark2))
            .select("alert_id")
            .distinct()
            .count()
        )
    finally:
        spark2.stop()

    combined_alerts = set(alerts_phase1) | set(alerts_phase2)
    result = {
        "events_in": len(events),
        "events_before_crash": count_before_crash,
        "events_after_recovery": total_out,
        "unique_events_out": unique_out,
        "lost_events": len(events) - unique_out,
        "duplicate_events": total_out - unique_out,
        "recovery_time_s": round(recovery_s, 2),
        "alerts_before_crash": len(set(alerts_phase1)),
        "alerts_after_recovery": len(combined_alerts),
        "expected_alerts": expected_alerts,
        "zero_data_loss": (unique_out == len(events)) and (total_out == len(events)),
    }
    print(f"[fault-tolerance] in={result['events_in']} out={result['events_after_recovery']} lost={result['lost_events']} dup={result['duplicate_events']} recovery={result['recovery_time_s']}s")
    return result


def write_scalability_svg(load: list[dict], scale: list[dict], out_path: Path) -> None:
    """Render a clean, quiet two-panel SVG chart of the real scalability measurements."""
    max_load_tps = max(r["throughput_ev_s"] for r in load) * 1.15
    max_par_tps = max(r["throughput_ev_s"] for r in scale) * 1.15

    left_bars = []
    for i, r in enumerate(scale):
        x = 56 + i * 96
        h = int((r["throughput_ev_s"] / max_par_tps) * 160)
        y = 220 - h
        color = "#0f766e" if i == len(scale) - 1 else "#64748b"
        left_bars.append(
            f'<rect x="{x}" y="{y}" width="56" height="{h}" rx="5" fill="{color}" />'
            f'<text x="{x + 28}" y="{y - 8}" text-anchor="middle" font-size="11.5" font-weight="600" fill="#111827" font-family="IBM Plex Mono, monospace">{int(r["throughput_ev_s"]):,}/s</text>'
            f'<text x="{x + 28}" y="240" text-anchor="middle" font-size="11" fill="#4b5563" font-family="IBM Plex Sans, sans-serif">{r["cores"]}c / {r["partitions"]}p</text>'
            f'<text x="{x + 28}" y="256" text-anchor="middle" font-size="10.5" fill="#64748b" font-family="IBM Plex Mono, monospace">{r["speedup"]}x</text>'
        )

    right_pts = []
    right_dots = []
    for i, r in enumerate(load):
        x = 528 + i * 102
        y = 220 - int((r["throughput_ev_s"] / max_load_tps) * 160)
        right_pts.append(f"{x},{y}")
        label_x = x - 12 if i < len(load) - 1 and load[i + 1]["throughput_ev_s"] > r["throughput_ev_s"] * 1.4 else x
        right_dots.append(
            f'<circle cx="{x}" cy="{y}" r="4.5" fill="#0f766e" />'
            f'<text x="{label_x}" y="{y - 14}" text-anchor="middle" font-size="11.5" font-weight="600" fill="#111827" font-family="IBM Plex Mono, monospace">{int(r["throughput_ev_s"]):,}/s</text>'
            f'<text x="{x}" y="240" text-anchor="middle" font-size="11" fill="#4b5563" font-family="IBM Plex Sans, sans-serif">{r["multiplier"]}x ({r["events"]//1000}k)</text>'
            f'<text x="{x}" y="256" text-anchor="middle" font-size="10.5" fill="#64748b" font-family="IBM Plex Mono, monospace">{r["elapsed_s"]}s</text>'
        )

    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 920 290" width="920" height="290">
  <rect width="920" height="290" rx="12" fill="#ffffff" stroke="#e2e8f0" />
  <text x="36" y="34" font-size="15" font-weight="600" fill="#111827" font-family="IBM Plex Sans, sans-serif">Parallelism Scaling (40k Events)</text>
  <line x1="36" y1="220" x2="432" y2="220" stroke="#cbd5e1" />
  {''.join(left_bars)}

  <line x1="468" y1="24" x2="468" y2="266" stroke="#e2e8f0" />
  <text x="500" y="34" font-size="15" font-weight="600" fill="#111827" font-family="IBM Plex Sans, sans-serif">Replay Load Scaling (1x to 8x, 4c / 6p)</text>
  <line x1="500" y1="220" x2="884" y2="220" stroke="#cbd5e1" />
  <polyline points="{' '.join(right_pts)}" fill="none" stroke="#0f766e" stroke-width="2.2" />
  {''.join(right_dots)}
</svg>
"""
    out_path.write_text(svg, encoding="utf-8")


def write_fault_tolerance_svg(ft: dict, out_path: Path) -> None:
    """Render a clean SVG showing exact In vs Out accounting across mid-stream crash & recovery."""
    total = max(1, ft["events_in"])
    w_before = int((ft["events_before_crash"] / total) * 580)
    w_after = int(((ft["events_after_recovery"] - ft["events_before_crash"]) / total) * 580)
    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 820 210" width="820" height="210">
  <rect width="820" height="210" rx="12" fill="#ffffff" stroke="#e2e8f0" />
  <text x="32" y="34" font-size="15" font-weight="600" fill="#111827" font-family="IBM Plex Sans, sans-serif">Checkpoint Crash-Recovery Accounting (Zero Data Loss)</text>

  <text x="32" y="76" font-size="12.5" fill="#4b5563" font-family="IBM Plex Mono, monospace">Events In</text>
  <rect x="160" y="58" width="580" height="26" rx="5" fill="#cbd5e1" />
  <text x="752" y="76" font-size="12.5" font-weight="600" fill="#111827" font-family="IBM Plex Mono, monospace">{ft["events_in"]:,}</text>

  <text x="32" y="122" font-size="12.5" fill="#4b5563" font-family="IBM Plex Mono, monospace">Events Out</text>
  <rect x="160" y="104" width="{w_before}" height="26" rx="5" fill="#475569" />
  <rect x="{160 + w_before + 2}" y="104" width="{max(0, w_after - 2)}" height="26" rx="5" fill="#0f766e" />
  <line x1="{160 + w_before}" y1="94" x2="{160 + w_before}" y2="142" stroke="#b91c1c" stroke-width="1.6" stroke-dasharray="4 3" />
  <text x="{160 + w_before}" y="158" text-anchor="middle" font-size="11" font-weight="600" fill="#b91c1c" font-family="IBM Plex Mono, monospace">Crash @ {ft["events_before_crash"]:,} · Recovery {ft["recovery_time_s"]}s</text>
  <text x="752" y="122" font-size="12.5" font-weight="600" fill="#0f766e" font-family="IBM Plex Mono, monospace">{ft["events_after_recovery"]:,}</text>

  <text x="32" y="190" font-size="12" fill="#4b5563" font-family="IBM Plex Mono, monospace">Lost: {ft["lost_events"]}  |  Duplicates: {ft["duplicate_events"]}  |  Alerts: {ft["alerts_after_recovery"]}/{ft["expected_alerts"]}</text>
</svg>
"""
    out_path.write_text(svg, encoding="utf-8")


def main() -> None:
    out_dir = ROOT / "docs" / "benchmarks"
    chart_dir = ROOT / "docs" / "charts"
    out_dir.mkdir(parents=True, exist_ok=True)
    chart_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="pigdata_bench_") as tmp_str:
        tmp = Path(tmp_str)
        load = run_load_scaling(tmp)
        scale = run_parallelism_scaling(tmp)
        ft = run_fault_tolerance_checkpoint(tmp)

    payload = {
        "generated_at": int(time.time() * 1000),
        "load_scaling": load,
        "parallelism_scaling": scale,
        "fault_tolerance": ft,
    }
    (out_dir / "phase7_results.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    write_scalability_svg(load, scale, chart_dir / "scalability_spark.svg")
    write_fault_tolerance_svg(ft, chart_dir / "fault_tolerance.svg")
    print(f"Saved results to {out_dir / 'phase7_results.json'} and SVG charts to {chart_dir}")


if __name__ == "__main__":
    main()

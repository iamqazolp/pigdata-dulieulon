"""Run empirical Spark MLlib vs Rule-Based benchmark and generate comparison chart.

    .venv/bin/python scripts/benchmark_ml.py

Writes:
  - docs/benchmarks/ml_results.json
  - docs/charts/ml_comparison.svg
"""

from __future__ import annotations

import json
import os
import random
import sys
import time
from dataclasses import asdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.sql import SparkSession

from batch.jobs import fit_thresholds
from batch.ml import MLConfig, train_and_evaluate
from ingestion.sources import injector
from streaming.rules import threshold_frame
from streaming.schema import EVENT_SCHEMA, enrich, with_event_time

OUT_JSON = ROOT / "docs" / "benchmarks" / "ml_results.json"
OUT_SVG = ROOT / "docs" / "charts" / "ml_comparison.svg"


def build_realistic_dataset(n_total: int = 25_000, seed: int = 2026) -> list[dict]:
    """Generate realistic hybrid stream: ~98% legitimate Binance/BTC + ~2% labeled fraud."""
    rng = random.Random(seed)
    base_ms = 1_763_000_000_000
    rows: list[dict] = []

    symbols = ("BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT")
    sym_weights = (0.45, 0.25, 0.12, 0.10, 0.08)
    prices = {"BTCUSDT": 91000.0, "ETHUSDT": 3100.0, "BNBUSDT": 620.0, "SOLUSDT": 210.0, "XRPUSDT": 0.65}
    pool_wallets = [injector._wallet(rng) for _ in range(300)]

    n_legit = int(n_total * 0.96)
    for i in range(n_legit):
        ts = base_ms + rng.randint(0, 3_600_000)
        if rng.random() < 0.72:
            sym = rng.choices(symbols, weights=sym_weights, k=1)[0]
            # Heavy-tailed lognormal trade notional (mirrors Binance live distribution)
            notional = min(rng.lognormvariate(5.0, 1.85), 180_000.0)
            rows.append(
                {
                    "event_id": f"binance:{sym}:{i}",
                    "timestamp": ts,
                    "source": "binance",
                    "sender": sym,
                    "receiver": sym,
                    "amount": round(notional, 2),
                    "price": prices[sym],
                    "type": "trade_sell" if rng.random() < 0.5 else "trade_buy",
                    "is_injected": False,
                    "fraud_pattern": None,
                }
            )
        else:
            # Real Bitcoin mixes one-time HD wallets (~65%) and recurring wallets (~35%)
            sender = injector._wallet(rng) if rng.random() < 0.65 else rng.choice(pool_wallets)
            # 37% self-change outputs (matches live Bitcoin profiling)
            receiver = sender if rng.random() < 0.37 else (
                injector._wallet(rng) if rng.random() < 0.5 else rng.choice(pool_wallets)
            )
            amt = min(rng.lognormvariate(-1.8, 1.55), 55.0)
            rows.append(
                {
                    "event_id": f"blockchain:tx{i}:0",
                    "timestamp": ts,
                    "source": "blockchain",
                    "sender": sender,
                    "receiver": receiver,
                    "amount": round(amt, 8),
                    "price": None,
                    "type": "transfer",
                    "is_injected": False,
                    "fraud_pattern": None,
                }
            )

    # Legitimate exchange batch payouts (22 outputs at identical timestamp -> tests false-positive immunity)
    for b in range(6):
        ts = base_ms + rng.randint(60_000, 3_500_000)
        ex_wallet = injector._wallet(rng)
        for out_idx in range(22):
            rows.append(
                {
                    "event_id": f"blockchain:payout{b}:{out_idx}",
                    "timestamp": ts,
                    "source": "blockchain",
                    "sender": ex_wallet,
                    "receiver": injector._wallet(rng),
                    "amount": round(rng.uniform(0.02, 4.5), 8),
                    "price": None,
                    "type": "transfer",
                    "is_injected": False,
                    "fraud_pattern": None,
                }
            )

    # Subtle borderline fraud incidents (e.g., 12-tx bursts just below rigid >=15 rule,
    # 7-receiver smurfing just below >=8 rule, or 93.5% relay just below >=95% rule)
    # to test where ML generalizes beyond hard rule cutoffs.
    for s_idx in range(18):
        ts = base_ms + rng.randint(60_000, 3_500_000)
        inc_id = injector._incident_id(rng)
        kind = s_idx % 3
        if kind == 0:  # subtle burst: 11–14 tx across 6+ timestamps
            sender = injector._wallet(rng)
            cur = ts
            for k in range(rng.randint(11, 14)):
                cur += rng.randint(120, 400)
                rows.append(
                    {
                        "event_id": f"injector:burst:{inc_id}:{k}",
                        "timestamp": cur,
                        "source": "injector",
                        "sender": sender,
                        "receiver": injector._wallet(rng),
                        "amount": round(rng.uniform(0.06, 0.7), 8),
                        "price": None,
                        "type": "transfer",
                        "is_injected": True,
                        "fraud_pattern": "burst",
                    }
                )
        elif kind == 1:  # subtle smurfing: 6–7 equal splits
            sender = injector._wallet(rng)
            for k in range(rng.randint(6, 7)):
                rows.append(
                    {
                        "event_id": f"injector:smurfing:{inc_id}:{k}",
                        "timestamp": ts,
                        "source": "injector",
                        "sender": sender,
                        "receiver": injector._wallet(rng),
                        "amount": round(rng.uniform(0.082, 0.092), 8),
                        "price": None,
                        "type": "transfer",
                        "is_injected": True,
                        "fraud_pattern": "smurfing",
                    }
                )
        else:  # subtle relay: 92–94.5% forwarded across 4 hops
            ws = injector._distinct_wallets(rng, 5)
            amt = rng.uniform(8.0, 20.0)
            cur = ts
            for k in range(4):
                if k > 0:
                    cur += rng.randint(300, 900)
                    amt *= rng.uniform(0.925, 0.945)
                rows.append(
                    {
                        "event_id": f"injector:rapid_relay:{inc_id}:{k}",
                        "timestamp": cur,
                        "source": "injector",
                        "sender": ws[k],
                        "receiver": ws[k + 1],
                        "amount": round(amt, 8),
                        "price": None,
                        "type": "transfer",
                        "is_injected": True,
                        "fraud_pattern": "rapid_relay",
                    }
                )

    # ~3.5% labeled fraud across all 4 injector patterns
    patterns = list(injector.PATTERNS.keys())
    raw_w = [injector.PATTERNS[p].incident_weight for p in patterns]
    fraud_events = 0
    target_fraud = n_total - len(rows)
    while fraud_events < target_fraud:
        pat = rng.choices(patterns, weights=raw_w, k=1)[0]
        ts = base_ms + rng.randint(60_000, 3_500_000)
        evs = injector.generate_incident(pat, rng, ts)
        for ev in evs:
            rows.append(asdict(ev))
        fraud_events += len(evs)

    return rows


def render_svg(report: dict) -> str:
    rf = report["models"]["random_forest"]
    gbt = report["models"]["gbt"]
    rule = report["rule_baseline"]
    hyb = report["hybrid"]

    # Left panel: Grouped bars comparing Precision / Incident Recall / F1
    # Right panel: Top 6 Feature Importances of the winning model
    best_name = report["best_model"]
    best_imp = list(report["models"][best_name]["feature_importances"].items())[:6]

    series = [
        ("Rule-Based", (rule["precision"] or 0) * 100, (rule["incident_recall"] or 0) * 100, (rule["f1"] or 0) * 100),
        ("RandomForest", (rf["event_precision"] or 0) * 100, (rf["incident_recall"] or 0) * 100, (rf["hybrid_f1"] or 0) * 100),
        ("GBT (MLlib)", (gbt["event_precision"] or 0) * 100, (gbt["incident_recall"] or 0) * 100, (gbt["hybrid_f1"] or 0) * 100),
    ]

    bar_svg = []
    for idx, (label, p, r, f1v) in enumerate(series):
        gx = 56 + idx * 124
        for j, (val, col) in enumerate([(p, "#21634c"), (r, "#8c5812"), (f1v, "#a33d1d")]):
            h = max(4, round((val / 100.0) * 120))
            x = gx + j * 28
            y = 204 - h
            bar_svg.append(
                f'<rect x="{x}" y="{y}" width="22" height="{h}" rx="4" fill="{col}" />'
                f'<text x="{x + 11}" y="{y - 6}" text-anchor="middle" font-size="9.5" font-weight="500" fill="{col}" font-family="IBM Plex Mono, monospace">{val:.1f}</text>'
            )
        bar_svg.append(
            f'<text x="{gx + 39}" y="224" text-anchor="middle" font-size="11" font-weight="500" fill="#1f1b16" font-family="IBM Plex Sans, sans-serif">{label}</text>'
        )

    max_imp = max((v for _, v in best_imp), default=0.01) or 0.01
    imp_svg = []
    for idx, (fname, val) in enumerate(best_imp):
        y = 66 + idx * 27
        w = max(8, round((val / max_imp) * 190))
        col = "#a33d1d" if idx == 0 else "#21634c" if idx < 3 else "#8c5812"
        imp_svg.append(
            f'<text x="646" y="{y + 12}" text-anchor="end" font-size="10.5" fill="#4a4238" font-family="IBM Plex Mono, monospace">{fname}</text>'
            f'<rect x="656" y="{y}" width="{w}" height="15" rx="3" fill="{col}" />'
            f'<text x="{664 + w}" y="{y + 12}" font-size="10.5" font-weight="500" fill="#1f1b16" font-family="IBM Plex Mono, monospace">{val * 100:.1f}%</text>'
        )

    hyb_r = (hyb["incident_recall"] or 0) * 100
    best_auc_pr = (report["models"][best_name]["auc_pr"] or 0) * 100

    return f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 920 278" width="920" height="278">
  <rect width="920" height="278" rx="14" fill="#fcfaf6" stroke="#e2d9cb" />
  <line x1="448" y1="24" x2="448" y2="254" stroke="#e2d9cb" />

  <text x="32" y="34" font-size="14.5" font-weight="600" fill="#1f1b16" font-family="IBM Plex Sans, sans-serif">Rule-Based vs Spark MLlib (20% Holdout)</text>
  <text x="32" y="51" font-size="10.5" fill="#574e43" font-family="IBM Plex Mono, monospace">Hybrid (Rule OR ML) Incident Recall: {hyb_r:.1f}% · Best AUC-PR: {best_auc_pr:.1f}%</text>

  <line x1="44" y1="204" x2="424" y2="204" stroke="#cbbfae" />
  {"".join(bar_svg)}

  <rect x="48" y="242" width="10" height="10" rx="2" fill="#21634c" />
  <text x="64" y="251" font-size="10.5" fill="#574e43" font-family="IBM Plex Mono, monospace">Precision</text>
  <rect x="148" y="242" width="10" height="10" rx="2" fill="#8c5812" />
  <text x="164" y="251" font-size="10.5" fill="#574e43" font-family="IBM Plex Mono, monospace">Incident Recall</text>
  <rect x="284" y="242" width="10" height="10" rx="2" fill="#a33d1d" />
  <text x="300" y="251" font-size="10.5" fill="#574e43" font-family="IBM Plex Mono, monospace">F1 Score</text>

  <text x="476" y="34" font-size="14.5" font-weight="600" fill="#1f1b16" font-family="IBM Plex Sans, sans-serif">Top Feature Importances ({best_name})</text>
  <text x="476" y="51" font-size="10.5" fill="#574e43" font-family="IBM Plex Mono, monospace">11 leak-free behavioral features (no source/label)</text>
  {"".join(imp_svg)}
</svg>
"""


def main() -> None:
    spark = (
        SparkSession.builder.master("local[4]")
        .appName("pigdata-ml-benchmark")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        t0 = time.monotonic()
        rows = build_realistic_dataset(25_000)
        raw = spark.createDataFrame(rows, schema=EVENT_SCHEMA)
        events = enrich(with_event_time(raw)).cache()
        events.count()

        fitted = fit_thresholds(events, min_samples=100)
        published = {t["asset"]: t["threshold"] for t in fitted}
        thr_df = threshold_frame(spark, published)

        t_train = time.monotonic()
        model, report = train_and_evaluate(events, thr_df, MLConfig())
        assert model is not None and report is not None
        report["elapsed_train_eval_s"] = round(time.monotonic() - t_train, 2)
        report["elapsed_total_s"] = round(time.monotonic() - t0, 2)

        OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
        OUT_JSON.write_text(json.dumps(report, indent=2), encoding="utf-8")
        OUT_SVG.parent.mkdir(parents=True, exist_ok=True)
        OUT_SVG.write_text(render_svg(report), encoding="utf-8")

        print(json.dumps(report, indent=2))
        events.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

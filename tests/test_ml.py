"""Unit and integration tests for the Spark MLlib pipeline (`batch/ml.py`)."""

from __future__ import annotations

import random
from dataclasses import asdict
from pathlib import Path

from batch.ml import (
    FEATURE_COLUMNS,
    MLConfig,
    extract_features,
    load_model,
    ml_alerts,
    save_model,
    train_and_evaluate,
)
from ingestion.schema import Event
from ingestion.sources import injector
from streaming.rules import ALERT_COLUMNS, threshold_frame
from streaming.schema import EVENT_SCHEMA, enrich, with_event_time


def make_event(**kwargs) -> dict:
    defaults = dict(
        event_id="ev-1",
        timestamp=1_763_000_000_000,
        source="blockchain",
        sender="w1",
        receiver="w2",
        amount=1.0,
        price=None,
        type="transfer",
        is_injected=False,
        fraud_pattern=None,
    )
    defaults.update(kwargs)
    return asdict(Event(**defaults))


def _events_df(spark, rows):
    raw = spark.createDataFrame(rows, schema=EVENT_SCHEMA)
    return enrich(with_event_time(raw))


def test_no_leakage_columns_in_features():
    forbidden = {"source", "event_id", "is_injected", "fraud_pattern", "incident_key", "label"}
    assert set(FEATURE_COLUMNS).isdisjoint(forbidden)
    assert len(FEATURE_COLUMNS) == 11


def test_extract_features_observable_signals(spark):
    base_ms = 1_763_000_000_000
    rows = [
        # Self-transfer change output
        make_event(event_id="tx-self", timestamp=base_ms, source="blockchain", sender="wA", receiver="wA", amount=0.5),
        # Rapid relay pair w1 -> w2 -> w3 within 1s keeping 99%
        make_event(event_id="r0", timestamp=base_ms, source="blockchain", sender="w1", receiver="w2", amount=10.0),
        make_event(event_id="r1", timestamp=base_ms + 800, source="blockchain", sender="w2", receiver="w3", amount=9.9),
        # Smurfing fan-out from wS with identical amounts
        *[
            make_event(
                event_id=f"sm-{i}",
                timestamp=base_ms,
                source="blockchain",
                sender="wS",
                receiver=f"recv-{i}",
                amount=0.09,
            )
            for i in range(9)
        ],
    ]
    df = _events_df(spark, rows)
    feat = {r.event_id: r for r in extract_features(df, threshold_frame(spark)).collect()}

    assert feat["tx-self"].is_self_transfer == 1.0
    assert feat["r1"].is_self_transfer == 0.0
    assert 0.98 <= feat["r1"].relay_in_ratio <= 1.0
    assert 0.7 <= feat["r1"].relay_gap_s <= 0.9
    assert feat["sm-0"].sender_distinct_receivers >= 8.0
    assert feat["sm-0"].sender_amount_cv <= 0.01


def test_train_save_load_and_score_end_to_end(spark, tmp_path: Path):
    rng = random.Random(7)
    base_ms = 1_763_000_000_000
    rows: list[dict] = []

    # 600 legitimate events (Binance + BTC)
    wallets = [injector._wallet(rng) for _ in range(60)]
    for i in range(600):
        ts = base_ms + i * 1000
        if i % 2 == 0:
            rows.append(
                make_event(
                    event_id=f"b-{i}",
                    timestamp=ts,
                    source="binance",
                    sender="BTCUSDT",
                    receiver="BTCUSDT",
                    amount=round(rng.uniform(50.0, 4000.0), 2),
                    price=90000.0,
                    type="trade_buy",
                )
            )
        else:
            s = rng.choice(wallets)
            r = s if i % 3 == 0 else rng.choice(wallets)
            rows.append(
                make_event(
                    event_id=f"c-{i}",
                    timestamp=ts,
                    source="blockchain",
                    sender=s,
                    receiver=r,
                    amount=round(rng.uniform(0.01, 2.0), 6),
                )
            )

    # 30 labeled incidents across all 4 fraud patterns
    for idx, pat in enumerate(["large_amount"] * 12 + ["burst"] * 4 + ["smurfing"] * 6 + ["rapid_relay"] * 8):
        for ev in injector.generate_incident(pat, rng, base_ms + idx * 5000):
            rows.append(asdict(ev))

    df = _events_df(spark, rows)
    thr = threshold_frame(spark, {"BTCUSDT": 50_000.0, "BTC": 20.0})
    cfg = MLConfig(rf_trees=15, rf_depth=5, gbt_iter=10, gbt_depth=4)

    model, report = train_and_evaluate(df, thr, cfg)
    assert model is not None
    assert report is not None
    assert report["best_model"] in ("random_forest", "gbt")
    best_m = report["models"][report["best_model"]]
    assert best_m["auc_roc"] is not None and best_m["auc_roc"] > 0.85
    assert best_m["incident_recall"] is not None and best_m["incident_recall"] > 0.70

    model_dir = str(tmp_path / "fraud_ml")
    save_model(model, model_dir)
    reloaded = load_model(model_dir)
    assert reloaded is not None

    alerts_df = ml_alerts(df, thr, reloaded, prob_threshold=0.65)
    assert alerts_df.columns == ALERT_COLUMNS
    alerts = alerts_df.collect()
    assert len(alerts) > 0
    assert all(a.rule == "ml" for a in alerts)
    tp = sum(1 for a in alerts if a.is_true_positive)
    assert tp / len(alerts) > 0.70

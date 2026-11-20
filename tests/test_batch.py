import random

import pytest

from ingestion.sources import injector
from tests.factories import T0, legit_traffic

pytest.importorskip("pyspark")

from batch.jobs import evaluate, fit_thresholds, hourly_volume, load_events  # noqa: E402
from streaming.rules import RULE_TARGETS, RuleConfig, all_alerts, threshold_frame  # noqa: E402
from streaming.schema import partition_columns  # noqa: E402

HOUR = 3_600_000


def injected(per_pattern=5):
    rng = random.Random(11)
    events = []
    for pattern in RULE_TARGETS.values():
        for i in range(per_pattern):
            events += injector.generate_incident(pattern, rng, T0 + 60_000 + i * 300_000)
    return events


@pytest.fixture
def archive(spark, events_df, tmp_path):
    events = legit_traffic() + injected()
    late = legit_traffic(10, 10, seed=2, start=T0 + 3 * HOUR, span_ms=60_000)
    path = str(tmp_path / "events")
    partition_columns(events_df(events + late)).drop("asset", "incident_key").write.partitionBy(
        "date", "hour"
    ).parquet(path)
    return path, len(events)


def test_load_events_prunes_to_the_lookback_window(spark, archive):
    path, n = archive
    events = load_events(spark, path, T0, T0 + HOUR)
    assert events.count() == n
    assert {"asset", "incident_key"} <= set(events.columns)


def test_hourly_volume_counts_per_hour_and_source(spark, archive):
    path, n = archive
    docs = hourly_volume(load_events(spark, path, T0, T0 + 4 * HOUR))
    assert sum(d["events"] for d in docs) == n + 20
    assert {d["source"] for d in docs} == {"binance", "blockchain", "injector"}
    injector_docs = [d for d in docs if d["source"] == "injector"]
    assert sum(d["injected"] for d in injector_docs) == len(injected())
    assert all(d["doc_id"] == f"hourly_volume:{d['hour']}:{d['source']}" for d in docs)
    assert all(d["hour"] % HOUR == 0 for d in docs)


def test_thresholds_are_fitted_on_legit_traffic_only(spark, archive):
    path, _ = archive
    events = load_events(spark, path, T0, T0 + HOUR)
    fitted = {t["asset"]: t for t in fit_thresholds(events, min_samples=100)}
    assert set(fitted) == {"BTC", "BTCUSDT"}  # injected-only symbols lack legit samples
    assert fitted["BTC"]["threshold"] < 25.0  # below the smallest injected large transfer
    assert fitted["BTC"]["samples"] == 600


def test_threshold_tuning_trades_recall_for_fewer_false_positives(spark, events_df):
    legit = legit_traffic(n_trades=0, n_transfers=2000)
    large = [e for e in injected(per_pattern=40) if e.fraud_pattern == "large_amount" and e.price is None]
    fitted = fit_thresholds(events_df(legit + large), quantiles=(0.9, 0.99, 0.9999), min_samples=100)
    btc = next(t for t in fitted if t["asset"] == "BTC")
    assert btc["quantile"] == 0.9999  # every candidate catches all large transfers; keep the fewest alerts
    assert btc["fn"] == 0 and btc["tp"] == len(large)
    assert btc["fp"] <= 1


def test_evaluate_reports_precision_and_recall_per_rule_and_pattern(spark, archive):
    path, _ = archive
    events = load_events(spark, path, T0, T0 + HOUR).cache()
    published = {t["asset"]: t["threshold"] for t in fit_thresholds(events, min_samples=100)}
    alerts = all_alerts(events, threshold_frame(spark, published), RuleConfig())
    rule_docs, pattern_docs = evaluate(events, alerts, hours=1.0)

    rules = {d["rule"]: d for d in rule_docs}
    assert set(rules) == set(RULE_TARGETS) | {"all"}
    for rule in ("burst", "smurfing", "relay"):
        assert rules[rule]["precision"] == 1.0
        assert rules[rule]["recall"] == 1.0
    assert rules["amount"]["recall"] == 1.0
    assert rules["amount"]["tp"] >= 5  # relay hops of 5+ BTC are large too
    assert rules["all"]["incidents"] == 20 and rules["all"]["detected"] == 20

    patterns = {d["pattern"]: d for d in pattern_docs}
    assert set(patterns) == set(RULE_TARGETS.values())
    assert all(d["detection_rate"] == 1.0 for d in patterns.values())
    assert patterns["burst"]["alerts"] == 5

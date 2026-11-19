import random

import pytest

from ingestion.schema import Event
from ingestion.sources import injector
from tests.factories import T0, legit_traffic

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from streaming.rules import (  # noqa: E402
    ALERT_COLUMNS,
    RuleConfig,
    all_alerts,
    amount_alerts,
    relay_alerts,
    threshold_frame,
    window_alerts,
)
from streaming.schema import decode, enrich  # noqa: E402

START = T0 + 30_000


def incident(pattern, seed=3, now=START):
    return injector.generate_incident(pattern, random.Random(seed), now)


def transfer(i, sender, receiver, amount, ts=START, source="blockchain"):
    return Event(
        event_id=f"{source}:{i}:0", timestamp=ts, source=source, sender=sender, receiver=receiver,
        amount=amount, price=None, type="transfer",
    )


def by_rule(alerts, rule):
    return [a for a in alerts.collect() if a.rule == rule]


def test_amount_rule_uses_published_threshold_then_defaults(spark, events_df):
    trade = lambda i, amount: Event(  # noqa: E731
        event_id=f"binance:ETHUSDT:{i}", timestamp=START, source="binance", sender="ETHUSDT", receiver="ETHUSDT",
        amount=amount, price=2500.0, type="trade_buy",
    )
    events = events_df([trade(1, 30_000.0), trade(2, 60_000.0), transfer(3, "bc1qa", "bc1qb", 25.0)])

    defaults = amount_alerts(events, threshold_frame(spark))
    assert sorted(a.event_ids[0] for a in defaults.collect()) == ["binance:ETHUSDT:2", "blockchain:3:0"]

    fitted = amount_alerts(events, threshold_frame(spark, {"ETHUSDT": 20_000.0, "BTC": 30.0}))
    hits = {a.event_ids[0]: a for a in fitted.collect()}
    assert sorted(hits) == ["binance:ETHUSDT:1", "binance:ETHUSDT:2"]
    assert hits["binance:ETHUSDT:1"].threshold == 20_000.0
    assert hits["binance:ETHUSDT:1"].is_true_positive is False


def test_amount_rule_flags_injected_large_amounts(spark, events_df):
    events = [e for seed in range(20) for e in incident("large_amount", seed)]
    alerts = amount_alerts(events_df(events), threshold_frame(spark)).collect()
    assert len(alerts) == 20
    assert all(a.is_true_positive and a.fraud_patterns == ["large_amount"] for a in alerts)
    assert all(len(a.incident_keys) == 1 for a in alerts)


def test_alert_columns_are_identical_across_rules(spark, events_df):
    events = events_df(incident("burst"))
    for df in (amount_alerts(events, threshold_frame(spark)), window_alerts(events), relay_alerts(events)):
        assert df.columns == ALERT_COLUMNS


def test_burst_collapses_overlapping_windows_into_one_alert(events_df):
    events = incident("burst")
    alerts = by_rule(window_alerts(events_df(events)), "burst")
    assert {a.alert_id for a in alerts} and len({a.alert_id for a in alerts}) == 1
    a = alerts[0]
    assert a.n_events == len(events) and a.n_injected == len(events)
    assert a.is_true_positive and a.fraud_patterns == ["burst"]
    assert a.entity == events[0].sender


def test_smurfing_flags_near_identical_fan_out(events_df):
    events = incident("smurfing")
    alerts = window_alerts(events_df(events)).collect()
    assert {a.rule for a in alerts} == {"smurfing"}
    assert alerts[0].n_events == len(events)


def test_multi_output_transaction_is_neither_burst_nor_smurfing(events_df):
    rng = random.Random(5)
    batch_tx = [transfer(i, "bc1qexchange", f"bc1qcustomer{i}", rng.uniform(0.001, 3.0)) for i in range(30)]
    assert window_alerts(events_df(batch_tx)).count() == 0


def test_equal_output_coinjoin_is_a_labeled_false_positive(events_df):
    coinjoin = [transfer(i, "bc1qmixer", f"bc1qpeer{i}", 0.1) for i in range(10)]
    alerts = window_alerts(events_df(coinjoin)).collect()
    assert {(a.alert_id, a.rule, a.is_true_positive) for a in alerts} == {(alerts[0].alert_id, "smurfing", False)}


def test_zero_amount_fan_out_does_not_divide_by_zero(events_df):
    dust = [transfer(i, "bc1qdust", f"bc1qd{i}", 0.0) for i in range(10)]
    assert window_alerts(events_df(dust)).count() == 0


def test_relay_emits_one_alert_per_hop_pair(events_df):
    events = incident("rapid_relay")
    alerts = relay_alerts(events_df(events)).collect()
    assert len(alerts) == len(events) - 1
    assert all(a.is_true_positive and a.n_events == 2 for a in alerts)
    assert {a.entity for a in alerts} == {e.sender for e in events[1:]}


def test_relay_ignores_self_transfers_and_slow_or_shrinking_hops(events_df):
    events = [
        transfer(1, "bc1qself", "bc1qself", 1.0),
        transfer(2, "bc1qa", "bc1qb", 1.0),
        transfer(3, "bc1qb", "bc1qc", 1.0, ts=START + 120_000),  # too slow
        transfer(4, "bc1qd", "bc1qe", 1.0),
        transfer(5, "bc1qe", "bc1qf", 0.5),  # forwards only half
        transfer(6, "bc1qg", "bc1qh", 1.0),
        transfer(7, "bc1qh", "bc1qg", 0.99),  # ping-pong back to the sender
    ]
    assert relay_alerts(events_df(events)).count() == 0


def test_rules_stay_quiet_on_legit_traffic(spark, events_df):
    alerts = all_alerts(events_df(legit_traffic()), threshold_frame(spark), RuleConfig())
    assert alerts.where(F.col("rule") != "amount").count() == 0


def run_stream(spark, tmp_path, events, build, mode):
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    (inbox / "part.json").write_text("\n".join(e.to_json().decode() for e in events) + "\n")
    raw = spark.readStream.format("text").load(str(inbox)).select(
        F.col("value").cast("binary").alias("value"), F.lit(0).alias("partition"),
        F.lit(0).cast("long").alias("offset"), F.current_timestamp().alias("timestamp"),
    )
    collected = []
    query = (
        build(enrich(decode(raw)))
        .writeStream.outputMode(mode)
        .foreachBatch(lambda df, _: collected.extend(df.collect()))
        .option("checkpointLocation", str(tmp_path / "ckpt"))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination(180)
    assert query.exception() is None
    return collected


def test_streaming_window_rules_emit_in_update_mode(spark, tmp_path):
    events = incident("burst", seed=1) + incident("smurfing", seed=2) + legit_traffic(50, 50)
    rows = run_stream(spark, tmp_path, events, lambda e: window_alerts(e, watermark="2 minutes"), "update")
    assert {r.rule for r in rows} == {"burst", "smurfing"}
    assert all(r.is_true_positive for r in rows)


def test_streaming_relay_join_with_watermark(spark, tmp_path):
    events = incident("rapid_relay", seed=4) + legit_traffic(0, 100)
    rows = run_stream(spark, tmp_path, events, lambda e: relay_alerts(e, watermark="2 minutes"), "append")
    assert len({r.alert_id for r in rows}) == len(incident("rapid_relay", seed=4)) - 1

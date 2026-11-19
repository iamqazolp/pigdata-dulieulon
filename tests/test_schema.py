from dataclasses import fields
import json

import pytest

from ingestion.schema import Event

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from streaming.schema import EVENT_COLUMNS, decode, partition_columns  # noqa: E402

TS = 1_794_000_000_000  # 2026-11-06T21:20:00Z


def test_spark_schema_matches_event_dataclass():
    assert EVENT_COLUMNS == [f.name for f in fields(Event)]


def kafka_rows(spark, values):
    return spark.createDataFrame(
        [(v.encode() if isinstance(v, str) else v, 0, i, None) for i, v in enumerate(values)],
        "value binary, partition int, offset long, timestamp timestamp",
    )


def event(**kw):
    base = dict(
        event_id="blockchain:ab:0",
        timestamp=TS,
        source="blockchain",
        sender="bc1qa",
        receiver="bc1qb",
        amount=0.5,
        price=None,
        type="transfer",
    )
    return Event(**{**base, **kw})


def test_decode_parses_event_json_and_drops_garbage(spark):
    good = event().to_json().decode()
    df = decode(kafka_rows(spark, [good, "not json", json.dumps({"event_id": "x"})]), keep_kafka_meta=True)
    rows = df.collect()
    assert len(rows) == 1
    row = rows[0]
    assert row.event_id == "blockchain:ab:0"
    assert row.event_time.timestamp() * 1000 == TS
    assert row.kafka_offset == 0
    assert row.is_injected is False and row.fraud_pattern is None


def test_partition_columns_use_utc_event_time(spark):
    df = partition_columns(decode(kafka_rows(spark, [event(timestamp=TS).to_json()])))
    row = df.select("date", "hour").first()
    assert (row.date, row.hour) == ("2026-11-06", 21)


def test_enrich_assigns_asset_and_ground_truth_incident(events_df):
    events = [
        event(event_id="binance:BTCUSDT:1", source="binance", sender="BTCUSDT", receiver="BTCUSDT", price=1.0,
              type="trade_buy"),
        event(),
        event(event_id="paysim:7", source="paysim", sender="C1", receiver="C2", type="TRANSFER",
              is_injected=True, fraud_pattern="paysim_fraud"),
        event(event_id="injector:burst:00ff00ff00ff:3", source="injector", is_injected=True, fraud_pattern="burst"),
    ]
    rows = {r.event_id: r for r in events_df(events).collect()}
    assert rows["binance:BTCUSDT:1"].asset == "BTCUSDT"
    assert rows["blockchain:ab:0"].asset == "BTC"
    assert rows["paysim:7"].asset == "PAYSIM"
    assert rows["blockchain:ab:0"].incident_key is None
    assert rows["paysim:7"].incident_key == "paysim:7"
    assert rows["injector:burst:00ff00ff00ff:3"].incident_key == "injector:burst:00ff00ff00ff"


def test_archive_stream_writes_date_hour_partitions(spark, tmp_path):
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    lines = [event(event_id=f"blockchain:{i}:0", timestamp=TS + i * 1_200_000).to_json().decode() for i in range(4)]
    (inbox / "batch.json").write_text("\n".join(lines) + "\n")

    raw = (
        spark.readStream.format("text").load(str(inbox))
        .select(F.col("value").cast("binary").alias("value"), F.lit(0).alias("partition"),
                F.lit(0).cast("long").alias("offset"), F.current_timestamp().alias("timestamp"))
    )
    out = tmp_path / "events"
    query = (
        partition_columns(decode(raw, keep_kafka_meta=True))
        .writeStream.format("parquet")
        .option("path", str(out))
        .option("checkpointLocation", str(tmp_path / "ckpt"))
        .partitionBy("date", "hour")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination(120)

    hours = sorted(p.name for p in (out / "date=2026-11-06").iterdir())
    assert hours == ["hour=21", "hour=22"]
    assert spark.read.parquet(str(out)).count() == 4

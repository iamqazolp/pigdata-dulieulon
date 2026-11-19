import os
import sys
from dataclasses import asdict

import pytest


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[2]")
        .appName("pigdata-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def events_df(spark):
    from streaming.schema import EVENT_SCHEMA, enrich, with_event_time

    def build(events):
        rows = [asdict(e) for e in events]
        return enrich(with_event_time(spark.createDataFrame(rows, EVENT_SCHEMA)))

    return build

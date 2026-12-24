"""pytest tests/ : pseudonymisation, simulation, qualité, features et labels."""
from datetime import datetime, timedelta, timezone

import os
import sys

import pytest
from pyspark.sql import SparkSession

from pipeline import transforms as T
from simulator import model

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()


def test_pseudonym_depends_on_salt():
    assert model.pseudonym("DRV-1", "a") != model.pseudonym("DRV-1", "b")
    assert "DRV" not in model.pseudonym("DRV-1", "a")


def test_quality_split_and_dedup(spark):
    import json
    good = model.reading(1, datetime(2026, 9, 1, 10, tzinfo=timezone.utc), "s")
    bad = dict(good, msg_id="x", tp3=-999.0)
    rows = [(json.dumps(m), datetime(2026, 9, 1)) for m in (good, good, bad)]
    parsed = T.parse_telemetry(spark.createDataFrame(rows, "value string, ingest_ts timestamp"))
    valid, rejected = T.split_quality(parsed)
    assert valid.count() == 1
    assert [r["reason"] for r in rejected.collect()] == ["tp3 hors plage"]


def test_label_uses_only_the_future(spark):
    t0 = datetime(2026, 9, 1, tzinfo=timezone.utc)
    feats = spark.createDataFrame([("B", t0 + timedelta(hours=h)) for h in range(200)], "bus_id string, hour timestamp")
    pannes = spark.createDataFrame([("B", t0 + timedelta(hours=100))], "bus_id string, debut timestamp")
    out = T.label(feats, pannes)
    hours = lambda df: sorted(int((r["hour"].timestamp() - t0.timestamp()) // 3600) for r in df.collect())
    assert hours(out.filter("label = 1")) == list(range(51, 100))
    assert max(hours(out)) <= 199 - 48

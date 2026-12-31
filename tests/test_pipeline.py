import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "jobs"))

from prepare_landing import landing_day  # noqa: E402


def test_landing_day_rules():
    assert landing_day("2018-06-15", "2018-07-01", "2018-08-31") == "2018-07-01"  # history -> first day
    assert landing_day("2018-07-10", "2018-07-01", "2018-08-31") == "2018-07-10"  # inside window
    assert landing_day("2018-09-01", "2018-07-01", "2018-08-31") is None          # after window -> dropped


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    from common import spark_session

    session = spark_session("tests")
    yield session
    session.stop()


def test_orders_quarantine_and_dedupe(spark):
    from silver_transform import clean_orders

    cols = ["order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at",
            "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date",
            "_ingest_date", "_ingested_at"]
    rows = [
        ("o1", "c1", " Delivered ", "2018-01-02 10:00:00", "", "", "2018-01-05 10:00:00", "2018-01-10 00:00:00",
         "2018-01-02", "2018-01-02 01:00:00"),
        ("o1", "c1", "delivered", "2018-01-02 10:00:00", "", "", "2018-01-05 10:00:00", "2018-01-10 00:00:00",
         "2018-01-03", "2018-01-03 01:00:00"),  # same order delivered again a day later
        ("o2", "c2", "delivered", "2018-01-02 10:00:00", "", "", "2018-01-01 09:00:00", "2018-01-10 00:00:00",
         "2018-01-02", "2018-01-02 01:00:00"),  # delivered before purchase
    ]
    from pyspark.sql import functions as F

    df = spark.createDataFrame(rows, cols).withColumn("_ingested_at", F.to_timestamp("_ingested_at"))
    good, bad = clean_orders(df)
    good_rows = good.collect()
    assert [r.order_id for r in good_rows] == ["o1"]
    assert good_rows[0].order_status == "delivered"
    assert str(good_rows[0]._ingest_date) == "2018-01-03"  # latest copy kept
    assert [r._reject_reason for r in bad.collect()] == ["delivered before purchase"]

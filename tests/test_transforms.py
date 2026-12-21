import os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from pyspark.sql import SparkSession
from etl import transforms as T


@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    yield s
    s.stop()


def mk(spark, rows):
    cols = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "status", "order_ts", "updated_at"]
    return spark.createDataFrame(rows, cols)


def test_split_valid_invalid(spark):
    df = mk(spark, [
        ("O1", "C1", "P1", "2", "10.5", " shipped ", "2026-01-01T10:00:00", "2026-01-01T10:00:00"),
        ("", "C1", "P1", "2", "10", "PLACED", "2026-01-01T10:00:00", "x"),
        ("O3", "C1", "P1", "-1", "10", "PLACED", "2026-01-01T10:00:00", "x"),
        ("O4", "C1", "P1", "1", "10", "WEIRD", "2026-01-01T10:00:00", "x"),
        ("O5", "C1", "P1", "1", "10", "PLACED", "garbage", "x"),
    ])
    valid, bad = T.split_valid_invalid(T.clean_orders(df))
    assert [r.order_id for r in valid.collect()] == ["O1"]
    assert valid.first().status == "SHIPPED"
    assert {r.dq_reason for r in bad.collect()} == {"missing_order_id", "bad_quantity", "bad_status", "bad_timestamp"}


def test_dedupe_keeps_latest(spark):
    df = spark.createDataFrame([("O1", 1, "a"), ("O1", 3, "c"), ("O1", 2, "b"), ("O2", 1, "z")], ["order_id", "u", "v"])
    out = {r.order_id: r.v for r in T.dedupe_latest(df, "order_id", "u").collect()}
    assert out == {"O1": "c", "O2": "z"}


def test_gold_excludes_cancelled(spark):
    df = T.add_order_amount(T.clean_orders(mk(spark, [
        ("O1", "C1", "P1", "2", "10", "DELIVERED", "2026-01-01T10:00:00", "x"),
        ("O2", "C1", "P1", "5", "10", "CANCELLED", "2026-01-01T11:00:00", "x"),
        ("O3", "C2", "P2", "1", "100", "SHIPPED", "2026-01-02T09:00:00", "x"),
    ])))
    d = {str(r.order_date): float(r.revenue) for r in T.daily_sales(df).collect()}
    assert d == {"2026-01-01": 20.0, "2026-01-02": 100.0}
    c = {r.customer_id: float(r.lifetime_value) for r in T.customer_summary(df).collect()}
    assert c == {"C1": 20.0, "C2": 100.0}

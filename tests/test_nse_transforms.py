import os, sys, datetime as dt
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from pyspark.sql import SparkSession
from etl import nse_transforms as T

@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    yield s
    s.stop()

COLS = ["date","symbol","series","isin","open","high","low","close","last","prev_close","volume","turnover","trades","_source_file","_ingested_at"]
def bronze(spark, rows):
    return spark.createDataFrame([r + ("f", dt.datetime(2026, 1, 1)) for r in rows], COLS)

def test_clean_and_split(spark):
    df = bronze(spark, [
        ("2026-01-02"," abc ","eq","","10","12","9","11","11","10","100","1100","5"),
        ("not-a-date","X","EQ","","1","1","1","1","1","1","1","1",""),
        ("2026-01-02","Y","EQ","","1","1","1","0","1","1","1","1",""),
        ("2026-01-02","Z","EQ","","1","1","2","1","1","1","1","1",""),
        ("2026-01-02","W","EQ","","1","2","1","1","1","1","-5","1",""),
    ])
    valid, bad = T.split_valid_invalid(T.clean_prices(df))
    v = valid.collect()
    assert len(v) == 1 and v[0].symbol == "ABC" and v[0].series == "EQ" and v[0].isin is None
    assert {r.dq_reason for r in bad.collect()} == {"bad_date", "bad_close", "high_below_low", "bad_volume"}

def test_dedupe_keeps_latest_ingest(spark):
    rows = [("2026-01-02","A","EQ","","1","2","1","1","1","1","1","1","1","f",dt.datetime(2026,1,1)),
            ("2026-01-02","A","EQ","","1","2","1","9","9","1","1","1","1","f",dt.datetime(2026,1,5))]
    c = T.clean_prices(spark.createDataFrame(rows, COLS))
    out = T.dedupe_latest(c).collect()
    assert len(out) == 1 and float(out[0].close) == 9.0

def test_gold_tables(spark):
    def r(d, s, close, prev, vol=1000000):
        return (d, s, "EQ", "", str(prev), str(max(close, prev) + 1), "1", str(close), str(close), str(prev), str(vol), str(close * vol), "1")
    df = T.add_returns(T.clean_prices(bronze(spark, [
        r("2026-01-01","AAA",110,100), r("2026-01-01","BBB",90,100), r("2026-01-01","CCC",100,100),
        r("2026-01-02","AAA",121,110),
    ])))
    d = {str(x.trade_date): x for x in T.daily_market_summary(df).collect()}
    assert d["2026-01-01"].advances == 1 and d["2026-01-01"].declines == 1 and d["2026-01-01"].stocks_traded == 3
    m = T.top_movers(df, 1).filter("trade_date = '2026-01-01'").collect()
    assert {(x.direction, x.symbol) for x in m} == {("GAINER","AAA"), ("LOSER","BBB")}
    pc = {(str(x.trade_date), x.symbol): float(x.pct_change) for x in df.collect()}
    assert pc[("2026-01-01","AAA")] == 10.0 and pc[("2026-01-01","BBB")] == -10.0
    ohlc = T.monthly_ohlc(df).filter("symbol = 'AAA'").first()
    assert float(ohlc.open) == 100.0 and float(ohlc.close) == 121.0 and ohlc.trading_days == 2
    assert float(ohlc.month_return_pct) == 21.0   # 1.10 * 1.10 - 1
    ma = T.stock_daily_metrics(df).filter("symbol='AAA' and trade_date='2026-01-02'").first()
    assert float(ma.ma_20) == 115.5


def test_split_day_is_not_a_crash(spark):
    # bonus 1:1: prev_close 2655.70 (raw), opens ~1337, closes 1334.35 -> real move is -0.2%, not -49.8%
    df = T.add_returns(T.clean_prices(bronze(spark, [
        ("2024-10-25","REL","EQ","","2687","2688","2644","2655.70","2655.70","2679.60","100","100","1"),
        ("2024-10-28","REL","EQ","","1337","1353","1322.1","1334.35","1335","2655.70","100","100","1"),
        ("2024-10-29","REL","EQ","","1328.1","1343.2","1320.3","1340","1340","1334.35","100","100","1"),
    ])))
    r = {str(x.trade_date): x for x in df.collect()}
    assert r["2024-10-28"].corp_action_suspected is True
    assert abs(float(r["2024-10-28"].pct_change) - (-0.20)) < 0.02      # from open 1337 -> 1334.35
    assert r["2024-10-25"].corp_action_suspected is False
    m = T.monthly_ohlc(df).first()
    assert -2 < float(m.month_return_pct) < 2                             # not -50%

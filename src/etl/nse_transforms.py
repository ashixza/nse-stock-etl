"""Pure PySpark transforms for NSE price data (bronze -> silver -> gold). Unit-testable locally."""
from pyspark.sql import DataFrame, Window, functions as F

KEY = ["trade_date", "symbol", "series"]


def clean_prices(df: DataFrame) -> DataFrame:
    """Type the all-string bronze columns. try_cast -> bad values become NULL (safe under ANSI mode)."""
    px = lambda c: F.expr(f"try_cast({c} AS decimal(14,2))")
    return (
        df.select(
            F.expr("try_cast(date AS date)").alias("trade_date"),
            F.upper(F.trim("symbol")).alias("symbol"),
            F.upper(F.trim("series")).alias("series"),
            F.nullif(F.trim("isin"), F.lit("")).alias("isin"),
            px("open").alias("open"), px("high").alias("high"), px("low").alias("low"),
            px("close").alias("close"), px("last").alias("last"), px("prev_close").alias("prev_close"),
            F.expr("try_cast(volume AS bigint)").alias("volume"),
            F.expr("try_cast(turnover AS decimal(20,2))").alias("turnover"),
            F.expr("try_cast(trades AS bigint)").alias("trades"),
            "_source_file", "_ingested_at",
        )
    )


def split_valid_invalid(df: DataFrame):
    """(valid, quarantined). Quarantined rows carry `dq_reason`."""
    reason = (
        F.when(F.col("trade_date").isNull(), "bad_date")
        .when(F.col("symbol").isNull() | (F.col("symbol") == ""), "missing_symbol")
        .when(F.col("close").isNull() | (F.col("close") <= 0), "bad_close")
        .when(F.col("open").isNull() | (F.col("open") < 0), "bad_open")
        .when(F.col("high").isNull() | F.col("low").isNull() | (F.col("high") < F.col("low")), "high_below_low")
        .when(F.col("volume").isNull() | (F.col("volume") < 0), "bad_volume")
    )
    flagged = df.withColumn("dq_reason", reason)
    return flagged.filter("dq_reason IS NULL").drop("dq_reason"), flagged.filter("dq_reason IS NOT NULL")


def dedupe_latest(df: DataFrame) -> DataFrame:
    """One row per (trade_date, symbol, series): keep the most recently ingested."""
    w = Window.partitionBy(*KEY).orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def add_returns(df: DataFrame) -> DataFrame:
    """Daily change vs previous close.

    NSE `prev_close` is NOT adjusted for splits/bonus issues. If a stock opens below 60% or above ~167% of
    prev_close, that is (almost surely) a corporate action, not a real move (circuit limits prevent such gaps),
    so the change is measured from the open instead and the row is flagged `corp_action_suspected`.
    """
    ratio = F.col("open") / F.col("prev_close")
    corp = (F.col("prev_close") > 0) & (F.col("open") > 0) & ((ratio < 0.6) | (ratio > 1 / 0.6))
    base = F.when(corp, F.col("open")).otherwise(F.col("prev_close"))
    chg = F.col("close") - base
    return (
        df.withColumn("corp_action_suspected", F.coalesce(corp, F.lit(False)))
        .withColumn("adj_prev_close", base.cast("decimal(14,2)"))
        .withColumn("price_change", chg.cast("decimal(14,2)"))
        .withColumn("pct_change", F.when(base > 0, F.round(chg / base * 100, 2)))
    )


# ---------------- GOLD ----------------
def equity_only(df: DataFrame) -> DataFrame:
    return df.filter(F.col("series") == "EQ")


def daily_market_summary(df: DataFrame) -> DataFrame:
    e = equity_only(df)
    return e.groupBy("trade_date").agg(
        F.count("*").alias("stocks_traded"),
        F.sum("volume").alias("total_volume"),
        F.sum("turnover").alias("total_turnover"),
        F.sum(F.when(F.col("pct_change") > 0, 1).otherwise(0)).alias("advances"),
        F.sum(F.when(F.col("pct_change") < 0, 1).otherwise(0)).alias("declines"),
        F.round(F.avg("pct_change"), 2).alias("avg_pct_change"),
    )


def stock_daily_metrics(df: DataFrame) -> DataFrame:
    """Per-stock daily rows with 20-day moving average and 20-day average volume."""
    e = equity_only(df)
    w20 = Window.partitionBy("symbol").orderBy("trade_date").rowsBetween(-19, 0)
    return (
        e.select("trade_date", "symbol", "close", "volume", "turnover", "pct_change")
        .withColumn("ma_20", F.round(F.avg("close").over(w20), 2))
        .withColumn("avg_volume_20", F.round(F.avg("volume").over(w20), 0))
    )


def top_movers(df: DataFrame, n: int = 10) -> DataFrame:
    """Top n gainers and losers per day (EQ, min turnover filter to ignore illiquid stocks)."""
    e = equity_only(df).filter(F.col("pct_change").isNotNull() & (F.col("turnover") >= 1_000_000))
    gain = Window.partitionBy("trade_date").orderBy(F.col("pct_change").desc())
    lose = Window.partitionBy("trade_date").orderBy(F.col("pct_change").asc())
    g = e.withColumn("rank", F.row_number().over(gain)).filter(F.col("rank") <= n).withColumn("direction", F.lit("GAINER"))
    l = e.withColumn("rank", F.row_number().over(lose)).filter(F.col("rank") <= n).withColumn("direction", F.lit("LOSER"))
    cols = ["trade_date", "direction", "rank", "symbol", "close", "pct_change", "volume", "turnover"]
    return g.select(*cols).unionByName(l.select(*cols))


def monthly_ohlc(df: DataFrame) -> DataFrame:
    e = equity_only(df).withColumn("month", F.trunc("trade_date", "month"))
    first = Window.partitionBy("symbol", "month").orderBy("trade_date")
    last = Window.partitionBy("symbol", "month").orderBy(F.col("trade_date").desc())
    o = e.withColumn("_f", F.row_number().over(first)).withColumn("_l", F.row_number().over(last))
    return o.groupBy("symbol", "month").agg(
        F.max(F.when(F.col("_f") == 1, F.col("open"))).alias("open"),
        F.max("high").alias("high"),
        F.min("low").alias("low"),
        F.max(F.when(F.col("_l") == 1, F.col("close"))).alias("close"),
        F.sum("volume").alias("volume"),
        F.sum("turnover").alias("turnover"),
        F.countDistinct("trade_date").alias("trading_days"),
        # split/bonus-proof monthly return: compound daily close/adj_prev_close
        F.round((F.exp(F.sum(F.when(F.col("adj_prev_close") > 0, F.log(F.col("close") / F.col("adj_prev_close"))))) - 1) * 100, 2)
        .alias("month_return_pct"),
    )

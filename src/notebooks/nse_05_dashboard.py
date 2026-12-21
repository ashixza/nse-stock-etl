# Databricks notebook source
# MAGIC %md # NSE Interactive Dashboard
# MAGIC **How to use:** change the widgets at the top (stock, dates, Top-N), then click **Run all**.
# MAGIC **Note:** NSE price files are *not* adjusted for splits/bonus issues, so candlestick charts show a price drop on those dates. Monthly returns *are* adjusted.
# MAGIC Tip: click the notebook's **Dashboard / "Add to dashboard"** icon to publish selected charts as a dashboard.

# COMMAND ----------
import os, sys
sys.path.append(os.path.join(os.getcwd(), ".."))
from pyspark.sql import functions as F
from etl import dashboard as D

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "nse_etl")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
fq = lambda t: f"`{catalog}`.`{schema}`.{t}"

summary_all = spark.table(fq("gold_nse_daily_market_summary"))
bounds = summary_all.agg(F.min("trade_date"), F.max("trade_date")).first()
top_symbols = [r.symbol for r in (spark.table(fq("gold_nse_monthly_ohlc")).groupBy("symbol")
               .agg(F.sum("turnover").alias("t")).orderBy(F.col("t").desc()).limit(300).collect())]

dbutils.widgets.combobox("symbol", "RELIANCE", top_symbols)        # pick or type any symbol
dbutils.widgets.text("start_date", str(bounds[1] - __import__("datetime").timedelta(days=730)))   # default: last 2 years
dbutils.widgets.text("end_date", str(bounds[1]))
dbutils.widgets.dropdown("top_n", "15", ["5", "10", "15", "20", "30"])
symbol = dbutils.widgets.get("symbol").strip().upper()
start, end, top_n = dbutils.widgets.get("start_date"), dbutils.widgets.get("end_date"), int(dbutils.widgets.get("top_n"))
print(f"data available: {bounds[0]} -> {bounds[1]} | showing {symbol} from {start} to {end}")

in_range = (F.col("trade_date") >= F.lit(start)) & (F.col("trade_date") <= F.lit(end))

# COMMAND ----------
# MAGIC %md ## 1 · Market snapshot

# COMMAND ----------
summary = D.to_pdf(summary_all.filter(in_range))
kpis = D.kpi_summary(summary)
displayHTML("<div style='display:flex;gap:14px;font-family:sans-serif;flex-wrap:wrap'>" + "".join(
    f"<div style='border:1px solid #e2e8f0;border-radius:10px;padding:12px 18px;min-width:160px'>"
    f"<div style='color:#64748b;font-size:12px'>{k}</div><div style='font-size:22px;font-weight:700'>{v}</div></div>"
    for k, v in kpis.items()) + "</div>")

# COMMAND ----------
D.fig_turnover(summary).show()

# COMMAND ----------
D.fig_advance_decline(summary).show()

# COMMAND ----------
# MAGIC %md ## 2 · One stock deep-dive (uses the `symbol` widget)

# COMMAND ----------
prices = D.to_pdf(
    spark.table(fq("silver_nse_prices")).filter((F.col("series") == "EQ") & (F.col("symbol") == symbol) & in_range)
    .select("trade_date", "open", "high", "low", "close", "volume")
    .join(spark.table(fq("gold_nse_stock_daily_metrics")).filter(F.col("symbol") == symbol).select("trade_date", "ma_20"), "trade_date", "left"))
if prices.empty:
    displayHTML(f"<b>No data for {symbol} in this date range.</b> Check the symbol spelling and dates.")
else:
    D.fig_candles(prices, symbol).show()

# COMMAND ----------
ohlc = D.to_pdf(spark.table(fq("gold_nse_monthly_ohlc")).filter(F.col("symbol") == symbol))
if not ohlc.empty:
    D.fig_monthly_heatmap(ohlc, symbol).show()

# COMMAND ----------
# MAGIC %md ## 3 · Leaders and movers

# COMMAND ----------
top = D.to_pdf(spark.table(fq("gold_nse_stock_daily_metrics")).filter(in_range)
               .groupBy("symbol").agg(F.sum("turnover").alias("turnover"))
               .orderBy(F.col("turnover").desc()).limit(top_n))
D.fig_top_turnover(top, top_n).show()

# COMMAND ----------
movers_all = spark.table(fq("gold_nse_top_movers"))
day = movers_all.filter(F.col("trade_date") <= F.lit(end)).agg(F.max("trade_date")).first()[0]
D.fig_movers(D.to_pdf(movers_all.filter(F.col("trade_date") == day).filter(F.col("rank") <= top_n)), str(day)).show()

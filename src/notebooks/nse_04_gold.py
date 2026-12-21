# Databricks notebook source
# MAGIC %md ## NSE 04 · Gold: analytics tables
# MAGIC | table | what |
# MAGIC |---|---|
# MAGIC | `gold_nse_daily_market_summary` | per day: stocks traded, volume, turnover, advances/declines |
# MAGIC | `gold_nse_stock_daily_metrics` | per stock per day: close, 20-day moving avg, 20-day avg volume |
# MAGIC | `gold_nse_top_movers` | top 10 gainers + losers per day |
# MAGIC | `gold_nse_monthly_ohlc` | per stock per month: open/high/low/close/volume |

# COMMAND ----------
import os, sys
sys.path.append(os.path.join(os.getcwd(), ".."))
from etl.nse_transforms import daily_market_summary, stock_daily_metrics, top_movers, monthly_ohlc

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "nse_etl")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
fq = lambda t: f"`{catalog}`.`{schema}`.{t}"

silver = spark.table(fq("silver_nse_prices"))

def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(fq(name))
    print(f"{name}: {spark.table(fq(name)).count():,} rows")

save(daily_market_summary(silver), "gold_nse_daily_market_summary")
save(stock_daily_metrics(silver), "gold_nse_stock_daily_metrics")
save(top_movers(silver), "gold_nse_top_movers")
save(monthly_ohlc(silver), "gold_nse_monthly_ohlc")

# COMMAND ----------
# MAGIC %sql
# MAGIC -- Example: biggest gainers on the latest trading day (edit catalog.schema if different)
# MAGIC SELECT * FROM gold_nse_top_movers
# MAGIC WHERE trade_date = (SELECT max(trade_date) FROM gold_nse_top_movers) AND direction = 'GAINER'
# MAGIC ORDER BY rank;

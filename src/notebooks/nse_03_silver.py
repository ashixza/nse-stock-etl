# Databricks notebook source
# MAGIC %md ## NSE 03 · Silver: typed, validated, deduplicated `silver_nse_prices`
# MAGIC * bad rows → `silver_nse_quarantine` (with `dq_reason`)
# MAGIC * good rows → `MERGE` on (trade_date, symbol, series), only bronze rows not yet processed

# COMMAND ----------
import os, sys
sys.path.append(os.path.join(os.getcwd(), ".."))
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from etl.nse_transforms import clean_prices, split_valid_invalid, dedupe_latest, add_returns, KEY

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "nse_etl")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
fq = lambda t: f"`{catalog}`.`{schema}`.{t}"
SILVER = fq("silver_nse_prices")

# COMMAND ----------
bronze = spark.table(fq("bronze_nse_prices"))
if spark.catalog.tableExists(SILVER):
    last = spark.table(SILVER).agg(F.max("_ingested_at")).first()[0]
    if last:
        bronze = bronze.filter(F.col("_ingested_at") > F.lit(last))
print("new bronze rows to process:", bronze.count())

# COMMAND ----------
valid, bad = split_valid_invalid(clean_prices(bronze))

(bad.select("trade_date", "symbol", "series", "dq_reason", "_source_file", "_ingested_at")
    .write.mode("append").option("mergeSchema", "true").saveAsTable(fq("silver_nse_quarantine")))

latest = add_returns(dedupe_latest(valid))

# COMMAND ----------
if not spark.catalog.tableExists(SILVER):
    latest.write.saveAsTable(SILVER)
else:
    cond = " AND ".join(f"t.{k} = s.{k}" for k in KEY)
    (DeltaTable.forName(spark, SILVER).alias("t")
        .merge(latest.alias("s"), cond)
        .whenMatchedUpdateAll(condition="s._ingested_at >= t._ingested_at")
        .whenNotMatchedInsertAll().execute())

print("silver rows:", spark.table(SILVER).count(),
      "| quarantined (total):", spark.table(fq("silver_nse_quarantine")).count())

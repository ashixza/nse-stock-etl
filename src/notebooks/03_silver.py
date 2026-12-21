# Databricks notebook source
# MAGIC %md ## 03 · Silver: clean, validate, dedupe, MERGE
# MAGIC * bad rows -> `silver_orders_quarantine` (with reason)
# MAGIC * good rows -> latest version per `order_id` upserted into `silver_orders`

# COMMAND ----------
import os, sys
sys.path.append(os.path.join(os.getcwd(), ".."))
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from etl.transforms import clean_orders, split_valid_invalid, dedupe_latest, add_order_amount

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "nse_etl")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
fq = lambda t: f"`{catalog}`.`{schema}`.{t}"

# COMMAND ----------
# Incremental: only bronze rows not yet processed (watermark on _ingested_at)
if spark.catalog.tableExists(fq("silver_orders")):
    last = spark.table(fq("silver_orders")).agg(F.max("_ingested_at")).first()[0]
else:
    last = None
bronze = spark.table(fq("bronze_orders"))
if last:
    bronze = bronze.filter(F.col("_ingested_at") > F.lit(last))
print("new bronze rows:", bronze.count())

# COMMAND ----------
cleaned = clean_orders(bronze)
valid, bad = split_valid_invalid(cleaned)

# quarantine (append)
(bad.select("order_id", "customer_id", "dq_reason", "_source_file", "_ingested_at", F.to_json(F.struct("*")).alias("raw_row"))
    .write.mode("append").saveAsTable(fq("silver_orders_quarantine")))

latest = add_order_amount(dedupe_latest(valid, "order_id", "updated_at")).drop("_rescued_data")

# COMMAND ----------
if not spark.catalog.tableExists(fq("silver_orders")):
    latest.write.saveAsTable(fq("silver_orders"))
else:
    (DeltaTable.forName(spark, fq("silver_orders")).alias("t")
        .merge(latest.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll(condition="s.updated_at >= t.updated_at")
        .whenNotMatchedInsertAll()
        .execute())

print("silver rows:", spark.table(fq("silver_orders")).count(),
      "| quarantined (total):", spark.table(fq("silver_orders_quarantine")).count())

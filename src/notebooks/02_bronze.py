# Databricks notebook source
# MAGIC %md ## 02 · Bronze: raw ingest (append-only) with Auto Loader
# MAGIC Keeps data exactly as received + audit columns. Only *new* files are read each run.

# COMMAND ----------
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "nse_etl")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
base = f"/Volumes/{catalog}/{schema}/landing"
ckpt = f"/Volumes/{catalog}/{schema}/checkpoints"

# COMMAND ----------
# Orders: JSON via Auto Loader (everything as string -> no ingest failures)
(spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.inferColumnTypes", "false")
    .option("cloudFiles.schemaLocation", f"{ckpt}/orders_schema")
    .load(f"{base}/orders")
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    .writeStream
    .option("checkpointLocation", f"{ckpt}/bronze_orders")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(f"`{catalog}`.`{schema}`.bronze_orders")
    .awaitTermination())

# COMMAND ----------
# Products: small full-refresh reference table
(spark.read.option("header", True).csv(f"{base}/products")
    .withColumn("_ingested_at", F.current_timestamp())
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"`{catalog}`.`{schema}`.bronze_products"))

print(spark.table(f"`{catalog}`.`{schema}`.bronze_orders").count(), "bronze order rows")

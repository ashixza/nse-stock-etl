# Databricks notebook source
# MAGIC %md ## 02 · Bronze NSE: Auto Loader → managed Delta table `bronze_nse_prices`

# COMMAND ----------
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "nse_etl")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.checkpoints")
src = f"/Volumes/{catalog}/{schema}/landing/nse_prices"
ckpt = f"/Volumes/{catalog}/{schema}/checkpoints"

(spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv").option("header", "true")
    .option("cloudFiles.inferColumnTypes", "false")          # all strings: never fails on dirty values
    .option("cloudFiles.schemaLocation", f"{ckpt}/nse_schema")
    .load(src)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    .writeStream.option("checkpointLocation", f"{ckpt}/bronze_nse")
    .trigger(availableNow=True)
    .toTable(f"`{catalog}`.`{schema}`.bronze_nse_prices")
    .awaitTermination())

print(spark.table(f"`{catalog}`.`{schema}`.bronze_nse_prices").count(), "rows in bronze_nse_prices")

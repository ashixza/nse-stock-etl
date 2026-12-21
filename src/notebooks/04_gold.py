# Databricks notebook source
# MAGIC %md ## 04 · Gold: business-ready tables for BI

# COMMAND ----------
import os, sys
sys.path.append(os.path.join(os.getcwd(), ".."))
from etl.transforms import daily_sales, customer_summary, top_products

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "nse_etl")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
fq = lambda t: f"`{catalog}`.`{schema}`.{t}"

orders = spark.table(fq("silver_orders"))
products = spark.table(fq("bronze_products"))

def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(fq(name))
    print(name, df.count(), "rows")

save(daily_sales(orders), "gold_daily_sales")
save(customer_summary(orders), "gold_customer_summary")
save(top_products(orders, products), "gold_top_products")

# COMMAND ----------
# MAGIC %sql
# MAGIC -- Quick look (edit catalog/schema if different)
# MAGIC SELECT * FROM gold_top_products;

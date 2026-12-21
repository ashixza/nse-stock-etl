# Databricks notebook source
# MAGIC %md ## 01 · Scrape NSE daily prices → Unity Catalog **managed volume**
# MAGIC Runs the Python scraper on Databricks and saves one CSV per trading day into
# MAGIC `/Volumes/<catalog>/<schema>/landing/nse_prices/` (Databricks-managed storage, no S3 needed).
# MAGIC * **Resumable**: days already saved are skipped.
# MAGIC * **mode = incremental** → from the day after the latest file until today. **backfill** → from `start_date`.
# MAGIC
# MAGIC Needs a compute with internet access (serverless or a normal cluster in your workspace).

# COMMAND ----------
import os, sys
sys.path.append(os.path.join(os.getcwd(), ".."))
import datetime as dt, requests
from concurrent.futures import ThreadPoolExecutor
from etl.nse_scraper import fetch_day, weekdays

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "nse_etl")
dbutils.widgets.dropdown("mode", "backfill", ["incremental", "backfill"])
dbutils.widgets.text("start_date", "2003-12-26")     # used for backfill / first run
dbutils.widgets.text("end_date", "")                 # blank = today
dbutils.widgets.text("workers", "4")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
mode, workers = dbutils.widgets.get("mode"), int(dbutils.widgets.get("workers"))

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.landing")
out_dir = f"/Volumes/{catalog}/{schema}/landing/nse_prices"
os.makedirs(out_dir, exist_ok=True)

done = {f[4:12] for f in os.listdir(out_dir) if f.startswith("nse_") and f.endswith(".csv")}
end = dt.date.fromisoformat(dbutils.widgets.get("end_date")) if dbutils.widgets.get("end_date") else dt.date.today()
if mode == "incremental" and done:
    last = max(done); start = dt.datetime.strptime(last, "%Y%m%d").date() + dt.timedelta(days=1)
else:
    start = dt.date.fromisoformat(dbutils.widgets.get("start_date"))
days = [d for d in weekdays(start, end) if d.strftime("%Y%m%d") not in done]
print(f"{len(days)} days to try: {start} -> {end}")

# COMMAND ----------
session = requests.Session()

def work(d):
    txt = fetch_day(d, session)
    if txt is None:
        return d, 0              # holiday / no file
    with open(f"{out_dir}/nse_{d:%Y%m%d}.csv", "w") as f:
        f.write(txt)
    return d, txt.count("\n") - 1

saved = rows = 0
with ThreadPoolExecutor(workers) as ex:
    for d, n in ex.map(work, days):
        if n: saved += 1; rows += n
print(f"saved {saved} files, {rows:,} rows (other days were holidays/no data)")
if days and saved == 0:
    print("WARNING: nothing downloaded. Check compute has internet access / NSE not blocking this IP.")

# Databricks ETL: NSE stock prices (+ orders demo)

Medallion pipeline on Delta Lake / Unity Catalog. All storage is **Databricks-managed** (managed volume + managed tables). No S3, no bundles.

```
NSE website ──► nse_01_scrape ──► managed volume          ──► nse_02_bronze ──► bronze_nse_prices
 (python)        (1 CSV / day)    /Volumes/<cat>/<sch>/landing   (Auto Loader)
                                                            ──► nse_03_silver ──► silver_nse_prices
                                                                 (typed, validated,   silver_nse_quarantine
                                                                  deduped, MERGE)
                                                            ──► nse_04_gold   ──► gold_nse_daily_market_summary
                                                                                  gold_nse_stock_daily_metrics
                                                                                  gold_nse_top_movers
                                                                                  gold_nse_monthly_ohlc
```

## 1. Put the repo in Databricks
1. Push this folder to GitHub (repo root = this folder).
2. Databricks → **Workspace → Create → Git folder** → paste the repo URL (add your GitHub credentials/PAT if asked).
3. Notebooks are in `src/notebooks/`. They import helper code from `src/etl/` automatically.

## 2. Create the Job (Jobs & Pipelines → Create job)
Add 5 tasks of type **Notebook**, source = **Workspace/Git folder**, compute = **Serverless** (needs internet access):

| # | Task key | Notebook | Depends on |
|---|---|---|---|
| 1 | `setup` | `src/notebooks/00_setup` | - |
| 2 | `scrape` | `src/notebooks/nse_01_scrape` | setup |
| 3 | `bronze` | `src/notebooks/nse_02_bronze` | scrape |
| 4 | `silver` | `src/notebooks/nse_03_silver` | bronze |
| 5 | `gold` | `src/notebooks/nse_04_gold` | silver |

**Job parameters** (all notebooks share them): `catalog` = `main`, `schema` = `orders_etl` (use your own),
`mode` = `backfill` for the first run, then `incremental`; `start_date` = `2003-12-26` for the full ~10M rows
(or `2024-01-01` for a quick test).
Schedule (optional): weekdays 7:30 PM IST (after market close), `mode=incremental`.

## 3. Check results
```sql
SELECT count(*) FROM main.orders_etl.silver_nse_prices;
SELECT * FROM main.orders_etl.gold_nse_top_movers ORDER BY trade_date DESC, direction, rank LIMIT 20;
```

## Notes
* **Scraper**: `src/etl/nse_scraper.py`: public NSE end-of-day files. Resumable (skips saved days), handles holidays and the 2024 format change.
  If it prints "nothing downloaded", the compute has no internet or NSE blocked that IP.
* **Data quality**: silver quarantines rows with bad dates, non-positive close, high < low, negative volume.
* **Gold** tables are rebuilt from silver each run (equity series `EQ` only).
* **Orders demo** (`00`-`04` notebooks, `src/etl/transforms.py`) is a separate small example and can be ignored/deleted.
* **Tests** (run locally): `pip install pyspark pytest requests && pytest tests`

# Setup Guide

## Prerequisites
- A Databricks workspace with Unity Catalog and serverless compute (Databricks **Free Edition** works for most steps).
- A GitHub account and this repository.
- Compute that can reach `https://nsearchives.nseindia.com` (see [If scraping is blocked](#if-scraping-is-blocked)).

## 1. Put the code in Databricks
1. In the Databricks sidebar: **Workspace → Create → Git folder**.
2. Paste your repository URL, choose **GitHub**, click **Create Git folder**.
3. Open `src/notebooks/` and confirm the notebooks are there.

> Keep notebooks inside the Git folder. They import helper code with
> `sys.path.append(os.path.join(os.getcwd(), ".."))` and `from etl...`; the import fails if a notebook is copied elsewhere.

## 2. Find your catalog name
**Catalog** (sidebar) lists the catalogs you can use. On Free Edition it is usually `workspace`. The notebooks default to:

| Widget | Default |
|---|---|
| `catalog` | `workspace` |
| `schema` | `nse_etl` |

If your catalog is different (for example `main`), change the `catalog` widget in each notebook (or the job parameter, see below).

## 3. First run (manual, to verify everything)
Run each notebook with **Run all**, in this order:

| # | Notebook | Expected output |
|---|---|---|
| 1 | `00_setup` | `ready: workspace nse_etl` |
| 2 | `nse_01_scrape` | `saved N files, X rows` |
| 3 | `nse_02_bronze` | `X rows in bronze_nse_prices` |
| 4 | `nse_03_silver` | silver row count and quarantined count |
| 5 | `nse_04_gold` | row counts for 4 gold tables + top gainers table |
| 6 | `nse_05_dashboard` | KPI cards and charts |

**Tip:** for a fast smoke test set `start_date` in `nse_01_scrape` to a recent date (for example 2 weeks ago). For the full history use the default `2003-12-26` (about 6,000 files, roughly 10 million rows; allow around 25 minutes).

`nse_01_scrape` widgets:

| Widget | Meaning |
|---|---|
| `mode` | `backfill` = start from `start_date`; `incremental` = day after the newest saved file |
| `start_date` | first day for backfill (default `2003-12-26`) |
| `end_date` | last day (blank = today) |
| `workers` | parallel downloads (default 4) |

## 4. Create the scheduled Job
**Jobs & Pipelines → Create → Job** (name it `nse_etl_pipeline`). Add five **Notebook** tasks, source *Workspace*, compute *Serverless*:

| Task key | Notebook path (in your Git folder) | Depends on |
|---|---|---|
| `setup` | `src/notebooks/00_setup` | none |
| `scrape` | `src/notebooks/nse_01_scrape` | setup |
| `bronze` | `src/notebooks/nse_02_bronze` | scrape |
| `silver` | `src/notebooks/nse_03_silver` | bronze |
| `gold` | `src/notebooks/nse_04_gold` | silver |

**Job parameters** (all notebooks read them):

| Key | Value |
|---|---|
| `catalog` | `workspace` |
| `schema` | `nse_etl` |
| `mode` | `incremental` (use `backfill` once for the very first load) |
| `start_date` | `2003-12-26` |

Add a schedule trigger, for example weekdays 19:30 IST (after market close). Optionally add `nse_05_dashboard` as a last task.

## If scraping is blocked
If `nse_01_scrape` prints `WARNING: nothing downloaded`, the compute cannot reach NSE (common on restricted Free Edition networks, or NSE may block some cloud IP ranges). Workaround that needs no code change:
1. **Catalog → your catalog → your schema → Volumes → `landing`**, create a folder `nse_prices`.
2. Upload CSV file(s) with the standard columns (see [data dictionary](data-dictionary.md#landing-files)) into that folder.
3. Skip `nse_01_scrape` and run `nse_02_bronze` onwards.

## Rebuilding silver (after a schema change)
If silver needs new columns (for example after upgrading to a newer version of this project), drop both silver tables and rerun silver and gold:
```sql
DROP TABLE IF EXISTS workspace.nse_etl.silver_nse_prices;
DROP TABLE IF EXISTS workspace.nse_etl.silver_nse_quarantine;
```
Drop both: otherwise rows rejected into quarantine would be appended a second time.

# NSE Stock Market ETL on Databricks

An end-to-end data engineering project that scrapes **NSE (National Stock Exchange of India) daily equity prices**, stores them in Databricks-managed storage, and transforms them through a **Bronze → Silver → Gold (medallion)** architecture on Delta Lake and Unity Catalog, with an interactive analytics dashboard.

![status](https://img.shields.io/badge/platform-Databricks-red) ![lang](https://img.shields.io/badge/python-3.10%2B-blue) ![engine](https://img.shields.io/badge/engine-PySpark%20%7C%20Delta%20Lake-orange)

## Highlights
- **Python scraper** for NSE's public end-of-day files (handles NSE's 2024 file-format change, holidays, retries, resumable runs).
- **Medallion pipeline**: Auto Loader ingest → typed/validated/deduplicated silver (with a quarantine table) → analytics-ready gold tables.
- **Data quality rules** with a `dq_reason` for every rejected row.
- **Corporate-action handling**: heuristics prevent stock splits/bonus issues from showing up as fake -50% crashes.
- **Incremental by design**: daily runs fetch only new trading days and `MERGE` into silver.
- **Interactive dashboard** (Plotly, widget-driven): market overview, candlesticks, monthly-return heatmap, top movers.
- **Unit-tested transforms** (pure PySpark functions, run locally with `pytest`).
- 100% **Databricks-managed storage** (Unity Catalog volumes and managed Delta tables); no external cloud account needed.

## Architecture
```mermaid
flowchart LR
    A[NSE website<br/>public daily files] -->|nse_01_scrape<br/>Python requests| B[(Managed volume<br/>landing/nse_prices<br/>1 CSV per day)]
    B -->|nse_02_bronze<br/>Auto Loader| C[bronze_nse_prices]
    C -->|nse_03_silver<br/>clean, validate, dedupe, MERGE| D[silver_nse_prices]
    C -.rejected rows.-> Q[silver_nse_quarantine]
    D -->|nse_04_gold<br/>aggregations| E1[gold_nse_daily_market_summary]
    D --> E2[gold_nse_stock_daily_metrics]
    D --> E3[gold_nse_top_movers]
    D --> E4[gold_nse_monthly_ohlc]
    E1 & E2 & E3 & E4 -->|nse_05_dashboard<br/>Plotly| F[Interactive dashboard]
```
Details: [docs/architecture.md](docs/architecture.md)

## Repository layout
```
.
├── README.md
├── requirements-dev.txt          # local test dependencies
├── docs/
│   ├── architecture.md           # design, data flow, decisions
│   ├── setup.md                  # step-by-step setup in Databricks
│   ├── data-dictionary.md        # every table and column
│   └── operations.md             # running, scheduling, troubleshooting, testing
├── src/
│   ├── etl/                      # reusable Python modules (imported by the notebooks)
│   │   ├── nse_scraper.py        # downloads/normalises NSE daily files
│   │   ├── nse_transforms.py     # silver + gold PySpark transformations
│   │   ├── dashboard.py          # Plotly chart builders
│   │   └── transforms.py         # (demo) orders-pipeline transformations
│   └── notebooks/                # Databricks notebooks (.py source format)
│       ├── 00_setup.py           # creates schema + volumes
│       ├── nse_01_scrape.py      # scrape  -> managed volume
│       ├── nse_02_bronze.py      # ingest  -> bronze_nse_prices
│       ├── nse_03_silver.py      # clean   -> silver_nse_prices (+ quarantine)
│       ├── nse_04_gold.py        # analyse -> 4 gold tables
│       ├── nse_05_dashboard.py   # interactive dashboard
│       └── 01..04_*.py           # (demo) orders pipeline; unrelated to NSE
└── tests/                        # pytest unit tests (run locally)
```

## Quick start
1. Push this repo to GitHub, then in Databricks: **Workspace → Create → Git folder** → paste the repo URL.
2. Run the notebooks in `src/notebooks/` in this order (each with **Run all**):
   `00_setup` → `nse_01_scrape` → `nse_02_bronze` → `nse_03_silver` → `nse_04_gold` → `nse_05_dashboard`
3. Defaults: catalog `workspace`, schema `nse_etl` (change via the widgets at the top of each notebook).

Full instructions, including creating the scheduled Job: [docs/setup.md](docs/setup.md)

## Gold tables
| Table | Grain | Use |
|---|---|---|
| `gold_nse_daily_market_summary` | 1 row / trading day | market turnover, volume, advances vs declines |
| `gold_nse_stock_daily_metrics` | 1 row / stock / day | close, 20-day moving average, 20-day average volume |
| `gold_nse_top_movers` | top 10 gainers + losers / day | daily leaderboard |
| `gold_nse_monthly_ohlc` | 1 row / stock / month | monthly OHLC and split-adjusted monthly return |

Column-level details: [docs/data-dictionary.md](docs/data-dictionary.md)

## Data source and limitations
- Source: NSE's public end-of-day "bhavcopy" files (`nsearchives.nseindia.com`). Please read and respect NSE's terms of use before redistributing the data.
- **Prices are not adjusted** for splits/bonus issues. Daily and monthly *returns* are corrected by a heuristic (see [architecture](docs/architecture.md#corporate-action-handling)); raw price charts still show the jump.
- The compute must be able to reach `nsearchives.nseindia.com`. Databricks Free Edition may restrict outbound internet; if so, upload the CSVs to the landing volume manually (see [setup](docs/setup.md#if-scraping-is-blocked)).

## Testing
```bash
pip install -r requirements-dev.txt
pytest tests
```

## Tech stack
Databricks (serverless compute, Unity Catalog, Auto Loader, Jobs) · PySpark · Delta Lake · Python `requests` · Plotly · pytest

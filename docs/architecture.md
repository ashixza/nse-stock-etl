# Architecture

## 1. Overview
The project follows the **medallion architecture**. Data lands raw, is progressively cleaned, and is finally modelled for analytics.

```mermaid
flowchart TB
    subgraph Ingestion
      S[NSE public files] --> SC[nse_01_scrape<br/>Python scraper]
      SC --> V[(UC managed volume<br/>/Volumes/catalog/schema/landing/nse_prices)]
    end
    subgraph Bronze
      V --> AL[nse_02_bronze<br/>Auto Loader, availableNow]
      AL --> B[bronze_nse_prices<br/>all columns as STRING + audit cols]
    end
    subgraph Silver
      B --> CL[clean_prices<br/>try_cast types]
      CL --> DQ{split_valid_invalid}
      DQ -- valid --> DD[dedupe_latest]
      DQ -- invalid --> QT[silver_nse_quarantine]
      DD --> RT[add_returns<br/>corporate-action aware]
      RT --> M[MERGE on trade_date, symbol, series]
      M --> SV[silver_nse_prices]
    end
    subgraph Gold
      SV --> G1[gold_nse_daily_market_summary]
      SV --> G2[gold_nse_stock_daily_metrics]
      SV --> G3[gold_nse_top_movers]
      SV --> G4[gold_nse_monthly_ohlc]
    end
    G1 & G2 & G3 & G4 --> DASH[nse_05_dashboard]
```

## 2. Layers

### Landing (managed volume)
- Path: `/Volumes/<catalog>/<schema>/landing/nse_prices/nse_YYYYMMDD.csv`
- One normalised CSV per trading day, 13 columns (see data dictionary).
- **Resumable & idempotent**: the scraper lists existing files and only downloads missing days. A day with no file (weekend/holiday) is simply skipped.
- Two NSE file formats are supported and normalised to the same schema:
  - *Legacy* (until mid-2024): `cmDDMONYYYYbhav.csv.zip` under `/content/historical/EQUITIES/<year>/<MON>/`
  - *New* (from July 2024): `BhavCopy_NSE_CM_0_0_0_YYYYMMDD_F_0000.csv.zip` under `/content/cm/`

### Bronze: `bronze_nse_prices`
- Read with **Auto Loader** (`cloudFiles`, CSV, `availableNow` trigger) so each run processes only new files; progress is kept in the checkpoint volume.
- `cloudFiles.inferColumnTypes = false`: every column is a STRING. Ingestion therefore **never fails on dirty values**; typing happens in silver.
- Audit columns: `_source_file`, `_ingested_at` (plus Auto Loader's `_rescued_data`).
- Append-only; raw history is preserved.

### Silver: `silver_nse_prices` and `silver_nse_quarantine`
Implemented in `src/etl/nse_transforms.py` as pure functions (unit-tested):
1. `clean_prices`: trims/normalises text, casts with `try_cast` (bad values become `NULL`, never an exception; important because Databricks runs ANSI SQL mode).
2. `split_valid_invalid`: applies data-quality rules; rejected rows go to the quarantine table with a `dq_reason`.
3. `dedupe_latest`: one row per `(trade_date, symbol, series)`, keeping the most recently ingested.
4. `add_returns`: computes `price_change`, `pct_change`, `adj_prev_close` and `corp_action_suspected`.
5. **Incremental load**: only bronze rows with `_ingested_at` greater than the max already in silver are processed, then upserted with `MERGE` (`whenMatchedUpdateAll` guarded by `_ingested_at`, `whenNotMatchedInsertAll`).

**Data-quality rules**

| `dq_reason` | Condition |
|---|---|
| `bad_date` | `trade_date` cannot be parsed |
| `missing_symbol` | symbol null or empty |
| `bad_close` | close null or ≤ 0 |
| `bad_open` | open null or < 0 |
| `high_below_low` | high or low null, or high < low |
| `bad_volume` | volume null or < 0 |

### Gold
Rebuilt from silver on every run (`overwrite`). Only the main equity series (`series = 'EQ'`) is included.

| Table | Logic |
|---|---|
| `gold_nse_daily_market_summary` | per day: stocks traded, total volume/turnover, advances (`pct_change > 0`), declines, average % change |
| `gold_nse_stock_daily_metrics` | per stock/day: close, volume, turnover, `pct_change`, 20-day moving average of close, 20-day average volume (window `rowsBetween(-19, 0)`) |
| `gold_nse_top_movers` | per day: top 10 gainers and top 10 losers by `pct_change`, only stocks with turnover ≥ ₹10 lakh to ignore illiquid names |
| `gold_nse_monthly_ohlc` | per stock/month: open (first day), high, low, close (last day), volume, turnover, trading days, and `month_return_pct` |

## 3. Corporate-action handling
NSE's `prev_close` is the *raw* previous close and is **not** adjusted for stock splits or bonus issues. Example: on the day of a 1:1 bonus the price halves, so a naive `close / prev_close - 1` reports about −50%.

Heuristic (in `add_returns`): if `open / prev_close < 0.6` or `> 1/0.6`, the row is treated as a corporate action:
- `corp_action_suspected = true`
- the change is measured from the **open** instead of `prev_close` (`adj_prev_close = open`)

`month_return_pct` compounds the daily `close / adj_prev_close` ratios, so splits/bonuses no longer distort monthly returns.

Limitations: it is a heuristic, not an official corporate-actions feed. A genuine one-day crash of more than ~40% would also be treated as a corporate action. Raw price charts (candlesticks) still show the unadjusted jump.

## 4. Dashboard
`nse_05_dashboard` + `src/etl/dashboard.py`:
- Widgets: `symbol` (combobox of the top 300 stocks by turnover), `start_date`, `end_date`, `top_n`.
- Chart builders take pandas DataFrames and return Plotly figures, so they are testable without Spark.
- Spark data is converted with `to_pdf`, which casts `DECIMAL` to `double` first so Plotly can plot it.

## 5. Design decisions
| Decision | Why |
|---|---|
| Managed volume + managed tables, no S3 | zero external infrastructure; Unity Catalog governs everything |
| Auto Loader with all-string bronze | resilient to schema drift and dirty values; replayable |
| `try_cast` everywhere | Databricks serverless enables ANSI mode; plain casts would fail the whole job on one bad value |
| Logic in `src/etl/*.py`, thin notebooks | unit-testable locally; notebooks stay readable |
| Quarantine table instead of dropping rows | nothing is silently lost; rejected rows are auditable |
| Gold = full overwrite | tables are small relative to silver and window functions need history |
| Notebooks as `.py` source files | clean Git diffs and code review |

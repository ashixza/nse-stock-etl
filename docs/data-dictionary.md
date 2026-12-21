# Data Dictionary

Catalog/schema below are the defaults: `workspace.nse_etl`.

## Landing files
`/Volumes/workspace/nse_etl/landing/nse_prices/nse_YYYYMMDD.csv`, with header:

| Column | Description |
|---|---|
| `date` | trading date, `YYYY-MM-DD` |
| `symbol` | NSE ticker (e.g. `RELIANCE`) |
| `series` | trading series (`EQ`, `BE`, ...) |
| `isin` | ISIN code (blank for older years) |
| `open`, `high`, `low`, `close` | day prices in INR |
| `last` | last traded price |
| `prev_close` | previous day close (**unadjusted** for splits/bonus) |
| `volume` | total traded quantity |
| `turnover` | total traded value in INR |
| `trades` | number of trades (blank for older years) |

## `bronze_nse_prices`
Same 13 columns as the landing files, **all `STRING`**, plus:

| Column | Description |
|---|---|
| `_source_file` | file path the row came from |
| `_ingested_at` | timestamp the row was ingested |
| `_rescued_data` | Auto Loader column for data that did not fit the schema |

## `silver_nse_prices`
Grain: one row per `(trade_date, symbol, series)`.

| Column | Type | Description |
|---|---|---|
| `trade_date` | date | trading date |
| `symbol` | string | upper-cased ticker |
| `series` | string | upper-cased series |
| `isin` | string | null if blank |
| `open`, `high`, `low`, `close`, `last`, `prev_close` | decimal(14,2) | prices |
| `volume` | bigint | traded quantity |
| `turnover` | decimal(20,2) | traded value (INR) |
| `trades` | bigint | number of trades (nullable) |
| `_source_file`, `_ingested_at` | string, timestamp | lineage |
| `corp_action_suspected` | boolean | true when open is < 60% or > 167% of `prev_close` (likely split/bonus) |
| `adj_prev_close` | decimal(14,2) | `prev_close`, or `open` when `corp_action_suspected` |
| `price_change` | decimal(14,2) | `close - adj_prev_close` |
| `pct_change` | decimal(22,2) | `price_change / adj_prev_close * 100`, rounded to 2 places |

## `silver_nse_quarantine`
Rows rejected by the data-quality rules.

| Column | Description |
|---|---|
| `trade_date`, `symbol`, `series` | identifiers (may be null for bad rows) |
| `dq_reason` | `bad_date`, `missing_symbol`, `bad_close`, `bad_open`, `high_below_low`, `bad_volume` |
| `_source_file`, `_ingested_at` | lineage |

## `gold_nse_daily_market_summary`
Grain: one row per trading day (series `EQ`).

| Column | Description |
|---|---|
| `trade_date` | date |
| `stocks_traded` | number of EQ stocks traded |
| `total_volume` | sum of volume |
| `total_turnover` | sum of turnover (INR) |
| `advances` / `declines` | stocks with `pct_change` > 0 / < 0 |
| `avg_pct_change` | average `pct_change` |

## `gold_nse_stock_daily_metrics`
Grain: one row per stock per day (series `EQ`).

| Column | Description |
|---|---|
| `trade_date`, `symbol` | keys |
| `close`, `volume`, `turnover`, `pct_change` | from silver |
| `ma_20` | 20-day moving average of `close` |
| `avg_volume_20` | 20-day average volume |

## `gold_nse_top_movers`
Grain: per day, top 10 gainers and top 10 losers (series `EQ`, turnover ≥ 1,000,000 INR).

| Column | Description |
|---|---|
| `trade_date` | date |
| `direction` | `GAINER` or `LOSER` |
| `rank` | 1 = biggest gainer / biggest loser |
| `symbol`, `close`, `pct_change`, `volume`, `turnover` | stock details |

## `gold_nse_monthly_ohlc`
Grain: one row per stock per calendar month (series `EQ`).

| Column | Description |
|---|---|
| `symbol`, `month` | keys (`month` = first day of month) |
| `open` | open of the first trading day |
| `high` / `low` | highest high / lowest low in the month |
| `close` | close of the last trading day |
| `volume`, `turnover` | monthly sums |
| `trading_days` | days traded in the month |
| `month_return_pct` | double: compounded daily return, adjusted for splits/bonus (use this instead of `close/open`) |

## Reference notes
- Currency is INR. 1 crore = 10,000,000; 1 lakh = 100,000.
- Older files (before about 2011) have no `isin`/`trades`; those columns are blank.

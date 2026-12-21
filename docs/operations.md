# Operations Guide

## Daily operation
Once the Job is scheduled (`mode = incremental`) nothing needs to be done manually:
`scrape` fetches trading days after the newest saved file → `bronze` ingests the new files → `silver` merges them → `gold` is rebuilt.
A weekend/holiday run saves 0 files and the downstream tasks still succeed.

## Re-running and recovery
| Situation | What to do |
|---|---|
| A run failed halfway | Just run the job again. Scrape skips saved days; Auto Loader checkpoints track ingested files; silver `MERGE` is idempotent. |
| Reload everything from scratch | Delete files in the landing volume folder, drop bronze/silver/gold tables, delete the checkpoint folders, then run with `mode=backfill`. |
| Need older history | Run `nse_01_scrape` with `mode=backfill` and an earlier `start_date` (days with no file are skipped), then bronze onwards. |
| Silver schema changed | See *Rebuilding silver* in [setup.md](setup.md). |

## Health checks (SQL)
```sql
-- coverage and volume
SELECT min(trade_date) AS first_day, max(trade_date) AS last_day, count(*) AS rows
FROM workspace.nse_etl.silver_nse_prices;

-- rejected rows by reason
SELECT dq_reason, count(*) FROM workspace.nse_etl.silver_nse_quarantine GROUP BY dq_reason;

-- days with unusually few stocks (possible incomplete downloads)
SELECT trade_date, stocks_traded FROM workspace.nse_etl.gold_nse_daily_market_summary
WHERE stocks_traded < 500 ORDER BY trade_date DESC;

-- suspected corporate actions
SELECT trade_date, symbol, prev_close, open, close, pct_change
FROM workspace.nse_etl.silver_nse_prices
WHERE corp_action_suspected ORDER BY trade_date DESC LIMIT 50;
```

## Troubleshooting
| Symptom | Cause | Fix |
|---|---|---|
| `Catalog 'main' was not found` | the catalog widget/parameter does not match your workspace | set `catalog` to a catalog listed in the **Catalog** sidebar (often `workspace`) |
| `TABLE_OR_VIEW_NOT_FOUND` in a SQL cell | unqualified table name resolves to the default schema | use the full name `workspace.nse_etl.<table>` |
| `nse_01_scrape`: `nothing downloaded` | no outbound internet / NSE blocked the IP | use the manual upload workaround in [setup.md](setup.md#if-scraping-is-blocked) |
| scraper hangs with no output | the HTTP `User-Agent` is not browser-like (NSE stalls default `python-requests`) | already handled in `nse_scraper.py`; keep `s.headers["User-Agent"] = "Mozilla/5.0"` |
| `No module named 'etl'` | notebook is not running from inside the Git folder | open the notebook from the cloned repo, do not copy it elsewhere |
| `No module named 'plotly'` | library missing on the compute | the dashboard notebook starts with `%pip install -q plotly`; run that cell |
| `UNRESOLVED_COLUMN ... corp_action_suspected` / `adj_prev_close` | silver table was built by an older version | drop silver + quarantine tables and rerun silver and gold |
| Widget still shows an old value after editing code | widgets keep their value in a session | run `dbutils.widgets.removeAll()` in a scratch cell, then re-run |
| `ANSI`/cast errors on dirty values | plain `cast` fails under ANSI mode | transforms use `try_cast`; use it in any new code |

## Testing
Unit tests cover the scraper (mocked HTTP), the silver rules, deduplication, corporate-action handling and every gold aggregation.
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest tests
```
Requires Java 17+ for local PySpark. Tests use `local[1]` Spark and run in well under a minute.

## Extending the project
- **New gold table:** add a pure function to `src/etl/nse_transforms.py`, add a test in `tests/test_nse_transforms.py`, call it from `nse_04_gold.py` via `save(...)`.
- **New chart:** add a figure builder to `src/etl/dashboard.py` (pandas in, Plotly figure out) and call it from `nse_05_dashboard.py`.
- **New data quality rule:** extend the `reason` expression in `split_valid_invalid` and add its case to the test.

## Security and compliance
- No credentials are stored in this repository. Do not commit tokens or keys.
- The scraped data is publicly available NSE end-of-day data; review NSE's terms of use before redistributing it or publishing derived datasets.
- Be polite to the source: the scraper uses a small worker pool (default 4) with retries and back-off.

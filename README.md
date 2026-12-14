# cleanitup: a market-data pipeline that doesn't trust its source

An end-to-end ELT pipeline that pulls **every US stock's daily price bar,
including OTC penny stocks**, from a public market-data API every trading day.
It cleans and validates the data in **SQL (dbt)**, quarantines bad records
instead of silently dropping them, and publishes analysis-ready tables to a
**cloud warehouse (MotherDuck)**. The output answers questions like *"which
penny stocks moved most yesterday, on unusual volume?"* and *"what is each
ticker's 20-day realized volatility?"*

**Live results:** https://jonathanmlanger.github.io/cleanitup/ is rebuilt after every run, including
the failed ones, with the day's quality scorecard, quarantined records, penny-stock movers, and the dbt
data-model docs.

The interesting part is the messy data. Penny-stock and OTC feeds are full of
things that look like errors but aren't (a +300% day), and things that look
fine but aren't (a valid JSON response with half the rows missing). This
pipeline is built to tell those apart and to fail loudly and safely when it
can't.

```mermaid
flowchart LR
    API[(Polygon.io REST API<br/>grouped daily bars<br/>+ ticker reference)]
    subgraph GHA[GitHub Actions: daily cron + manual backfill]
        EX[Extract<br/>Python: retries, rate limit,<br/>gap detection]
    end
    subgraph WH[MotherDuck cloud warehouse]
        RAW[raw.*<br/>untouched JSON, append-only<br/>+ pipeline_runs log]
        STG[staging.*<br/>unnest, type, normalise<br/>no rows dropped]
        INT[intermediate.*<br/>one flag per DQ rule]
        GATE{{Quality gates<br/>reject rate, completeness}}
        Q[quality.*<br/>quarantine + scorecard]
        MART[marts.*<br/>fct_daily_bars, dim_tickers,<br/>penny movers, volatility]
    end
    API --> EX --> RAW --> STG --> INT --> GATE
    INT --> Q
    GATE -- pass --> MART
    GATE -- fail --> ALERT[Run fails, GitHub issue opened,<br/>marts keep last good day]
```

## What each stage does

### 1. Extract (`pipeline/extract.py`)
* **Source:** Polygon.io's [grouped daily aggregates](https://polygon.io/docs/stocks/get_v2_aggs_grouped_locale_us_market_stocks__date)
  endpoint. One call returns open/high/low/close/volume/VWAP for *every*
  US-listed and OTC ticker (about 17,000 rows) for one session. Ticker reference data
  (company name, security type, exchange) comes from `/v3/reference/tickers`
  for both the exchange-listed (`stocks`) and `otc` markets, refreshed weekly.
* **Schedule:** GitHub Actions cron, Tuesday to Saturday at 11:17 UTC, for the
  previous session.
* **Self-healing:** every daily run checks the last 30 days and re-pulls any
  session that never landed (for example, after a GitHub outage). Missed runs
  fix themselves without anyone noticing.
* **Polite client:** throttles to the free tier's 5 calls/minute, honours
  `Retry-After`, and uses exponential backoff on 429/5xx/network errors. It
  fails fast on 401/403, because retrying a bad key only burns quota.

### 2. Load raw (`pipeline/load.py`)
The full JSON response is stored **as-is** in `raw.grouped_daily_bars`, one row
per API call. This is ELT rather than ETL: cleaning rules will change, and
keeping the original payload means any day can be re-processed without calling
the API again. It also gives an audit trail of exactly what the vendor sent.

The raw layer is append-only. Re-running a day just lands a newer copy, and
staging picks the latest. That makes **every run safe to repeat** (idempotent).

### 3. Transform & validate (`transform/`, dbt + SQL)

| Layer | Model | Job |
|---|---|---|
| staging | `stg_polygon__daily_bars` | Unnest JSON, cast types with `try_cast`, trim/upper-case tickers. Keeps the original string for every field. **Drops nothing.** |
| intermediate | `int_daily_bars__validated` | Adds one boolean column per data-quality rule, plus `dq_failures[]` and `dq_warnings[]` lists. |
| marts | `fct_daily_bars` | Only rows with zero blocking failures. Adds prev close, % change, gap, range, dollar volume. |
| marts | `dim_tickers` | Reference data, plus tickers seen trading that aren't in it yet (new listings). |
| marts | `mart_penny_stock_movers` | Latest session, close < $5, enough dollar volume to matter, ranked by move, with relative volume vs. 20-day average. |
| marts | `mart_ticker_volatility` | 20-day annualised realized volatility and 14-day ATR% (window functions). |
| quality | `dq_rejected_bars` | **Quarantine:** every rejected record, the rules it broke, and the original JSON. |
| quality | `dq_daily_summary`, `dq_failure_reasons` | Per-session scorecard and per-rule counts. Shown on every GitHub Actions run page. |

#### Data-quality rules

**Blocking:** the row is quarantined, not published.

| Rule | Catches |
|---|---|
| `missing_ticker`, `malformed_ticker` | null/blank symbols, garbage characters |
| `non_numeric_value` | `"N/A"` where a price should be. Kept separate from *missing* because it signals a different upstream bug |
| `missing_price`, `non_positive_price` | absent OHLC, zero or negative prices |
| `high_below_low`, `ohlc_out_of_range` | internally impossible bars (open/close outside the high-low range) |
| `bad_volume` | null or negative volume |
| `timestamp_mismatch` | a bar whose own timestamp is for a different day (stale data leaking in) |
| `duplicate` | the same ticker twice in one session (keeps one, quarantines the rest) |

**Warnings:** the row is kept but annotated: missing VWAP, VWAP outside the
range, ticker needed normalising (`" abc "` → `ABC`), numbers sent as strings.

**Flagged, never deleted:** `is_suspect_move`. Penny stocks really do go +300%
in a day, so deleting big moves would delete the most interesting data. They
are flagged for review and excluded from volatility statistics. The check is
symmetric in log space, so a bad print *and* its "snap-back" the next day are
both caught.

#### Quality gates (fail the run)

| Gate | Why |
|---|---|
| Latest session reject rate > 5% | Something changed upstream; don't publish a half-empty day as if complete. |
| Latest session row count < 50% of trailing average | A truncated response is still valid JSON, and only a volume check catches it. |
| Newest clean session older than 6 days | The scheduler can be "green" while the data quietly stops moving. |
| Staged rows = accepted + quarantined | Nothing is ever silently lost between layers. |
| Plus schema tests | Unique grain (`ticker|date`), not-null keys, OHLC consistency in the fact table, accepted values. |

All thresholds live in `transform/dbt_project.yml` under `vars:`.

### 4. Load (publish)
`dbt build` writes the staging, marts and quality schemas into MotherDuck.
Locally and in CI the same code writes to a DuckDB file instead; only
`WAREHOUSE_PATH` changes.

## How the pipeline handles failures

| Failure | What happens |
|---|---|
| API rate limit / 5xx / network blip | Retried up to 5× with backoff (honours `Retry-After`). |
| Bad API key, plan doesn't cover the request | Fails immediately with a clear message, with no wasted retries. |
| Weekend / market holiday | API returns a valid empty response; it's logged as "no session", not an error. |
| A scheduled run is missed or fails | The next daily run detects the gap and back-fills it automatically. |
| Individual bad records | Quarantined with reasons; the rest of the day is published. |
| Systemic bad data (>5% rejects, truncated response) | **Write, audit, publish:** the gate runs *before* the marts are rebuilt, so dashboards keep the last good day. The quarantine and scorecard still refresh so you can see what went wrong. |
| Any failure | Workflow exits non-zero, then GitHub emails the owner, and an issue labelled `pipeline-failure` is opened (or commented on while that outage is still open). The next successful run closes it automatically, so each outage gets its own issue. Run status, failed stage and error are recorded in `raw.pipeline_runs`; dbt results are uploaded as a build artifact. |
| The pipeline can't run at all (e.g. the warehouse account lapses) | The results page checks its own age in the visitor's browser. If the newest data is more than 2 trading days old, it replaces the "last run succeeded" banner with an out-of-date warning, so a dead pipeline can't look healthy. |
| Two runs at once | A GitHub Actions `concurrency` group serialises them. |
| Recovery | Re-run the workflow (optionally with the failed date). Raw is append-only and staging takes the latest copy, so re-runs are always safe. |

You can watch the quality gate fail, with no API key needed:

```bash
python -m pipeline.run --source fixture backfill --start 2026-10-15 --end 2026-11-27
```

```bash
FIXTURE_CHAOS=1 python -m pipeline.run --source fixture daily --date 2026-11-30
```

The second command simulates an upstream incident that corrupts 15% of rows.
It exits 1, the marts still show 2026-11-27, and `quality.dq_failure_reasons`
explains why.

## Why these tools

| Choice | Why | Alternatives considered |
|---|---|---|
| **Polygon.io** | One call returns the whole market *including OTC penny stocks*, which is exactly where data is messiest. Free tier (at the time of writing: 5 calls/min, end-of-day data, about 2 years of history) is enough for a daily batch. | Alpha Vantage (25 calls/day, so one ticker at a time is impractical); yfinance (unofficial scraper, breaks without warning, unclear terms). |
| **GitHub Actions** | The scheduler, CI, secrets store, logs and alerting are all in the repo that reviewers are already looking at. Free for public repos. | Airflow/Dagster: the right call for dozens of interdependent jobs, but heavy infrastructure for one daily DAG. |
| **dbt + SQL** | Transformations are version-controlled, testable SQL with lineage. Data-quality tests are first-class and run in the same command, and a failing test automatically skips everything downstream of it (that's what makes the publish gate work). Industry standard for the T in ELT. | Pandas transforms: harder to review, no built-in testing or lineage. |
| **DuckDB / MotherDuck** | Same SQL engine on a laptop, in CI, and in the cloud. CI runs the *real* pipeline on a local file with no credentials, and production is one connection string away. Excellent JSON and window-function support. Free tier. | BigQuery sandbox (good, but local dev/CI needs emulation); Snowflake (trial expires); Postgres (weaker for analytical queries). |
| **Raw JSON landing** | Re-processable, auditable, immune to vendor schema changes breaking ingestion. | Parsing in Python before loading: one schema change and history is lost. |

## Running it

### Locally, no accounts needed (synthetic data)
```bash
pip install -r requirements.txt
```
```bash
python -m pipeline.run --source fixture backfill --start 2026-10-01 --end 2026-11-30
```
```bash
python -m pytest
```
Data lands in `data/warehouse.duckdb`. Explore it with the DuckDB CLI or
Python:

```sql
select * from marts.mart_penny_stock_movers limit 20;
select * from quality.dq_rejected_bars order by trading_date desc;
select * from raw.pipeline_runs order by started_at desc;
```

> The fixture data is **synthetic**: generated in `pipeline/fixtures.py` with
> realistic defects deliberately injected. Every fake ticker starts with `ZZ`
> so it can't be mistaken for a real security.

### With live data
1. Get a free API key at polygon.io and a free token at motherduck.com.
2. In the GitHub repo: **Settings, then Secrets and variables, then Actions**. Add
   `POLYGON_API_KEY` and `MOTHERDUCK_TOKEN`.
3. **Actions, then pipeline, then Run workflow**, mode `backfill`, with about 40 days
   of history (volatility needs 20+ sessions). At 5 calls/min this takes
   roughly 10 minutes.
4. From then on, the daily schedule runs by itself.

To run live from a laptop, copy `.env.example` to `.env`, fill it in, and run
`python -m pipeline.run daily`.

## The live results page
After every scheduled run, `pipeline/export.py` writes a small JSON file
(top movers, volatility leaders, quality scorecards, a sample of quarantined
records, recent runs) and the workflow publishes `site/` to GitHub Pages
along with the static `dbt docs` site. The page is plain HTML and JavaScript
with hand-drawn SVG charts, so there's no build step and no framework.

It publishes even after a failed run, because that's when it's most useful:
the banner says the run stopped at the quality gate, the movers still show the
last good day, and the quarantine table shows exactly what the source sent.

One-time setup: **Settings, then Pages, then Source: GitHub Actions.**

Preview locally:
```bash
python -m pipeline.export
```
```bash
python -m http.server -d site 8000
```

## Project layout
```
pipeline/            Python: extract, raw load, orchestration, run log
  extract.py           API client (retries, throttling, pagination)
  load.py              raw landing tables + pipeline_runs log
  fixtures.py          offline synthetic data with injected defects
  run.py               CLI entry point: daily / backfill
transform/           dbt project (all cleaning + validation is SQL)
  models/staging/      JSON -> typed columns, nothing dropped
  models/intermediate/ one flag per data-quality rule
  models/marts/        published tables
  models/quality/      quarantine + scorecards
  tests/               blocking quality gates
  dbt_project.yml      all thresholds (vars)
  export.py            JSON for the live results page
site/                live results page (static HTML, published to GitHub Pages)
tests/               pytest: client failure handling, scheduling, full end-to-end run
.github/workflows/   pipeline.yml (scheduled prod), ci.yml (every push/PR)
```

## What I'd add next
* Incremental `fct_daily_bars` (only rebuild recent sessions) once history
  grows to years. A full rebuild is fine at this size, since DuckDB scans
  millions of rows in seconds.
* Corporate-action awareness: a 1-for-50 reverse split looks like a +4,900%
  move. Polygon's splits endpoint could explain those instead of just flagging
  them.

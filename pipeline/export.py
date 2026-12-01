"""Export the published tables to a small JSON file for the live results page.

    python -m pipeline.export            # writes site/data/latest.json

Runs after every pipeline run, including failed ones: the page then says the
latest run failed and is still showing the last good session, which is
exactly what the quality gate guarantees.

Only small, derived slices are exported (top movers, volatility leaders,
quality scorecards), never the full raw price history.
"""
from __future__ import annotations

import json
import logging
import os
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

from . import load
from .config import DBT_PROJECT_DIR, REPO_ROOT, load_settings

log = logging.getLogger("pipeline.export")
OUT_PATH = REPO_ROOT / "site" / "data" / "latest.json"
TOP_N = 25


def _rows(con, sql: str) -> list[dict]:
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def _json_default(v):
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    if isinstance(v, Decimal):
        return float(v)
    raise TypeError(f"Not JSON serialisable: {type(v)}")


def _thresholds() -> dict:
    """Read the gate thresholds from dbt_project.yml so the page can never disagree with the tests."""
    import yaml  # ships with dbt

    v = yaml.safe_load((DBT_PROJECT_DIR / "dbt_project.yml").read_text())["vars"]
    return {k: v[k] for k in ("max_reject_rate", "min_row_ratio", "penny_price_ceiling",
                              "suspect_move_threshold", "min_dollar_volume")}


def build_payload(con) -> dict:
    runs = _rows(con, """
        select run_id, started_at, finished_at, mode, source, status, failed_stage,
               rows_extracted, error_message,
               len(string_split(dates_loaded, ',')) as sessions_loaded
        from raw.pipeline_runs
        where status <> 'running'
        order by started_at desc limit 10
    """)
    scorecard = _rows(con, """
        select trading_date, rows_received, rows_accepted, rows_rejected,
               rows_with_warnings, reject_rate
        from quality.dq_daily_summary
        order by trading_date desc limit 30
    """)
    latest_quality_date = scorecard[0]["trading_date"] if scorecard else None
    reasons = _rows(con, f"""
        select reason, rows_failed from quality.dq_failure_reasons
        where trading_date = '{latest_quality_date}'
        order by rows_failed desc, reason
    """) if latest_quality_date else []
    published = _rows(con, """
        select max(trading_date) as latest_published_session,
               count(distinct trading_date) as sessions_published,
               count(*) as clean_rows_total,
               count(distinct ticker) as tickers_tracked
        from marts.fct_daily_bars
    """)[0]
    movers = _rows(con, f"""
        select move_rank, ticker, company_name, security_type, is_otc, close_price,
               pct_change, gap_pct, intraday_range_pct, volume, dollar_volume,
               relative_volume, is_suspect_move
        from marts.mart_penny_stock_movers
        order by move_rank limit {TOP_N}
    """)
    volatility = _rows(con, f"""
        select ticker, security_type, last_close, realized_vol_20d_annualised_pct,
               atr_14_pct, avg_dollar_volume_20d, is_penny_stock
        from marts.mart_ticker_volatility
        where avg_dollar_volume_20d >= {_thresholds()["min_dollar_volume"]}
        order by realized_vol_20d_annualised_pct desc limit {TOP_N}
    """)
    rejected_sample = _rows(con, f"""
        select ticker_raw, dq_failures, open_raw, high_raw, low_raw, close_raw, volume_raw
        from quality.dq_rejected_bars
        where trading_date = '{latest_quality_date}'
        order by ticker_raw nulls first limit 8
    """) if latest_quality_date else []

    repo = os.getenv("GITHUB_REPOSITORY")
    return {
        "generated_at": datetime.now(timezone.utc),
        "data_source": runs[0]["source"] if runs else None,
        "repo_url": f"https://github.com/{repo}" if repo else None,
        "latest_run": runs[0] if runs else None,
        "recent_runs": runs,
        "published": published,
        "latest_quality_session": latest_quality_date,
        "quality_scorecard": list(reversed(scorecard)),   # oldest -> newest for charting
        "failure_reasons": reasons,
        "rejected_sample": rejected_sample,
        "penny_movers": movers,
        "volatility_leaders": volatility,
        "thresholds": _thresholds(),
    }


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    con = load.connect(load_settings())
    try:
        payload = build_payload(con)
    except Exception:
        log.exception("Export failed (have the dbt models been built yet?)")
        return 1
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(payload, default=_json_default, indent=1))
    log.info("Wrote %s (%d movers, %d volatility rows)", OUT_PATH.relative_to(REPO_ROOT),
             len(payload["penny_movers"]), len(payload["volatility_leaders"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())

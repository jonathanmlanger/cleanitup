"""Pipeline entry point.

    python -m pipeline.run daily                    # scheduled run (self-healing)
    python -m pipeline.run daily --date 2026-11-30  # one specific session
    python -m pipeline.run backfill --start 2026-10-01 --end 2026-11-30
    python -m pipeline.run daily --source fixture   # offline, synthetic data

Exit code is non-zero whenever extraction fails or a blocking data-quality
test fails, so the scheduler (GitHub Actions) marks the run red and alerts.
"""
from __future__ import annotations

import argparse
import logging
import os
import shutil
import subprocess
import sys
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from . import load
from .config import DBT_PROJECT_DIR, Settings, load_settings
from .extract import PolygonClient
from .fixtures import FixtureClient

log = logging.getLogger("pipeline")
NY = ZoneInfo("America/New_York")


def last_completed_session(now: datetime | None = None) -> date:
    """Most recent weekday whose close has passed (holidays are handled downstream:
    the API returns an empty, valid response for them)."""
    now = (now or datetime.now(NY)).astimezone(NY)
    d = now.date() if now.hour >= 18 else now.date() - timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def weekdays(start: date, end: date) -> list[date]:
    out, d = [], start
    while d <= end:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def dates_to_extract(con, settings: Settings, args) -> list[date]:
    if args.command == "backfill":
        return weekdays(date.fromisoformat(args.start), date.fromisoformat(args.end))
    if args.date:
        return [date.fromisoformat(args.date)]
    # Self-healing: the target session plus any weekday in the lookback
    # window that never landed (e.g. a failed or skipped earlier run).
    target = last_completed_session()
    window = weekdays(target - timedelta(days=settings.lookback_days), target)
    have = load.loaded_dates(con, window[0])
    missing = [d for d in window if d not in have]
    return sorted(set(missing) | {target})


def run_dbt(settings: Settings, args_list: list[str]) -> bool:
    """Run dbt in its own process.

    Running it in-process shares DuckDB's per-process database cache with the
    extract/load connections. MotherDuck refuses a second connection to the
    same database with different settings, so isolation here is required, and
    it mirrors how orchestrators (Airflow, Dagster) call dbt in production.
    """
    env = {**os.environ,
           "DBT_PROFILES_DIR": os.environ.get("DBT_PROFILES_DIR", str(DBT_PROJECT_DIR)),
           "WAREHOUSE_PATH": settings.warehouse_path}
    dbt_exe = shutil.which("dbt", path=str(Path(sys.executable).parent)) or shutil.which("dbt") or "dbt"
    result = subprocess.run([dbt_exe, *args_list, "--project-dir", str(DBT_PROJECT_DIR)], env=env)
    return result.returncode == 0


def write_step_summary(con) -> None:
    """Show the data-quality scorecard on the GitHub Actions run page."""
    path = os.getenv("GITHUB_STEP_SUMMARY")
    if not path:
        return
    try:
        rows = con.execute("""
            select trading_date, rows_received, rows_accepted, rows_rejected,
                   round(100 * reject_rate, 2), rows_with_warnings
            from quality.dq_daily_summary order by trading_date desc limit 10
        """).fetchall()
    except Exception as exc:  # summary is best-effort, never fail the run over it
        log.warning("Could not build step summary: %s", exc)
        return
    lines = ["## Data quality (last 10 sessions)", "",
             "| Session | Received | Accepted | Rejected | Reject % | With warnings |",
             "|---|---:|---:|---:|---:|---:|"]
    lines += [f"| {r[0]} | {r[1]:,} | {r[2]:,} | {r[3]:,} | {r[4]} | {r[5]:,} |" for r in rows]
    with open(path, "a") as fh:
        fh.write("\n".join(lines) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", choices=["polygon", "fixture"], help="override PIPELINE_SOURCE")
    parser.add_argument("--skip-dbt", action="store_true", help="extract and load only")
    parser.add_argument("--refresh-tickers", action="store_true",
                        help="re-download ticker reference data now instead of waiting for the weekly refresh")
    sub = parser.add_subparsers(dest="command", required=True)
    daily = sub.add_parser("daily")
    daily.add_argument("--date", help="YYYY-MM-DD; default = last completed session + any gaps")
    bf = sub.add_parser("backfill")
    bf.add_argument("--start", required=True)
    bf.add_argument("--end", required=True)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = load_settings(args.source)
    run_id = f"{datetime.now(NY):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
    log.info("Run %s: source=%s warehouse=%s", run_id, settings.source,
             "MotherDuck" if settings.is_motherduck else settings.warehouse_path)

    con = load.connect(settings)
    load.start_run(con, run_id, args.command, settings.source)
    landed: list[date] = []
    total_rows = 0

    # ---- Extract + Load (raw) --------------------------------------------
    stage = "extract"
    try:
        client = FixtureClient() if settings.source == "fixture" else PolygonClient(settings)
        for d in dates_to_extract(con, settings, args):
            payload = client.grouped_daily(d)
            n = load.land_grouped_daily(con, run_id, settings.source, d, payload)
            landed.append(d)
            total_rows += n
            log.info("Landed %s: %d rows%s", d, n, " (no session: weekend/holiday)" if n == 0 else "")

        if args.refresh_tickers or load.tickers_are_stale(con, settings.ticker_refresh_days):
            # Exchange-listed and OTC securities are separate markets in the API.
            page_no = 0
            for market in ("stocks", "otc"):
                for page in client.ticker_pages(market):
                    page_no += 1
                    load.land_ticker_page(con, run_id, settings.source, page_no, page)
            log.info("Refreshed ticker reference data (%d pages)", page_no)
    except Exception as exc:  # ExtractError, warehouse errors, anything: record and stop
        log.exception("Extract failed")
        load.finish_run(con, run_id, "failed", landed, total_rows, stage, str(exc))
        return 1

    if args.skip_dbt:
        load.finish_run(con, run_id, "success", landed, total_rows)
        return 0

    # ---- Transform + Validate (dbt) --------------------------------------
    # dbt needs the file lock for a local DuckDB, so release ours first.
    con.close()
    stage = "transform"
    ok = run_dbt(settings, ["build"])
    if not ok:
        # A blocking gate skipped the publish step, which also skipped the
        # quarantine/scorecard models. Rebuild just those (they only read the
        # validation layer) so the bad day can be diagnosed. The marts keep
        # the last good data.
        log.error("dbt build failed; refreshing quality models for diagnosis")
        run_dbt(settings, ["run", "--select", "path:models/quality"])
    con = load.connect(settings)
    write_step_summary(con)
    if not ok:
        load.finish_run(con, run_id, "failed", landed, total_rows, "transform/quality",
                        "dbt build failed: see logs and transform/target/run_results.json")
        log.error("dbt build failed: a model errored or a blocking data-quality test failed")
        return 1

    load.finish_run(con, run_id, "success", landed, total_rows)
    log.info("Run %s succeeded: %d sessions, %d raw rows", run_id, len(landed), total_rows)
    return 0


if __name__ == "__main__":
    sys.exit(main())

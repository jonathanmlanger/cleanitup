"""Runs the real pipeline (extract -> load -> dbt build -> quality gates)
against synthetic fixture data in a throwaway DuckDB file."""
from datetime import date, timedelta

import duckdb
import pytest

from pipeline.fixtures import _is_holiday
from pipeline.run import main


def _prev_session(d: date) -> date:
    d -= timedelta(days=1)
    while d.weekday() >= 5 or _is_holiday(d):
        d -= timedelta(days=1)
    return d


# Dates are relative to today so the freshness gate (newest data must be
# recent) keeps passing as the calendar moves on.
BAD_DAY = _prev_session(date.today() + timedelta(days=1))   # most recent session
GOOD_DAY = _prev_session(BAD_DAY)                            # the one before it
START = GOOD_DAY - timedelta(days=45)


def q(path, sql):
    with duckdb.connect(str(path)) as con:
        return con.execute(sql).fetchall()


@pytest.fixture
def warehouse(tmp_path, monkeypatch):
    path = tmp_path / "test.duckdb"
    monkeypatch.setenv("WAREHOUSE_PATH", str(path))
    monkeypatch.delenv("FIXTURE_CHAOS", raising=False)
    return path


def test_happy_path_then_quality_gate_blocks_a_bad_day(warehouse, monkeypatch):
    # 1. Build ~6 weeks of history. All quality gates should pass.
    assert main(["--source", "fixture", "backfill", "--start", str(START), "--end", str(GOOD_DAY)]) == 0

    staged = q(warehouse, "select count(*) from staging.stg_polygon__daily_bars")[0][0]
    accepted = q(warehouse, "select count(*) from marts.fct_daily_bars")[0][0]
    rejected = q(warehouse, "select count(*) from quality.dq_rejected_bars")[0][0]
    assert staged == accepted + rejected and rejected > 0       # defects caught, nothing lost
    assert q(warehouse, "select count(*) from marts.mart_ticker_volatility")[0][0] > 100

    # 2. Re-running a day is idempotent: no duplicates in the clean table.
    assert main(["--source", "fixture", "daily", "--date", str(GOOD_DAY)]) == 0
    assert q(warehouse, "select count(*) from marts.fct_daily_bars")[0][0] == accepted

    # 3. Upstream incident: 15% of the next day's rows are corrupt.
    monkeypatch.setenv("FIXTURE_CHAOS", "1")
    assert main(["--source", "fixture", "daily", "--date", str(BAD_DAY)]) == 1

    # ...the published marts still show the last GOOD day,
    assert q(warehouse, "select max(trading_date)::varchar from marts.fct_daily_bars")[0][0] == str(GOOD_DAY)
    # ...the quarantine explains what went wrong,
    assert q(warehouse, "select max(reject_rate) from quality.dq_daily_summary "
                        f"where trading_date = '{BAD_DAY}'")[0][0] > 0.10
    # ...and the run log records the failure.
    assert q(warehouse, "select status, failed_stage from raw.pipeline_runs "
                        "order by started_at desc limit 1")[0] == ("failed", "transform/quality")

    # The live page export reflects the failure honestly.
    from pipeline import export
    with duckdb.connect(str(warehouse)) as con:
        page = export.build_payload(con)
    assert page["latest_run"]["status"] == "failed"
    assert str(page["published"]["latest_published_session"]) == str(GOOD_DAY)
    assert str(page["latest_quality_session"]) == str(BAD_DAY)
    assert page["penny_movers"] and page["failure_reasons"] and page["rejected_sample"]

    # 4. Upstream recovers; a plain re-run publishes the day.
    monkeypatch.delenv("FIXTURE_CHAOS")
    assert main(["--source", "fixture", "daily", "--date", str(BAD_DAY)]) == 0
    assert q(warehouse, "select max(trading_date)::varchar from marts.fct_daily_bars")[0][0] == str(BAD_DAY)

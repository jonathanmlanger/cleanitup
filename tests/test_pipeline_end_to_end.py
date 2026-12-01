"""Runs the real pipeline (extract -> load -> dbt build -> quality gates)
against synthetic fixture data in a throwaway DuckDB file."""
import duckdb
import pytest

from pipeline.run import main


def q(path, sql):
    # Same config as the pipeline: dbt-duckdb keeps a read-write handle open in-process.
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
    assert main(["--source", "fixture", "backfill", "--start", "2026-10-15", "--end", "2026-11-27"]) == 0

    staged = q(warehouse, "select count(*) from staging.stg_polygon__daily_bars")[0][0]
    accepted = q(warehouse, "select count(*) from marts.fct_daily_bars")[0][0]
    rejected = q(warehouse, "select count(*) from quality.dq_rejected_bars")[0][0]
    assert staged == accepted + rejected and rejected > 0       # defects caught, nothing lost
    assert q(warehouse, "select count(*) from marts.mart_ticker_volatility")[0][0] > 100

    # 2. Re-running a day is idempotent: no duplicates in the clean table.
    assert main(["--source", "fixture", "daily", "--date", "2026-11-27"]) == 0
    assert q(warehouse, "select count(*) from marts.fct_daily_bars")[0][0] == accepted

    # 3. Upstream incident: 15% of the next day's rows are corrupt.
    monkeypatch.setenv("FIXTURE_CHAOS", "1")
    assert main(["--source", "fixture", "daily", "--date", "2026-11-30"]) == 1

    # ...the published marts still show the last GOOD day,
    assert q(warehouse, "select max(trading_date)::varchar from marts.fct_daily_bars")[0][0] == "2026-11-27"
    # ...the quarantine explains what went wrong,
    assert q(warehouse, "select max(reject_rate) from quality.dq_daily_summary "
                        "where trading_date = '2026-11-30'")[0][0] > 0.10
    # ...and the run log records the failure.
    assert q(warehouse, "select status, failed_stage from raw.pipeline_runs "
                        "order by started_at desc limit 1")[0] == ("failed", "transform/quality")

    # The live page export reflects the failure honestly.
    from pipeline import export
    with duckdb.connect(str(warehouse)) as con:
        page = export.build_payload(con)
    assert page["latest_run"]["status"] == "failed"
    assert str(page["published"]["latest_published_session"]) == "2026-11-27"
    assert str(page["latest_quality_session"]) == "2026-11-30"
    assert page["penny_movers"] and page["failure_reasons"] and page["rejected_sample"]

    # 4. Upstream recovers; a plain re-run publishes the day.
    monkeypatch.delenv("FIXTURE_CHAOS")
    assert main(["--source", "fixture", "daily", "--date", "2026-11-30"]) == 0
    assert q(warehouse, "select max(trading_date)::varchar from marts.fct_daily_bars")[0][0] == "2026-11-30"

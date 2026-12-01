"""Load: land raw API payloads in the warehouse and keep a run log.

The raw layer is append-only. Re-running a day appends a newer copy; the dbt
staging models keep only the latest copy per day. That makes every run safe to
repeat (idempotent) and keeps a full audit trail of what the API returned.
"""
from __future__ import annotations

import json
import os
from datetime import date, datetime, timezone
from typing import Any

import duckdb

from .config import Settings

DDL = """
create schema if not exists raw;

create table if not exists raw.grouped_daily_bars (
    request_date  date        not null,
    ingested_at   timestamptz not null,
    run_id        varchar     not null,
    source        varchar     not null,
    results_count integer,
    payload       json        not null
);

create table if not exists raw.ticker_reference (
    ingested_at timestamptz not null,
    run_id      varchar     not null,
    source      varchar     not null,
    page_number integer     not null,
    payload     json        not null
);

create table if not exists raw.pipeline_runs (
    run_id         varchar primary key,
    started_at     timestamptz not null,
    finished_at    timestamptz,
    mode           varchar,
    source         varchar,
    status         varchar,      -- running | success | failed
    failed_stage   varchar,      -- extract | transform | quality
    dates_loaded   varchar,
    rows_extracted integer,
    error_message  varchar
);
"""


def connect(settings: Settings) -> duckdb.DuckDBPyConnection:
    if settings.is_motherduck:
        if not os.getenv("MOTHERDUCK_TOKEN"):
            raise RuntimeError("WAREHOUSE_PATH points at MotherDuck but MOTHERDUCK_TOKEN is not set.")
        # Make sure the cloud database exists before connecting to it.
        db_name = settings.warehouse_path.removeprefix("md:").split("?")[0]
        with duckdb.connect("md:") as bootstrap:
            bootstrap.execute(f'create database if not exists "{db_name}"')
    else:
        os.makedirs(os.path.dirname(settings.warehouse_path) or ".", exist_ok=True)
    con = duckdb.connect(settings.warehouse_path)
    con.execute(DDL)
    return con


def _now() -> datetime:
    return datetime.now(timezone.utc)


def land_grouped_daily(con, run_id: str, source: str, trading_date: date, payload: dict[str, Any]) -> int:
    results = payload.get("results") or []
    con.execute(
        "insert into raw.grouped_daily_bars values (?, ?, ?, ?, ?, ?::JSON)",
        [trading_date, _now(), run_id, source, len(results), json.dumps(payload)],
    )
    return len(results)


def land_ticker_page(con, run_id: str, source: str, page_number: int, payload: dict[str, Any]) -> None:
    con.execute(
        "insert into raw.ticker_reference values (?, ?, ?, ?, ?::JSON)",
        [_now(), run_id, source, page_number, json.dumps(payload)],
    )


def loaded_dates(con, since: date) -> set[date]:
    rows = con.execute(
        "select distinct request_date from raw.grouped_daily_bars where request_date >= ?", [since]
    ).fetchall()
    return {r[0] for r in rows}


def tickers_are_stale(con, max_age_days: int) -> bool:
    last = con.execute("select max(ingested_at) from raw.ticker_reference").fetchall()[0][0]
    return last is None or (_now() - last).days >= max_age_days


def start_run(con, run_id: str, mode: str, source: str) -> None:
    con.execute(
        "insert into raw.pipeline_runs (run_id, started_at, mode, source, status) values (?, ?, ?, ?, 'running')",
        [run_id, _now(), mode, source],
    )


def finish_run(con, run_id: str, status: str, dates: list[date], rows: int,
               failed_stage: str | None = None, error: str | None = None) -> None:
    con.execute(
        """update raw.pipeline_runs
           set finished_at = ?, status = ?, failed_stage = ?, dates_loaded = ?,
               rows_extracted = ?, error_message = ?
           where run_id = ?""",
        [_now(), status, failed_stage, ",".join(d.isoformat() for d in dates), rows,
         (error or "")[:2000] or None, run_id],
    )

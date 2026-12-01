-- Quarantine: every record that failed a blocking rule, with the reasons and
-- the original JSON, so someone can see exactly what the API sent.
select
    trading_date,
    ticker,
    ticker_raw,
    dq_failures,
    dq_warnings,
    open_raw, high_raw, low_raw, close_raw, volume_raw,
    raw_record,
    run_id,
    ingested_at
from {{ ref('int_daily_bars__validated') }}
where len(dq_failures) > 0

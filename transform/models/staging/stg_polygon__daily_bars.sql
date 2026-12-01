-- Unpack the raw JSON into one row per (session, ticker) record.
-- Staging only renames, trims, and casts. It never drops a row: deciding
-- whether a record is good is the next layer's job, so every bad record can
-- still be traced and counted.

with latest_copy_per_session as (
    -- The raw layer is append-only; a re-run for the same date lands a newer
    -- copy. Keep only the most recent one so re-runs are idempotent.
    select *
    from {{ source('raw', 'grouped_daily_bars') }}
    qualify row_number() over (partition by request_date order by ingested_at desc) = 1
),

exploded as (
    select
        request_date,
        ingested_at,
        run_id,
        unnest(cast(json_extract(payload, '$.results') as json[])) as bar
    from latest_copy_per_session
    where results_count > 0
),

extracted as (
    select
        request_date                          as trading_date,
        json_extract_string(bar, '$.T')       as ticker_raw,
        json_extract_string(bar, '$.o')       as open_raw,
        json_extract_string(bar, '$.h')       as high_raw,
        json_extract_string(bar, '$.l')       as low_raw,
        json_extract_string(bar, '$.c')       as close_raw,
        json_extract_string(bar, '$.v')       as volume_raw,
        json_extract_string(bar, '$.vw')      as vwap_raw,
        json_extract_string(bar, '$.n')       as trade_count_raw,
        json_extract_string(bar, '$.t')       as bar_ts_raw,
        bar                                   as raw_record,
        ingested_at,
        run_id
    from exploded
)

select
    trading_date,
    nullif(upper(trim(ticker_raw)), '')       as ticker,
    try_cast(open_raw   as double)            as open_price,
    try_cast(high_raw   as double)            as high_price,
    try_cast(low_raw    as double)            as low_price,
    try_cast(close_raw  as double)            as close_price,
    try_cast(volume_raw as double)            as volume,
    try_cast(vwap_raw   as double)            as vwap,
    try_cast(trade_count_raw as bigint)       as trade_count,
    -- Polygon stamps a daily bar in epoch ms; convert to the exchange's calendar date.
    (to_timestamp(try_cast(bar_ts_raw as bigint) / 1000) at time zone 'America/New_York')::date
                                              as bar_date,
    ticker_raw, open_raw, high_raw, low_raw, close_raw, volume_raw, vwap_raw, bar_ts_raw,
    raw_record,
    ingested_at,
    run_id
from extracted

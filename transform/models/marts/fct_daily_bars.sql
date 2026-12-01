-- Clean, trusted daily OHLCV: one row per ticker per session.
-- Only rows that passed every blocking rule make it here.

with accepted as (
    select *
    from {{ ref('int_daily_bars__validated') }}
    where len(dq_failures) = 0
),

with_prev as (
    select
        *,
        lag(close_price) over w  as prev_close,
        lag(trading_date) over w as prev_trading_date
    from accepted
    window w as (partition by ticker order by trading_date)
)

select
    ticker || '|' || strftime(trading_date, '%Y-%m-%d')         as bar_id,
    trading_date,
    ticker,
    open_price,
    high_price,
    low_price,
    close_price,
    volume::bigint                                               as volume,
    vwap,
    trade_count,
    close_price * volume                                         as dollar_volume,
    prev_close,
    prev_trading_date,
    close_price / prev_close - 1                                 as pct_change,
    open_price / prev_close - 1                                  as gap_pct,
    (high_price - low_price) / nullif(low_price, 0)              as intraday_range_pct,
    -- Penny stocks really can move 300%+ in a day, so a huge move is FLAGGED for
    -- a human to look at, not deleted. Deleting it could hide the real story.
    -- Measured in log space so it is symmetric: a bad print of 25x the price AND
    -- the -96% "snap back" the next day are both flagged (a plain pct check
    -- would only catch the first and let the second wreck volatility stats).
    coalesce(abs(ln(close_price / prev_close)) > ln(1 + {{ var('suspect_move_threshold') }}), false)
                                                                 as is_suspect_move,
    dq_warnings,
    run_id                                                       as loaded_by_run_id
from with_prev

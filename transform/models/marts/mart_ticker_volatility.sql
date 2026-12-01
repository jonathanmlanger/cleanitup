-- Per-ticker volatility as of the latest session: 20-day realized volatility
-- (annualised) and 14-day Average True Range as a % of price.

with returns as (
    select
        ticker,
        trading_date,
        close_price,
        dollar_volume,
        ln(close_price / prev_close)                                    as log_return,
        greatest(high_price - low_price,
                 abs(high_price - prev_close),
                 abs(low_price  - prev_close))                          as true_range,
        row_number() over (partition by ticker order by trading_date desc) as sessions_ago
    from {{ ref('fct_daily_bars') }}
    where prev_close is not null
      and not is_suspect_move   -- one bad print would dominate a 20-day stdev
),

windowed as (
    select
        ticker,
        max(case when sessions_ago = 1 then trading_date end)        as as_of_date,
        max(case when sessions_ago = 1 then close_price end)         as last_close,
        stddev_samp(log_return) filter (where sessions_ago <= 20)    as daily_vol_20d,
        avg(true_range)         filter (where sessions_ago <= 14)    as atr_14,
        avg(dollar_volume)      filter (where sessions_ago <= 20)    as avg_dollar_volume_20d,
        count(*)                filter (where sessions_ago <= 20)    as sessions_in_window
    from returns
    where sessions_ago <= 20
    group by ticker
)

select
    w.ticker,
    t.security_type,
    w.as_of_date,
    w.last_close,
    round(100 * w.daily_vol_20d * sqrt(252), 2)  as realized_vol_20d_annualised_pct,
    round(100 * w.atr_14 / w.last_close, 2)      as atr_14_pct,
    round(w.avg_dollar_volume_20d, 0)            as avg_dollar_volume_20d,
    w.sessions_in_window,
    w.last_close < {{ var('penny_price_ceiling') }} as is_penny_stock
from windowed w
left join {{ ref('dim_tickers') }} t using (ticker)
where w.sessions_in_window >= 15   -- not enough history = no number, rather than a misleading one
  and w.as_of_date = (select max(trading_date) from {{ ref('fct_daily_bars') }})

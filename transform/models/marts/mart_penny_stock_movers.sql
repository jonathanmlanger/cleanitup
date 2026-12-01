-- The latest session's biggest penny-stock moves, with the context a trader
-- checks first: gap, range, and how unusual today's volume is.

{% set lookback = 20 %}

with bars as (
    select
        f.*,
        avg(volume) over (
            partition by ticker order by trading_date
            rows between {{ lookback }} preceding and 1 preceding
        ) as avg_volume_prior_{{ lookback }}d
    from {{ ref('fct_daily_bars') }} f
),

latest as (
    select * from bars
    where trading_date = (select max(trading_date) from bars)
      and close_price < {{ var('penny_price_ceiling') }}
      and dollar_volume >= {{ var('min_dollar_volume') }}
      and pct_change is not null
)

select
    l.trading_date,
    row_number() over (order by abs(l.pct_change) desc)  as move_rank,
    l.ticker,
    t.company_name,
    t.security_type,
    t.is_otc,
    l.close_price,
    round(100 * l.pct_change, 2)                         as pct_change,
    round(100 * l.gap_pct, 2)                            as gap_pct,
    round(100 * l.intraday_range_pct, 2)                 as intraday_range_pct,
    l.volume,
    round(l.dollar_volume, 0)                            as dollar_volume,
    round(l.volume / nullif(l.avg_volume_prior_{{ lookback }}d, 0), 2) as relative_volume,
    l.is_suspect_move
from latest l
left join {{ ref('dim_tickers') }} t using (ticker)
order by move_rank

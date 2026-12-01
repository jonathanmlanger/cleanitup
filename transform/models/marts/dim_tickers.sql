-- Ticker reference, plus any ticker seen in price data but not (yet) in the
-- reference snapshot. New listings show up in prices before the weekly refresh.

with reference as (
    select * from {{ ref('stg_polygon__tickers') }}
),

seen_in_prices as (
    select ticker, min(trading_date) as first_seen, max(trading_date) as last_seen
    from {{ ref('int_daily_bars__validated') }}
    where len(dq_failures) = 0
    group by ticker
)

select
    coalesce(r.ticker, p.ticker)                     as ticker,
    r.company_name,
    coalesce(r.security_type, 'UNKNOWN')             as security_type,
    r.primary_exchange,
    coalesce(r.market = 'otc' or r.primary_exchange in ('OTC', 'OTCM'), false) as is_otc,
    r.ticker is not null                             as in_reference_data,
    p.first_seen,
    p.last_seen
from reference r
full outer join seen_in_prices p on r.ticker = p.ticker

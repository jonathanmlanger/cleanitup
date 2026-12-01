-- QUALITY GATE (blocking): the scheduler may be "green" while the data quietly
-- stops moving. Fail if the newest clean session is too old.
select max(trading_date) as newest_session
from {{ ref('fct_daily_bars') }}
having max(trading_date) is null
    or max(trading_date) < current_date - {{ var('max_staleness_days') }}

-- Rejections broken down by rule, per session. Useful for spotting a rule
-- that suddenly fires much more often (usually an upstream change).
select
    trading_date,
    reason,
    count(*) as rows_failed
from (
    select trading_date, unnest(dq_failures) as reason
    from {{ ref('int_daily_bars__validated') }}
)
group by all

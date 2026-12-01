-- One row per session: how much came in, how much was accepted or
-- quarantined, and how that compares with recent history. Built only from the
-- validation layer, so it still refreshes on a day the quality gate blocks
-- publishing (that is exactly the day you need it).

with per_session as (
    select
        trading_date,
        count(*)                                        as rows_received,
        count(*) filter (where len(dq_failures) = 0)    as rows_accepted,
        count(*) filter (where len(dq_failures) > 0)    as rows_rejected,
        count(*) filter (where len(dq_warnings) > 0)    as rows_with_warnings
    from {{ ref('int_daily_bars__validated') }}
    group by trading_date
)

select
    trading_date,
    rows_received,
    rows_accepted,
    rows_rejected,
    rows_with_warnings,
    rows_rejected / rows_received                       as reject_rate,
    avg(rows_received) over (
        order by trading_date rows between 10 preceding and 1 preceding
    )                                                   as trailing_avg_rows_received,
    trading_date = max(trading_date) over ()            as is_latest_session
from per_session

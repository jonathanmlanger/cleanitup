{#
  Row counts for the newest session vs. the trailing 10 sessions, computed
  straight from the validation layer. The quality gates use this instead of
  dq_daily_summary on purpose: a dbt test only blocks the CHILDREN of the
  models it references, so gating on int_daily_bars__validated is what stops
  fct_daily_bars and the marts from being rebuilt with a bad day
  (write -> audit -> publish).
#}
{% macro latest_session_stats() %}
    with per_session as (
        select
            trading_date,
            count(*)                                     as rows_received,
            count(*) filter (where len(dq_failures) > 0) as rows_rejected
        from {{ ref('int_daily_bars__validated') }}
        group by trading_date
    ),
    with_history as (
        select
            *,
            rows_rejected / rows_received as reject_rate,
            avg(rows_received) over (
                order by trading_date rows between 10 preceding and 1 preceding
            ) as trailing_avg_rows_received
        from per_session
    )
    select * from with_history
    where trading_date = (select max(trading_date) from per_session)
{% endmacro %}

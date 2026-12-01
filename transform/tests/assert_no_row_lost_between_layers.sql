-- Every staged record ends up in exactly one place: accepted or quarantined.
with counts as (
    select
        (select count(*) from {{ ref('stg_polygon__daily_bars') }}) as staged,
        (select count(*) from {{ ref('fct_daily_bars') }})          as accepted,
        (select count(*) from {{ ref('dq_rejected_bars') }})        as rejected
)
select * from counts where staged <> accepted + rejected

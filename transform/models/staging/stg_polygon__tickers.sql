-- Reference data for each ticker, from the most recent full refresh only.

with latest_batch as (
    select *
    from {{ source('raw', 'ticker_reference') }}
    where run_id = (
        select run_id from {{ source('raw', 'ticker_reference') }}
        order by ingested_at desc limit 1
    )
),

exploded as (
    select unnest(cast(json_extract(payload, '$.results') as json[])) as t
    from latest_batch
)

select
    nullif(upper(trim(json_extract_string(t, '$.ticker'))), '') as ticker,
    json_extract_string(t, '$.name')                            as company_name,
    json_extract_string(t, '$.type')                            as security_type,
    json_extract_string(t, '$.primary_exchange')                as primary_exchange,
    json_extract_string(t, '$.market')                          as market,
    try_cast(json_extract_string(t, '$.active') as boolean)     as is_active
from exploded
qualify row_number() over (partition by ticker order by company_name) = 1

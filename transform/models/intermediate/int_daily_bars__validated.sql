-- Every row from staging, with one boolean per data-quality rule and a list
-- of the rules it broke. Nothing is dropped here; downstream models split the
-- rows into "accepted" (fct_daily_bars) and "quarantined" (dq_rejected_bars).
--
-- BLOCKING rules reject the row. WARNING rules keep it but record a note.

{% set tol = var('price_tolerance') %}

with ranked as (
    select
        *,
        -- Exact duplicates happen in real feeds. Keep the first copy and
        -- quarantine the rest.
        row_number() over (
            partition by trading_date, ticker
            order by volume desc nulls last, ingested_at
        ) as copy_number
    from {{ ref('stg_polygon__daily_bars') }}
),

checks as (
    select
        *,
        -- ---- blocking -----------------------------------------------------
        ticker is null                                                     as fail_missing_ticker,
        ticker is not null
            and not regexp_full_match(ticker, '[A-Z][A-Z0-9.\-]{0,9}')     as fail_malformed_ticker,
        (open_raw  is not null and open_price  is null)
            or (high_raw  is not null and high_price  is null)
            or (low_raw   is not null and low_price   is null)
            or (close_raw is not null and close_price is null)
            or (volume_raw is not null and volume     is null)             as fail_non_numeric_value,
        open_price is null or high_price is null
            or low_price is null or close_price is null                    as fail_missing_price,
        coalesce(least(open_price, high_price, low_price, close_price) <= 0, false)
                                                                           as fail_non_positive_price,
        coalesce(high_price < low_price, false)                            as fail_high_below_low,
        coalesce(
            open_price  < low_price - {{ tol }} or open_price  > high_price + {{ tol }}
         or close_price < low_price - {{ tol }} or close_price > high_price + {{ tol }},
            false)                                                         as fail_ohlc_out_of_range,
        volume is null or volume < 0                                       as fail_bad_volume,
        bar_date is null or bar_date <> trading_date                       as fail_timestamp_mismatch,
        ticker is not null and copy_number > 1                             as fail_duplicate,

        -- ---- warnings (row is kept) ---------------------------------------
        vwap is null                                                       as warn_missing_vwap,
        coalesce(vwap < low_price - {{ tol }} or vwap > high_price + {{ tol }}, false)
                                                                           as warn_vwap_out_of_range,
        ticker_raw <> ticker                                               as warn_ticker_normalised,
        coalesce(json_type(raw_record, '$.o') = 'VARCHAR'
              or json_type(raw_record, '$.c') = 'VARCHAR', false)          as warn_number_sent_as_string
    from ranked
)

select
    *,
    list_filter([
        case when fail_missing_ticker      then 'missing_ticker'      end,
        case when fail_malformed_ticker    then 'malformed_ticker'    end,
        case when fail_non_numeric_value   then 'non_numeric_value'   end,
        case when fail_missing_price       then 'missing_price'       end,
        case when fail_non_positive_price  then 'non_positive_price'  end,
        case when fail_high_below_low      then 'high_below_low'      end,
        case when fail_ohlc_out_of_range   then 'ohlc_out_of_range'   end,
        case when fail_bad_volume          then 'bad_volume'          end,
        case when fail_timestamp_mismatch  then 'timestamp_mismatch'  end,
        case when fail_duplicate           then 'duplicate'           end
    ], lambda x: x is not null) as dq_failures,
    list_filter([
        case when warn_missing_vwap          then 'missing_vwap'          end,
        case when warn_vwap_out_of_range     then 'vwap_out_of_range'     end,
        case when warn_ticker_normalised     then 'ticker_normalised'     end,
        case when warn_number_sent_as_string then 'number_sent_as_string' end
    ], lambda x: x is not null) as dq_warnings
from checks

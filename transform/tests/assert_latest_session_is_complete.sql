-- QUALITY GATE (blocking): a truncated API response is valid JSON with fewer
-- rows. Compare the newest session's row count with its trailing average.
with latest as ({{ latest_session_stats() }})
select * from latest
where trailing_avg_rows_received is not null
  and rows_received < {{ var('min_row_ratio') }} * trailing_avg_rows_received

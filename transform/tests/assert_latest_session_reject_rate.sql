-- QUALITY GATE (blocking): if too many of the newest session's records are
-- bad, something is wrong upstream. Stop before publishing, so the marts keep
-- showing the last good day instead of a half-empty one.
with latest as ({{ latest_session_stats() }})
select * from latest
where reject_rate > {{ var('max_reject_rate') }}

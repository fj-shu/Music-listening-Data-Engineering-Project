-- One row per listening session.
-- duration_minutes runs from the first to the last scrobble, so it does not
-- include the length of the final track (the data has no track durations).

select
    s.session_id,
    s.user_id,
    min(s.listened_at)                                   as session_start,
    max(s.listened_at)                                   as session_end,
    cast(min(s.listened_at) as date)                     as session_date,
    {{ dbt.datediff('min(s.listened_at)', 'max(s.listened_at)', 'minute') }} as duration_minutes,
    count(*)                                             as n_listens,
    count(distinct l.artist_key)                         as n_distinct_artists
from {{ ref('int_listen_sessions') }} as s
join {{ ref('stg_lastfm__listens') }} as l
    on s.listen_id = l.listen_id
group by s.session_id, s.user_id

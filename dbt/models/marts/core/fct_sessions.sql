-- One row per listening session.
-- duration_minutes runs from the first to the last scrobble, so it does not
-- include the length of the final track (the data has no track durations).

select
    session_id,
    user_id,
    min(listened_at)                                   as session_start,
    max(listened_at)                                   as session_end,
    cast(min(listened_at) as date)                     as session_date,
    {{ dbt.datediff('min(listened_at)', 'max(listened_at)', 'minute') }} as duration_minutes,
    count(*)                                           as n_listens,
    count(distinct artist_key)                         as n_distinct_artists
from {{ ref('int_listen_sessions') }}
group by session_id, user_id

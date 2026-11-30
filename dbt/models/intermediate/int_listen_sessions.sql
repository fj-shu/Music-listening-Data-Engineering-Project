-- Sessionisation: a new session starts when a user's previous listen was more
-- than var('session_gap_minutes') ago (default 30), or when it is their first listen.
--
-- Carries every column the facts need, so fct_listens and fct_sessions read this
-- table directly instead of joining two 19M-row tables on a hash key.

with ordered as (

    select
        listen_id,
        user_id,
        artist_key,
        track_key,
        listened_at,
        listen_date,
        lag(listened_at) over (partition by user_id order by listened_at, listen_id) as prev_listened_at
    from {{ ref('stg_lastfm__listens') }}

),

flagged as (

    select
        *,
        case
            when prev_listened_at is null then 1
            when {{ dbt.datediff('prev_listened_at', 'listened_at', 'minute') }}
                 > {{ var('session_gap_minutes') }} then 1
            else 0
        end as is_session_start
    from ordered

)

select
    listen_id,
    user_id,
    artist_key,
    track_key,
    listened_at,
    listen_date,
    user_id || '-' || cast(
        sum(is_session_start) over (
            partition by user_id
            order by listened_at, listen_id
            rows between unbounded preceding and current row
        ) as varchar
    ) as session_id
from flagged

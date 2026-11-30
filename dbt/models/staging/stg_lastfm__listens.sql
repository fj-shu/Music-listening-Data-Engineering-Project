-- One row per scrobble, with surrogate keys.
-- MBIDs are missing for part of the data, so keys fall back to a hash of the name.

with source as (

    select * from {{ source('raw', 'lastfm_listens') }}

),

keyed as (

    select
        user_id,
        cast(listened_at as timestamp)                         as listened_at,
        cast(listened_at as date)                              as listen_date,
        nullif(trim(artist_mbid), '')                          as artist_mbid,
        trim(artist_name)                                      as artist_name,
        nullif(trim(track_mbid), '')                           as track_mbid,
        trim(track_name)                                       as track_name,

        coalesce(
            nullif(trim(artist_mbid), ''),
            {{ dbt.hash(normalise_name('artist_name')) }}
        )                                                      as artist_key,

        coalesce(
            nullif(trim(track_mbid), ''),
            {{ dbt.hash(
                normalise_name('artist_name') ~ " || '|' || " ~ normalise_name('track_name')
            ) }}
        )                                                      as track_key

    from source
    where user_id is not null
      and listened_at is not null

)

select
    {{ dbt_utils.generate_surrogate_key(['user_id', 'listened_at', 'track_key']) }} as listen_id,
    *
from keyed
-- Drop exact duplicate scrobbles (same user, same second, same track)
qualify row_number() over (partition by user_id, listened_at, track_key order by artist_name) = 1

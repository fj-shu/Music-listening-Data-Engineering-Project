-- One row per track_key, keeping the most frequent (track_name, artist_key) pair.

with name_counts as (

    select
        track_key,
        max(track_mbid)   as track_mbid,
        track_name,
        artist_key,
        count(*)          as n_listens
    from {{ ref('stg_lastfm__listens') }}
    group by track_key, track_name, artist_key

)

select
    track_key,
    track_mbid,
    track_name,
    artist_key
from name_counts
qualify row_number() over (
    partition by track_key
    order by n_listens desc, track_name, artist_key
) = 1

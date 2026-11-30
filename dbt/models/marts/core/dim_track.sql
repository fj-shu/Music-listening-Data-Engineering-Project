select
    track_key,
    track_mbid,
    track_name,
    artist_key,
    track_mbid is not null as has_mbid
from {{ ref('int_tracks_deduped') }}

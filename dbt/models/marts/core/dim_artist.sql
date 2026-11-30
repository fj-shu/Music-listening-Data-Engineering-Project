select
    artist_key,
    artist_mbid,
    artist_name,
    artist_mbid is not null as has_mbid
from {{ ref('int_artists_deduped') }}

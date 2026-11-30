-- One row per artist_key. When the same key appears under several spellings,
-- keep the spelling that was scrobbled most often.

with name_counts as (

    select
        artist_key,
        max(artist_mbid)  as artist_mbid,
        artist_name,
        count(*)          as n_listens
    from {{ ref('stg_lastfm__listens') }}
    group by artist_key, artist_name

)

select
    artist_key,
    artist_mbid,
    artist_name,
    sum(n_listens) over (partition by artist_key) as total_listens
from name_counts
qualify row_number() over (
    partition by artist_key
    order by n_listens desc, artist_name
) = 1

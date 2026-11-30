-- Dashboard tile (categorical): listens and unique listeners per artist,
-- month and country. Filter by country/period and take the top N.

select
    cast({{ dbt.date_trunc('month', 'f.listen_date') }} as date) as month_start,
    f.user_country                                               as country,
    f.artist_key,
    a.artist_name,
    count(*)                                                     as n_listens,
    count(distinct f.user_id)                                    as unique_listeners
from {{ ref('fct_listens') }} as f
join {{ ref('dim_artist') }}  as a
    on f.artist_key = a.artist_key
group by 1, 2, 3, 4

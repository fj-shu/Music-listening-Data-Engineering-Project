-- Dashboard tile (time series): listening activity per month and country.

select
    cast({{ dbt.date_trunc('month', 'f.listen_date') }} as date) as month_start,
    f.user_country                                               as country,
    count(*)                                                     as n_listens,
    count(distinct f.user_id)                                    as active_users,
    count(distinct f.artist_key)                                 as distinct_artists,
    count(*) * 1.0 / count(distinct f.user_id)                   as listens_per_user
from {{ ref('fct_listens') }} as f
group by 1, 2

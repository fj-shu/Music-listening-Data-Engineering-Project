-- How many artists does a user hear for the first time each month?
-- Caveat: a user's first months in the data are inflated, because every artist
-- is "new" until their history builds up (left-censoring). Exclude each user's
-- first month (is_first_month) when reading trends.

with first_listen as (

    select
        user_id,
        artist_key,
        min(listen_date) as first_listen_date
    from {{ ref('fct_listens') }}
    group by user_id, artist_key

),

user_start as (

    select user_id, min(listen_date) as user_first_date
    from {{ ref('fct_listens') }}
    group by user_id

)

select
    cast({{ dbt.date_trunc('month', 'fl.first_listen_date') }} as date) as month_start,
    fl.user_id,
    count(*) as new_artists,
    cast({{ dbt.date_trunc('month', 'fl.first_listen_date') }} as date)
        = cast({{ dbt.date_trunc('month', 'us.user_first_date') }} as date) as is_first_month
from first_listen as fl
join user_start   as us
    on fl.user_id = us.user_id
group by 1, 2, 4

{{
  config(
    materialized = 'incremental',
    unique_key = 'listen_id',
    incremental_strategy = ('merge' if target.type == 'snowflake' else 'delete+insert'),
    on_schema_change = 'append_new_columns',
    cluster_by = ["date_trunc('month', listened_at)", "user_country"]
  )
}}

-- Fact table: one row per scrobble.
-- Clustered (Snowflake only) by month and country, because every dashboard
-- query filters on a time range and most also filter on the user's country.
-- user_country is denormalised from dim_user to make that clustering possible.

with listens as (

    select * from {{ ref('stg_lastfm__listens') }}

    {% if is_incremental() %}
    -- Only new scrobbles. Sessions are computed over full history upstream,
    -- so session_id stays consistent for rows that are already loaded.
    where listened_at > (select max(listened_at) from {{ this }})
    {% endif %}

),

sessions as (

    select listen_id, session_id from {{ ref('int_listen_sessions') }}

),

users as (

    select user_id, country from {{ ref('stg_lastfm__users') }}

)

select
    l.listen_id,
    l.user_id,
    l.artist_key,
    l.track_key,
    s.session_id,
    l.listened_at,
    l.listen_date,
    coalesce(u.country, 'Unknown') as user_country
from listens as l
left join sessions as s on l.listen_id = s.listen_id
left join users    as u on l.user_id   = u.user_id

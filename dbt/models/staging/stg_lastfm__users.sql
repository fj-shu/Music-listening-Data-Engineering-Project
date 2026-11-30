with source as (

    select * from {{ source('raw', 'lastfm_users') }}

)

select
    user_id,
    case lower(trim(gender))
        when 'm' then 'Male'
        when 'f' then 'Female'
        else 'Unknown'
    end                                             as gender,
    try_cast(nullif(trim(age), '') as integer)      as age,
    nullif(trim(country), '')                       as country,
    {{ parse_registered_date('registered') }}       as registered_date
from source

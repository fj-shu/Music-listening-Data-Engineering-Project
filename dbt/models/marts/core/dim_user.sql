select
    u.user_id,
    u.gender,
    u.age,
    case
        when u.age is null then 'Unknown'
        when u.age < 18   then 'Under 18'
        when u.age < 25   then '18-24'
        when u.age < 35   then '25-34'
        else '35+'
    end                                        as age_group,
    coalesce(u.country, 'Unknown')             as country,
    c.iso2                                     as country_iso2,
    coalesce(c.continent, 'Unknown')           as continent,
    u.registered_date
from {{ ref('stg_lastfm__users') }} as u
left join {{ ref('countries') }}    as c
    on u.country = c.country_name

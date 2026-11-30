-- Continuous calendar covering the Last.fm 1K period, so gaps show up in charts.

with spine as (

    {{ dbt_utils.date_spine(
        datepart = "day",
        start_date = "cast('2005-01-01' as date)",
        end_date = "cast('2010-01-01' as date)"
    ) }}

)

select
    cast(date_day as date)                                  as date_day,
    extract(year from date_day)                             as year,
    extract(quarter from date_day)                          as quarter,
    extract(month from date_day)                            as month,
    cast({{ dbt.date_trunc('month', 'date_day') }} as date) as month_start,
    extract(dayofweek from date_day)                        as day_of_week,
    extract(dayofweek from date_day) in (0, 6)              as is_weekend
from spine

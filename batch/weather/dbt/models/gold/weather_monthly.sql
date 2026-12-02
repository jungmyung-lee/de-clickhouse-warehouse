{{ config(
    engine='MergeTree()',
    order_by='(city, month_start)'
) }}

-- Gold: one row per city and month, built from the daily table.
-- argMax / argMin return the day on which the maximum / minimum was reached.

select
    city,
    country,
    toStartOfMonth(observed_date)                as month_start,
    count()                                      as days_with_data,
    round(avg(avg_temperature_c), 2)             as avg_temperature_c,
    min(min_temperature_c)                       as coldest_temperature_c,
    argMin(observed_date, min_temperature_c)     as coldest_day,
    max(max_temperature_c)                       as hottest_temperature_c,
    argMax(observed_date, max_temperature_c)     as hottest_day,
    round(sum(total_precipitation_mm), 1)        as total_precipitation_mm,
    sum(is_rainy_day)                            as rainy_days
from {{ ref('weather_daily') }}
group by city, country, month_start

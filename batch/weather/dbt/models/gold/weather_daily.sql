{{ config(
    engine='MergeTree()',
    order_by='(city, observed_date)'
) }}

-- Gold: one row per city and day, ready for reporting.
-- A day counts as rainy when at least 1 mm of rain fell.

select
    city,
    country,
    observed_date,
    count()                                      as hours_with_data,
    round(avg(temperature_c), 2)                 as avg_temperature_c,
    min(temperature_c)                           as min_temperature_c,
    max(temperature_c)                           as max_temperature_c,
    round(sum(precipitation_mm), 2)              as total_precipitation_mm,
    ifNull(sum(precipitation_mm) >= 1, 0)        as is_rainy_day,
    round(avg(humidity_pct), 1)                  as avg_humidity_pct,
    max(wind_speed_kmh)                          as max_wind_speed_kmh,
    round(avg(pressure_hpa), 1)                  as avg_pressure_hpa,
    round(avg(cloud_cover_pct), 1)               as avg_cloud_cover_pct,
    topK(1)(weather_condition)[1]                as dominant_condition
from {{ ref('weather_hourly') }}
group by city, country, observed_date

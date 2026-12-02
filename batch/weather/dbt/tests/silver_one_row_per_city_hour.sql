-- Fails when the same hour of the same city exists more than once in silver.
-- (Bronze may hold re-loaded duplicates; silver must not.)
select
    city,
    observed_at,
    count() as copies
from {{ ref('weather_hourly') }}
group by city, observed_at
having copies > 1

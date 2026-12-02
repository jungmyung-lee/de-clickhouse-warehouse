-- Fails when the daily minimum, average and maximum temperature are out of order.
-- The 0.01 tolerance absorbs the rounding of the average.
select *
from {{ ref('weather_daily') }}
where min_temperature_c - 0.01 > avg_temperature_c
   or avg_temperature_c - 0.01 > max_temperature_c

-- Fails when a cleaned value is still outside its plausible range.
select *
from {{ ref('weather_hourly') }}
where temperature_c < -90 or temperature_c > 60
   or humidity_pct < 0 or humidity_pct > 100
   or precipitation_mm < 0
   or cloud_cover_pct < 0 or cloud_cover_pct > 100
   or wind_speed_kmh < 0

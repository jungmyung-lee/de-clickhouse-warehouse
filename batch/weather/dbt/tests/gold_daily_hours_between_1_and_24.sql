-- Fails when a day is built from no hours or from more than 24 hours.
select *
from {{ ref('weather_daily') }}
where hours_with_data < 1 or hours_with_data > 24

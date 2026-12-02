-- Fails when the hours counted in the daily table do not add up to the silver rows,
-- which would mean the aggregation dropped or double counted data.
with daily_count as (
    select sum(hours_with_data) as n
    from {{ ref('weather_daily') }}
),

silver_count as (
    select count() as n
    from {{ ref('weather_hourly') }}
)

select
    daily_count.n  as daily_hours,
    silver_count.n as silver_rows
from daily_count
cross join silver_count
where daily_count.n != silver_count.n

-- Fails when silver does not hold exactly one row for every distinct bronze hour.
-- Run it right after the models are built; new bronze rows in between make it fail.
with bronze_count as (
    select count() as n
    from {{ source('bronze', 'weather_hourly_raw') }} final
),

silver_count as (
    select count() as n
    from {{ ref('weather_hourly') }}
)

select
    bronze_count.n as bronze_rows,
    silver_count.n as silver_rows
from bronze_count
cross join silver_count
where bronze_count.n != silver_count.n

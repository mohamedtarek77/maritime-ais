-- Hourly vessel activity summary: how many distinct vessels were seen per hour,
-- and their average speed. This is the kind of KPI table the dashboard/API's
-- "trends" view would read from instead of hitting raw vessel_positions.

with positions as (
    select
        mmsi,
        speed_knots,
        date_trunc('hour', message_timestamp) as activity_hour
    from {{ source('public', 'vessel_positions') }}
)

select
    activity_hour,
    count(distinct mmsi) as distinct_vessels,
    round(avg(speed_knots)::numeric, 2) as avg_speed_knots,
    count(*) as message_count
from positions
group by activity_hour
order by activity_hour desc

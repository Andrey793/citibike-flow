{{ config(order_by=['day', 'start_station_id', 'end_station_id']) }}
-- Preserve cross-month ride endings from this archive for later months.
select assumeNotNull(toDate(ended_at)) as day,
       assumeNotNull(start_station_id) as start_station_id,
       assumeNotNull(end_station_id) as end_station_id, count() as rides
from {{ ref('stg_trips') }}
where start_station_id is not null and end_station_id is not null and ended_at is not null
group by day, start_station_id, end_station_id

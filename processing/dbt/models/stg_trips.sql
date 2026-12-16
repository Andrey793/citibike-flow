{{ config(materialized='table', order_by='ride_id') }}
-- Preserve the existing pandas drop_duplicates(ride_id, keep='first') policy.
select ride_id,
       tupleElement(first_row, 1) as start_station_id,
       tupleElement(first_row, 2) as end_station_id,
       parseDateTime64BestEffortOrNull(tupleElement(first_row, 3), 3, 'UTC') as started_at,
       parseDateTime64BestEffortOrNull(tupleElement(first_row, 4), 3, 'UTC') as ended_at
from (
    select ride_id, argMin(tuple(start_station_id, end_station_id, started_at, ended_at), source_order) as first_row
    from {{ target.schema }}.input_trips
    group by ride_id
)

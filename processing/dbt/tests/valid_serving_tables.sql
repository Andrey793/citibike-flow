-- Empty months and missing/duplicate profile keys must never be published.
select 'empty_activity' as problem where (select count() from {{ ref('serving_activity') }}) = 0
union all
select 'profile_count' where (select count() from {{ ref('weekday_profiles') }}) != (select count() * 2016 from {{ ref('serving_activity') }})
union all
select 'duplicate_profiles' where exists (
    select station_id, weekday, slot from {{ ref('weekday_profiles') }} group by station_id, weekday, slot having count() != 1
)
union all
select 'duplicate_activity' where exists (
    select station_id from {{ ref('serving_activity') }} group by station_id having count() != 1
)
union all
select 'invalid_profile' where exists (
    select 1 from {{ ref('weekday_profiles') }}
    where weekday > 6 or slot < 0 or slot > 287
       or not isFinite(prev_month_avg_inflow_50min) or not isFinite(prev_month_avg_outflow_50min)
       or prev_month_avg_inflow_50min < 0 or prev_month_avg_outflow_50min < 0
)
union all
select 'invalid_neighbors' where exists (
    select 1 from {{ ref('incoming_neighbors') }} where rank > 3 or station_id = neighbor_id or rides = 0
)

with route_counts as (
    select start_station_id, end_station_id, rides from {{ target.schema }}.input_routes
    {% if var('input_kind') == 'raw' %}
    union all
    select assumeNotNull(start_station_id), assumeNotNull(end_station_id), count() as rides
    from {{ ref('stg_trips') }}
    where start_station_id is not null and end_station_id is not null
      and ended_at >= toDateTime('{{ var("history_month") }}-01', 'UTC')
      and ended_at < addMonths(toDateTime('{{ var("history_month") }}-01', 'UTC'), 1)
    group by start_station_id, end_station_id
    {% endif %}
), totals as (
    select end_station_id as station_id, start_station_id as neighbor_id, sum(rides) as rides
    from route_counts where start_station_id != end_station_id
    group by station_id, neighbor_id having rides > 0
), ranked as (
    select *, row_number() over (partition by station_id order by rides desc, neighbor_id asc) as rank
    from totals
)
select * from ranked where rank <= 3

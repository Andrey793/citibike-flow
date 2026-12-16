{{ config(order_by=['station_id', 'bin']) }}
{% if var('input_kind') == 'processed' %}
select station_id, bin, sum(inflow) as inflow, sum(outflow) as outflow
from {{ target.schema }}.input_flows
group by station_id, bin
{% else %}
with trips as (select * from {{ ref('stg_trips') }}),
events as (
    select assumeNotNull(start_station_id) as station_id,
           toDateTime(toStartOfInterval(assumeNotNull(started_at), interval 5 minute), 'UTC') as bin,
           toUInt64(0) as inflow, toUInt64(1) as outflow
    from trips where start_station_id is not null
      and started_at >= toDateTime('{{ var("history_month") }}-01', 'UTC')
      and started_at < addMonths(toDateTime('{{ var("history_month") }}-01', 'UTC'), 1)
    union all
    select assumeNotNull(end_station_id),
           toDateTime(toStartOfInterval(assumeNotNull(ended_at), interval 5 minute), 'UTC'),
           toUInt64(1), toUInt64(0)
    from trips where end_station_id is not null
      and ended_at >= toDateTime('{{ var("history_month") }}-01', 'UTC')
      and ended_at < addMonths(toDateTime('{{ var("history_month") }}-01', 'UTC'), 1)
)
select station_id, bin, sum(inflow) as inflow, sum(outflow) as outflow
from events group by station_id, bin
{% endif %}

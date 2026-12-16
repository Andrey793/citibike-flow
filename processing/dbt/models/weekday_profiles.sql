{{ config(order_by=['station_id', 'weekday', 'slot']) }}
-- A complete weekday/slot grid includes observed zero days. Padding wraps
-- the ten-slot window around midnight within the same weekday.
with calendar as (
    select toDayOfWeek(addDays(toDate('{{ var("history_month") }}-01'), toInt32(number))) - 1 as weekday,
           count() as day_count
    from numbers(toUInt64(dateDiff('day', toDate('{{ var("history_month") }}-01'), addMonths(toDate('{{ var("history_month") }}-01'), 1))))
    group by weekday
), totals as (
    select station_id, toDayOfWeek(bin) - 1 as weekday,
           toInt32(toHour(bin) * 12 + intDiv(toMinute(bin), 5)) as slot,
           sum(inflow) as inflow, sum(outflow) as outflow
    from {{ ref('station_flows') }} group by station_id, weekday, slot
), grid as (
    select s.station_id as station_id, c.weekday as weekday, toInt32(sl.number) as slot, c.day_count as day_count,
           coalesce(t.inflow, toUInt64(0)) as inflow, coalesce(t.outflow, toUInt64(0)) as outflow
    from {{ ref('station_activity') }} s cross join calendar c cross join numbers(288) sl
    left join totals t on s.station_id = t.station_id and c.weekday = t.weekday and toInt32(sl.number) = t.slot
), padded as (
    select * from grid
    union all select station_id, weekday, slot - 288, day_count, inflow, outflow from grid where slot >= 283
    union all select station_id, weekday, slot + 288, day_count, inflow, outflow from grid where slot < 4
), smoothed as (
    select station_id, weekday, slot,
           toFloat32(sum(inflow) over w / (day_count * 10)) as prev_month_avg_inflow_50min,
           toFloat32(sum(outflow) over w / (day_count * 10)) as prev_month_avg_outflow_50min
    from padded
    window w as (partition by station_id, weekday order by slot rows between 5 preceding and 4 following)
)
select * from smoothed where slot >= 0 and slot < 288

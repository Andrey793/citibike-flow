select station_id,
       toFloat32(sum(inflow)) as station_inflow_prev_month,
       toFloat32(sum(outflow)) as station_outflow_prev_month,
       toFloat32(sumIf(inflow, bin >= subtractDays(addMonths(toDateTime('{{ var("history_month") }}-01', 'UTC'), 1), 7))) as station_inflow_last7d_prev_month,
       toFloat32(sumIf(outflow, bin >= subtractDays(addMonths(toDateTime('{{ var("history_month") }}-01', 'UTC'), 1), 7))) as station_outflow_last7d_prev_month
from {{ ref('station_flows') }} group by station_id

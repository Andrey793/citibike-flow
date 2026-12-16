{{ config(order_by='tuple()') }}
select toFloat32(sum(outflow)) as network_outflow_prev_month
from {{ ref('station_flows') }}

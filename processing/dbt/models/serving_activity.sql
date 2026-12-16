select s.*,
{% for name in ['neighbor_inflow_prev_month', 'neighbor_outflow_prev_month', 'neighbor_inflow_last7d_prev_month', 'neighbor_outflow_last7d_prev_month', 'incoming_neighbor_count_prev_month'] %}
       if(n.station_id is null, toFloat32(0), n.{{ name }}) as {{ name }}{% if not loop.last %},{% endif %}
{% endfor %}
from {{ ref('station_activity') }} s
left join {{ ref('neighbor_activity') }} n on s.station_id = n.station_id

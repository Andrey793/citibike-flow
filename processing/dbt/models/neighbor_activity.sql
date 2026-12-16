select n.station_id as station_id, toFloat32(count()) as incoming_neighbor_count_prev_month,
{% for flow in ['inflow', 'outflow'] %}
{% for suffix in ['prev_month', 'last7d_prev_month'] %}
       if(count(s.station_id) = count(), toFloat32(sum(s.station_{{ flow }}_{{ suffix }})), cast(null as Nullable(Float32)))
           as neighbor_{{ flow }}_{{ suffix }}{% if not (loop.last and flow == 'outflow') %},{% endif %}
{% endfor %}
{% endfor %}
from {{ ref('incoming_neighbors') }} n
left join {{ ref('station_activity') }} s on n.neighbor_id = s.station_id
group by n.station_id

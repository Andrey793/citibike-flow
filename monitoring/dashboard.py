"""Build Grafana's JSON at image-build time. SQL and panels stay readable here."""

import json
from pathlib import Path
import sys

CLICKHOUSE = {"type":"grafana-clickhouse-datasource","uid":"bike-clickhouse"}
PROMETHEUS = {"type":"prometheus","uid":"bike-prometheus"}
FILTER = """FROM bike_monitoring.inference_requests
WHERE $__timeFilter(recorded_at)
  AND ('__all__' IN (${station:sqlstring}) OR station_id IN (${station:sqlstring}))
  AND ('__all__' IN (${model:sqlstring}) OR model_version IN (${model:sqlstring}))
  AND ('__all__' IN (${horizon:sqlstring}) OR toString(horizon_minutes) IN (${horizon:sqlstring}))"""


def clickhouse_query(query, series=False):
    # The ClickHouse plugin uses 0 for time series and 1 for a table.
    return {"refId":"A","datasource":CLICKHOUSE,"editorType":"sql","queryType":"sql",
            "rawSql":query,"format":0 if series else 1}


def prometheus_query(expression, legend):
    return {"refId":"A","datasource":PROMETHEUS,"expr":expression,
            "legendFormat":legend,"range":True}


def dashboard():
    panels = []

    # Grafana uses a 24-column grid. x/y place a panel; w/h set its size.
    # These two helpers only assemble Grafana's required configuration fields.

    def row(title,y):
        panels.append({"id":len(panels)+1,"type":"row","title":title,"collapsed":False,
                       "gridPos":{"x":0,"y":y,"w":24,"h":1},"panels":[]})

    def panel(title,kind,target,x,y,w=12,h=8,unit="none",description=""):
        configuration = {"id":len(panels)+1,"title":title,"type":kind,"description":description,
            "datasource":target["datasource"],"targets":[target],"gridPos":{"x":x,"y":y,"w":w,"h":h},
            "fieldConfig":{"defaults":{"unit":unit,"color":{"mode":"palette-classic"}},"overrides":[]},
            "options":{"reduceOptions":{"calcs":["lastNotNull"],"fields":"","values":False},
                       "legend":{"displayMode":"list","placement":"bottom"},
                       "tooltip":{"mode":"multi"}}}
        if kind == "table":
            # Preserve IDs such as "0012" and "5550.05" exactly as strings.
            configuration["fieldConfig"]["overrides"] = [{"matcher":{"id":"byType","options":"string"},
                "properties":[{"id":"unit","value":"string"}]}]
        panels.append(configuration)
        return configuration

    row("Application — unique processed requests",0)
    for i,(title,expression,unit) in enumerate([
        ("Total requests","count()","none"),
        ("Successful requests","countIf(status = 'ok')","none"),
        ("Failed requests","countIf(status = 'error')","none"),
        ("Error percentage","if(count()=0,0,100.0*countIf(status='error')/count())","percent"),
    ]):
        panel(title,"stat",clickhouse_query(f"SELECT {expression} AS value {FILTER}"),
              x=i*6, y=1, w=6, h=4, unit=unit)
    panel("Requests over time","timeseries",clickhouse_query(f"""
        SELECT $__timeInterval(recorded_at) AS time, status, count() AS requests
        {FILTER} GROUP BY time,status ORDER BY time
    """,series=True),x=0,y=5)
    panel("Processing duration","timeseries",clickhouse_query(f"""
        SELECT $__timeInterval(recorded_at) AS time,
               avg(duration_ms) AS average, quantile(0.95)(duration_ms) AS p95
        {FILTER} GROUP BY time ORDER BY time
    """,series=True),x=12,y=5,unit="ms",description="Worker handling time through Kafka acknowledgement and offset commit; excludes monitoring and frontend/network wait.")
    for x,target,title in [(0,"current_available","Current available bikes"),
                           (12,"predicted_available","Predicted available bikes")]:
        panel(f"{title} distribution","barchart",clickhouse_query(f"""
            WITH floor({target}) AS lower_bound
            SELECT concat(toString(lower_bound),
                          '–',toString(lower_bound+1)) AS bikes,
                   count() AS requests
            {FILTER} AND status='ok' AND {target} IS NOT NULL
            GROUP BY lower_bound ORDER BY lower_bound
        """),x=x,y=13,description="Bike availability grouped in buckets of width one. Use the forecast-period filter when comparing predictions.")
    panel("Most requested stations","table",clickhouse_query(f"""
        SELECT if(station_id='', '(missing)', station_id) AS station, count() AS requests
        {FILTER} GROUP BY station_id ORDER BY requests DESC LIMIT 20
    """),x=0,y=21)
    panel("Historical data used","table",clickhouse_query(f"""
        SELECT history_month, model_version,
               max(dateDiff('month',toDateOrNull(concat(history_month,'-01')),toDate(forecast_start))) AS age_months,
               count() AS requests
        {FILTER} AND status='ok'
        GROUP BY history_month,model_version ORDER BY requests DESC
    """),x=12,y=21)

    row("Containers — CPU, RAM and network (Linux / Docker)",29)
    selector = 'job="cadvisor",name=~"${container:regex}"'
    panel("CPU cores used","timeseries",prometheus_query(
        f'sum by (name,service) (rate(container_cpu_usage_seconds_total{{{selector}}}[$__rate_interval]))',
        '{{service}} · {{name}}'),x=0,y=30,description="1.0 means one fully used CPU core. Station/model filters apply only to application panels.")
    panel("RAM working set","timeseries",prometheus_query(
        f'sum by (name,service) (container_memory_working_set_bytes{{{selector}}})',
        '{{service}} · {{name}}'),x=12,y=30,unit="bytes")
    panel("RAM versus container limit","timeseries",prometheus_query(
        f'100 * sum by (name,service) (container_memory_working_set_bytes{{{selector}}}) / '
        f'(sum by (name,service) (container_spec_memory_limit_bytes{{{selector}}}) > 0)',
        '{{service}} · {{name}}'),x=0,y=38,unit="percent",description="Containers without an explicit memory limit are omitted.")
    network_panel = panel("Network traffic","timeseries",prometheus_query(
        f'sum by (name,service) (rate(container_network_receive_bytes_total{{{selector},interface!="lo"}}[$__rate_interval]))',
        'RX · {{service}} · {{name}}'),x=12,y=38,unit="Bps")
    network_panel["targets"].append({**prometheus_query(
        f'sum by (name,service) (rate(container_network_transmit_bytes_total{{{selector},interface!="lo"}}[$__rate_interval]))',
        'TX · {{service}} · {{name}}'),"refId":"B"})

    variables = []
    for name,column in [("station","station_id"),("model","model_version")]:
        variables.append({"name":name,"label":name.title(),"type":"query","datasource":CLICKHOUSE,
            "query":f"SELECT DISTINCT {column} FROM bike_monitoring.inference_requests ORDER BY {column}",
            "refresh":2,"sort":1,"multi":True,"includeAll":True,
            # A fixed All value includes stations/models first seen after page load.
            # Grafana inserts custom All values verbatim, hence the SQL quotes.
            "allValue":"'__all__'",
            "current":{"text":"All","value":"$__all"},"options":[]})
    variables.append({"name":"container","label":"Container","type":"query","datasource":PROMETHEUS,
        "query":{"query":"label_values(container_memory_working_set_bytes{job=\"cadvisor\"}, name)","refId":"VariableQuery"},
        "refresh":2,"multi":True,"includeAll":True,"allValue":".*",
        "current":{"text":"All","value":"$__all"},"options":[]})
    variables.append({"name":"horizon","label":"Forecast minutes","type":"custom",
        "query":",".join(str(m) for m in range(5,61,5)),"multi":True,"includeAll":True,
        "allValue":"'__all__'","current":{"text":"All","value":"$__all"}})
    return {"uid":"bike-demand","title":"Bike demand — application and containers","schemaVersion":39,
            "version":1,"editable":False,"tags":["bike-demand"],"timezone":"browser",
            "refresh":"30s","time":{"from":"now-24h","to":"now"},
            "templating":{"list":variables},"panels":panels}


if __name__ == "__main__":
    Path(sys.argv[1]).write_text(json.dumps(dashboard(),indent=2)+"\n")

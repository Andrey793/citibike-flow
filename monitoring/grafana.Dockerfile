FROM python:3.12-slim AS dashboard
# Generate Grafana's JSON from the shorter Python panel definitions.
COPY monitoring/dashboard.py /dashboard.py
RUN python /dashboard.py /bike-demand.json

FROM grafana/grafana:12.4.0
USER root
RUN mkdir -p /opt/grafana-plugins && chown 472:0 /opt/grafana-plugins
ENV GF_PATHS_PLUGINS=/opt/grafana-plugins
# Keep the installed plugin outside /var/lib/grafana, which is a mounted volume.
USER grafana
RUN grafana cli --pluginsDir /opt/grafana-plugins plugins install grafana-clickhouse-datasource 4.15.0
COPY --from=dashboard /bike-demand.json /etc/grafana/dashboards/bike-demand.json
COPY monitoring/provisioning /etc/grafana/provisioning

FROM apache/airflow:3.2.1-python3.12
# Keep Airflow available to the root scheduler and docker compose exec commands.
ENV PYTHONPATH=/home/airflow/.local/lib/python3.12/site-packages
RUN pip install --no-cache-dir "apache-airflow==3.2.1" apache-airflow-providers-docker apache-airflow-providers-postgres \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.2.1/constraints-3.12.txt
COPY orchestration/dags /opt/airflow/dags
COPY orchestration/airflow_init.py /opt/airflow/airflow_init.py
COPY --chown=airflow:root orchestration/passwords.json /opt/airflow/passwords.json

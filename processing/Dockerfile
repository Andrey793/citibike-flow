FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 DBT_SEND_ANONYMOUS_USAGE_STATS=false
COPY processing/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY feature_schema.py feature_storage.py ./
COPY pipeline ./pipeline
COPY processing ./processing
COPY training ./training
COPY monitoring/__init__.py monitoring/database.py ./monitoring/
ENTRYPOINT ["python", "-m", "pipeline.process"]

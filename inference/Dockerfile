FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 OMP_NUM_THREADS=1
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
COPY inference/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY feature_schema.py training_data.py bike_api.py ./
COPY pipeline ./pipeline
COPY inference ./inference
COPY monitoring/__init__.py monitoring/database.py ./monitoring/
CMD ["python", "-m", "inference.worker"]

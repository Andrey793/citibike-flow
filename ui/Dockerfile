FROM python:3.12-slim
WORKDIR /app

COPY ui/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ui/app.py ui/services.py ui/history.py ./
COPY bike_api.py ./
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501"]

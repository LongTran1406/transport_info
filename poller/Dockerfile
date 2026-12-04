FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bronze_realtime_ingestion.py .

CMD ["python", "-u", "bronze_realtime_ingestion.py"]
FROM python:3.12-slim

WORKDIR /app

COPY requirements-producer.txt .
RUN pip install --no-cache-dir -r requirements-producer.txt

COPY producer/ ./producer/

WORKDIR /app/producer
CMD ["python", "ais_producer.py"]

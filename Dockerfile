FROM python:3.10-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

COPY producer-requirements.txt .
RUN pip install --no-cache-dir -r producer-requirements.txt

COPY patient_producer.py mqtt_kafka_bridge.py alert_api.py archive_writer.py ./

CMD ["python", "patient_producer.py"]

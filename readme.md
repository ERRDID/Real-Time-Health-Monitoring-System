# Real-Time Patient Health Monitoring System

Production-style local pipeline:

```text
IoT sensors -> MQTT/HiveMQ -> MQTT-Kafka bridge -> Kafka -> Flink -> ClickHouse
                                                                |
                                                                +-> critical_alerts -> Alert API -> Grafana
Kafka sensor topics + critical_alerts -> Archive Writer -> MinIO
```

Prometheus scrapes operational metrics from the pipeline and powers the Grafana
`Hospital Pipeline Health` dashboard plus pipeline health alerts.

## Scale Model

- 500 rooms x 2 beds = 1000 beds.
- Each bed emits 6 streams: `temperature`, `heart_rate`, `oxygen_saturation`, `respiratory_rate`, `blood_pressure_systolic`, and `blood_pressure_diastolic`.
- MQTT topics:
  - `hospital/sensors/temperature`
  - `hospital/sensors/heart_rate`
  - `hospital/sensors/oxygen_saturation`
  - `hospital/sensors/respiratory_rate`
  - `hospital/sensors/blood_pressure_systolic`
  - `hospital/sensors/blood_pressure_diastolic`
- Kafka topics:
  - `temperature`
  - `heart_rate`
  - `oxygen_saturation`
  - `respiratory_rate`
  - `blood_pressure_systolic`
  - `blood_pressure_diastolic`
  - `critical_alerts`
- Kafka partition key: `(room_id << 16) | bed_id`, preserving order per bed inside each Kafka topic.

## Run

```bash
docker compose up --build
```

The simulator defaults to `ANOMALY_RATE=0.00002`, making injected anomalies intentionally rare even at the full 6000-events-per-second demo rate. Increase it only when you want a stress-test dashboard.

Services:

- HiveMQ MQTT: `localhost:1883`
- Kafka: `localhost:9092`
- Flink UI: `http://localhost:8081`
- ClickHouse HTTP: `http://localhost:8123`
- MinIO API: `http://localhost:9000`
- MinIO console: `http://localhost:9002` (`minioadmin` / `minioadmin`)
- Prometheus: `http://localhost:9090`
- Kafka exporter: `http://localhost:9308`
- Bridge metrics: `http://localhost:9100/metrics`
- Archive writer metrics: `http://localhost:9200/metrics`
- Grafana: `http://localhost:3000` (`admin` / `admin123`)
- Alert API: `http://localhost:8002/alerts`
- Alert WebSocket stream: `ws://localhost:8002/alerts/ws`

## Security Notes

The compose file defaults to plain MQTT on `1883` so the stack runs locally without certificates. For production, enable `MQTT_TLS_ENABLED=true`, use port `8883`, mount a trusted CA into the producer and bridge containers, and configure HiveMQ TLS plus per-device authentication through HiveMQ security extensions or your enterprise identity provider. Keep each physical sensor on its own MQTT client id and credentials.

## Message Contract

Runtime messages are JSON by default:

```json
{
  "timestamp": "2026-05-16T12:00:00.000Z",
  "room_id": 101,
  "bed_id": 1,
  "patient_id": "P-101-01",
  "sensor_type": "temperature",
  "sensor_value": 37.2
}
```

Schema references are included in `schemas/sensor_event.avsc` and `schemas/sensor_event.proto` for Avro/Protobuf migrations with a schema registry.

## Flink Processing

`flink_job.py` consumes all sensor Kafka topics, validates the event contract, enriches the event with processing metadata, keys by `(room_id, bed_id)`, applies threshold anomaly detection, writes processed events to ClickHouse, and emits real-time anomaly events to Kafka topic `critical_alerts`.

Checkpointing is enabled every 10 seconds and persisted to the `flink-checkpoints` Docker volume.

## MinIO Archive

MinIO is the long-term object archive for replay and backfill workflows. The
`archive-writer` service consumes the Kafka sensor and alert topics and writes
gzip-compressed JSONL batches into the `patient-health-archive` bucket.

Object paths are partitioned by topic and event date:

```text
topic=temperature/year=2026/month=05/day=19/batch-20260519T120000000000Z.jsonl.gz
```

ClickHouse remains the fast query store for dashboards. MinIO keeps the raw
stream history so data can be reprocessed later if the Flink job or ClickHouse
schema changes.

## ClickHouse

Main table:

```sql
CREATE TABLE hospital_sensor_data (
  timestamp DateTime,
  room_id UInt16,
  bed_id UInt8,
  patient_id String,
  sensor_type LowCardinality(String),
  sensor_value Float32,
  anomaly_flag UInt8
) ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (room_id, bed_id, sensor_type, timestamp);
```

## Grafana

ClickHouse-backed dashboards are for patient data:

- per-room/per-bed temperature, heart-rate, oxygen saturation, respiratory-rate, and blood-pressure trends
- historical anomaly count from ClickHouse
- event volume by sensor type
- visible real-time alert table from the Flink alert stream via `alert-api`, not ClickHouse
- dedicated alert wallboard linked from the main dashboard

Prometheus-backed dashboards are for pipeline operations:

- service availability
- HiveMQ MQTT availability probes
- MQTT-to-Kafka bridge throughput and failures
- Kafka consumer lag
- Flink backpressure and checkpoint health
- ClickHouse operational metrics
- Alert API request rate and alert delivery latency

## Prometheus

Prometheus is the operational monitoring layer. It answers: "Is the hospital
monitoring pipeline healthy right now?" ClickHouse answers: "What happened to
this patient or bed over time?"

Prometheus scrape config and alert rules live in:

```text
prometheus/prometheus.yml
prometheus/rules/hospital-iot-alerts.yml
```

The stack exposes:

- `mqtt-kafka-bridge:9100` for bridge counters, failure counts, publish latency, and last-message time
- `archive-writer:9200` for archive upload counts, buffered messages, upload latency, and last-upload time
- `alert-api:8000/metrics` for request rate, alert consumption, buffered alerts, and alert delivery latency
- `kafka-exporter:9308` for Kafka topic and consumer lag metrics
- `flink-jobmanager:9249` and `flink-taskmanager:9249` for Flink runtime metrics
- `clickhouse:9363` for ClickHouse native metrics
- `blackbox-exporter:9115` probes for HiveMQ MQTT and web availability

Useful hospital alerts include bridge disconnection, no patient telemetry,
Kafka lag, critical alert consumer lag, Flink backpressure, ClickHouse rejected
inserts, Alert API outage, high alert delivery latency, and HiveMQ MQTT
unavailability.

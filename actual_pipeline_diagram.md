# Actual Patient Monitoring Pipeline

```mermaid
flowchart LR
  subgraph Sim["Patient telemetry simulator"]
    Producer["patient-producer<br/>500 rooms x 2 beds<br/>6 sensor streams per bed"]
  end

  subgraph MQTT["MQTT layer"]
    HiveMQ["HiveMQ broker<br/>:1883 / :8883"]
    MqttTopics["MQTT topics<br/>hospital/sensors/temperature<br/>hospital/sensors/heart_rate<br/>hospital/sensors/oxygen_saturation<br/>hospital/sensors/respiratory_rate<br/>hospital/sensors/blood_pressure_systolic<br/>hospital/sensors/blood_pressure_diastolic"]
  end

  subgraph Bridge["MQTT to Kafka bridge"]
    Validator["JSON validation<br/>sensor/topic match<br/>partition_key = room_id << 16 | bed_id"]
    BridgeMetrics["Bridge metrics<br/>:9100/metrics"]
  end

  subgraph Kafka["Kafka"]
    SensorTopics["Sensor topics<br/>temperature<br/>heart_rate<br/>oxygen_saturation<br/>respiratory_rate<br/>blood_pressure_systolic<br/>blood_pressure_diastolic<br/>24 partitions each"]
    AlertTopic["critical_alerts<br/>12 partitions"]
  end

  subgraph Flink["Flink stream job"]
    Source["Kafka Sensor Source<br/>group: hospital-flink-monitoring"]
    Detect["ValidateEnrichDetect<br/>contract checks<br/>threshold anomaly detection<br/>severity + reason + processed_at"]
    KeyBy["key_by(room_id:bed_id)<br/>checkpoint every 10s"]
    ClickHouseSink["ClickHouseWriter<br/>batched inserts"]
    AlertSink["AlertKafkaWriter<br/>only anomaly_flag = 1"]
  end

  subgraph Stores["Storage and serving"]
    ClickHouse["ClickHouse<br/>iot_platform.hospital_sensor_data<br/>180 day TTL"]
    MinIO["MinIO archive<br/>patient-health-archive<br/>gzip JSONL by topic/date"]
    AlertAPI["Alert API<br/>/alerts<br/>/critical-alerts<br/>/summary<br/>/metrics"]
    Grafana["Grafana<br/>patient dashboards<br/>alert wallboard<br/>pipeline health"]
  end

  subgraph Ops["Operational monitoring"]
    Prometheus["Prometheus<br/>scrapes pipeline metrics"]
    KafkaExporter["Kafka exporter<br/>:9308"]
    Blackbox["Blackbox exporter<br/>:9115"]
    FlinkMetrics["Flink Prometheus metrics<br/>jobmanager/taskmanager :9249"]
    ClickHouseMetrics["ClickHouse metrics<br/>:9363"]
    ArchiveMetrics["Archive writer metrics<br/>:9200/metrics"]
    AlertMetrics["Alert API metrics<br/>:8000/metrics"]
  end

  Producer -->|JSON telemetry every interval| HiveMQ
  HiveMQ --> MqttTopics
  MqttTopics --> Validator
  Validator -->|valid events, Kafka key per bed| SensorTopics
  Validator -.-> BridgeMetrics

  SensorTopics --> Source
  Source --> Detect --> KeyBy
  KeyBy --> ClickHouseSink --> ClickHouse
  KeyBy -->|anomalies| AlertSink --> AlertTopic

  SensorTopics -->|raw replay/archive| MinIO
  AlertTopic -->|archive| MinIO
  AlertTopic --> AlertAPI
  ClickHouse --> Grafana
  AlertAPI --> Grafana
  Prometheus --> Grafana

  BridgeMetrics --> Prometheus
  KafkaExporter --> Prometheus
  Blackbox --> Prometheus
  FlinkMetrics --> Prometheus
  ClickHouseMetrics --> Prometheus
  ArchiveMetrics --> Prometheus
  AlertMetrics --> Prometheus
```

## Event Shape

```json
{
  "timestamp": "2026-05-16T12:00:00.000Z",
  "room_id": 101,
  "bed_id": 1,
  "patient_id": "P-101-01",
  "sensor_type": "temperature",
  "sensor_value": 37.2,
  "partition_key": 6619137
}
```

## Main Data Paths

- Realtime vitals: `patient_producer.py` -> HiveMQ -> `mqtt_kafka_bridge.py` -> Kafka sensor topics -> `flink_job.py` -> ClickHouse -> Grafana.
- Realtime alerts: Kafka sensor topics -> Flink threshold detection -> `critical_alerts` -> `alert_api.py` -> Grafana.
- Long-term replay archive: `archive_writer.py` consumes sensor and alert Kafka topics -> MinIO gzip JSONL objects.
- Operational health: service metrics/exporters -> Prometheus -> Grafana pipeline health dashboard and alert rules.

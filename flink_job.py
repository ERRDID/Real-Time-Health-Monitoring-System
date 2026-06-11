import json
import os
from datetime import datetime, timezone

from clickhouse_driver import Client
from kafka import KafkaProducer
from pyflink.common import WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.checkpoint_config import CheckpointingMode
from pyflink.datastream.checkpoint_storage import FileSystemCheckpointStorage
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import MapFunction


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "9000"))
CLICKHOUSE_DATABASE = os.getenv("CLICKHOUSE_DATABASE", "iot_platform")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "admin")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "admin123")
CLICKHOUSE_BATCH_SIZE = int(os.getenv("CLICKHOUSE_BATCH_SIZE", "500"))

SOURCE_TOPICS = [
    "temperature",
    "heart_rate",
    "oxygen_saturation",
    "respiratory_rate",
    "blood_pressure_systolic",
    "blood_pressure_diastolic",
]
ALERT_TOPIC = "critical_alerts"
VALID_SENSOR_TYPES = set(SOURCE_TOPICS)


def parse_event_time(value: str) -> datetime:
    normalized = value.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def bed_key(value: str) -> str:
    event = json.loads(value)
    return f"{event['room_id']}:{event['bed_id']}"


class ValidateEnrichDetect(MapFunction):
    def map(self, value: str) -> str | None:
        try:
            event = json.loads(value)
            room_id = int(event["room_id"])
            bed_id = int(event["bed_id"])
            sensor_type = str(event["sensor_type"])
            sensor_value = float(event["sensor_value"])
            event_time = parse_event_time(str(event["timestamp"]))

            if not 1 <= room_id <= 500:
                raise ValueError("room_id out of range")
            if not 1 <= bed_id <= 2:
                raise ValueError("bed_id out of range")
            if sensor_type not in VALID_SENSOR_TYPES:
                raise ValueError("unknown sensor_type")

            anomaly_flag = 0
            severity = "normal"
            reason = None
            if sensor_type == "temperature" and (sensor_value >= 38.0 or sensor_value <= 35.0):
                anomaly_flag = 1
                severity = "critical" if sensor_value >= 39.5 or sensor_value <= 34.5 else "warning"
                reason = "temperature_threshold"
            if sensor_type == "heart_rate" and (sensor_value >= 120.0 or sensor_value <= 50.0):
                anomaly_flag = 1
                severity = "critical" if sensor_value >= 150.0 or sensor_value <= 40.0 else "warning"
                reason = "heart_rate_threshold"
            if sensor_type == "oxygen_saturation" and sensor_value <= 92.0:
                anomaly_flag = 1
                severity = "critical" if sensor_value <= 88.0 else "warning"
                reason = "oxygen_saturation_threshold"
            if sensor_type == "respiratory_rate" and (sensor_value >= 26.0 or sensor_value <= 10.0):
                anomaly_flag = 1
                severity = "critical" if sensor_value >= 32.0 or sensor_value <= 8.0 else "warning"
                reason = "respiratory_rate_threshold"
            if sensor_type == "blood_pressure_systolic" and (sensor_value >= 160.0 or sensor_value <= 90.0):
                anomaly_flag = 1
                severity = "critical" if sensor_value >= 180.0 or sensor_value <= 80.0 else "warning"
                reason = "systolic_pressure_threshold"
            if sensor_type == "blood_pressure_diastolic" and (sensor_value >= 100.0 or sensor_value <= 55.0):
                anomaly_flag = 1
                severity = "critical" if sensor_value >= 115.0 or sensor_value <= 45.0 else "warning"
                reason = "diastolic_pressure_threshold"

            enriched = {
                "timestamp": event_time.isoformat(timespec="seconds").replace("+00:00", "Z"),
                "room_id": room_id,
                "bed_id": bed_id,
                "patient_id": str(event["patient_id"]),
                "sensor_type": sensor_type,
                "sensor_value": sensor_value,
                "anomaly_flag": anomaly_flag,
                "severity": severity,
                "reason": reason,
                "processed_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
            }
            return json.dumps(enriched, separators=(",", ":"))
        except Exception as exc:
            print(f"Rejected event: {exc}; payload={value}")
            return None


class ClickHouseWriter(MapFunction):
    def open(self, runtime_context):
        self.client = Client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            database=CLICKHOUSE_DATABASE,
            user=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
        )
        self.client.execute(
            """
            CREATE TABLE IF NOT EXISTS hospital_sensor_data (
              timestamp DateTime,
              room_id UInt16,
              bed_id UInt8,
              patient_id String,
              sensor_type LowCardinality(String),
              sensor_value Float32,
              anomaly_flag UInt8
            ) ENGINE = MergeTree()
            PARTITION BY toYYYYMMDD(timestamp)
            ORDER BY (room_id, bed_id, sensor_type, timestamp)
            TTL timestamp + INTERVAL 180 DAY
            SETTINGS index_granularity = 8192
            """
        )
        self.batch = []

    def map(self, value: str) -> str:
        event = json.loads(value)
        event_time = parse_event_time(event["timestamp"]).replace(tzinfo=None)
        self.batch.append(
            (
                event_time,
                event["room_id"],
                event["bed_id"],
                event["patient_id"],
                event["sensor_type"],
                event["sensor_value"],
                event["anomaly_flag"],
            )
        )
        if len(self.batch) >= CLICKHOUSE_BATCH_SIZE:
            self.flush()
        return value

    def close(self):
        self.flush()
        self.client.disconnect()

    def flush(self) -> None:
        if not self.batch:
            return
        self.client.execute(
            """
            INSERT INTO hospital_sensor_data
            (timestamp, room_id, bed_id, patient_id, sensor_type, sensor_value, anomaly_flag)
            VALUES
            """,
            self.batch,
        )
        self.batch = []


class AlertKafkaWriter(MapFunction):
    def open(self, runtime_context):
        self.producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BOOTSTRAP],
            value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
            key_serializer=lambda key: key.encode("utf-8"),
            acks="all",
            retries=5,
            linger_ms=10,
        )

    def map(self, value: str) -> str:
        event = json.loads(value)
        key = f"{event['room_id']}:{event['bed_id']}"
        self.producer.send(ALERT_TOPIC, key=key, value=event)
        return value

    def close(self):
        self.producer.flush(timeout=10)
        self.producer.close(timeout=10)


def build_source() -> KafkaSource:
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP)
        .set_topics(*SOURCE_TOPICS)
        .set_group_id("hospital-flink-monitoring")
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(int(os.getenv("FLINK_PARALLELISM", "8")))
    env.enable_checkpointing(10_000)
    checkpoint_config = env.get_checkpoint_config()
    checkpoint_config.set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
    checkpoint_config.set_min_pause_between_checkpoints(5_000)
    checkpoint_config.set_checkpoint_timeout(60_000)
    checkpoint_config.set_tolerable_checkpoint_failure_number(3)
    checkpoint_config.set_checkpoint_storage(FileSystemCheckpointStorage("file:///tmp/flink-checkpoints"))

    raw = env.from_source(build_source(), WatermarkStrategy.no_watermarks(), "Kafka Sensor Source")

    processed = (
        raw.map(ValidateEnrichDetect())
        .name("Validate Enrich Detect")
        .filter(lambda value: value is not None)
        .name("Drop Invalid Events")
        .key_by(bed_key)
    )

    (
        processed.map(ClickHouseWriter())
        .name("ClickHouse Hospital Sensor Sink")
        .filter(lambda value: False)
        .name("Suppress ClickHouse Sink Echo")
        .print()
        .name("ClickHouse Sink Terminal")
    )

    alerts = (
        processed.filter(lambda value: json.loads(value)["anomaly_flag"] == 1)
        .name("Critical Alert Filter")
        .map(AlertKafkaWriter())
        .name("Flink Real-Time Alert Sink")
    )
    alerts.print().name("Alert Audit Log")

    env.execute("Production Hospital IoT Monitoring Pipeline")


if __name__ == "__main__":
    main()

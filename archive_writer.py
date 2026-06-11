import gzip
import io
import json
import os
import signal
import threading
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer
from minio import Minio
from minio.error import S3Error
from prometheus_client import Counter, Gauge, Histogram, start_http_server


KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
KAFKA_GROUP_ID = os.getenv("ARCHIVE_GROUP_ID", "hospital-archive-writer")
ARCHIVE_TOPICS = [
    topic.strip()
    for topic in os.getenv(
        "ARCHIVE_TOPICS",
        "temperature,heart_rate,oxygen_saturation,respiratory_rate,"
        "blood_pressure_systolic,blood_pressure_diastolic,critical_alerts",
    ).split(",")
    if topic.strip()
]

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "patient-health-archive")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"

BATCH_SIZE = int(os.getenv("ARCHIVE_BATCH_SIZE", "1000"))
FLUSH_INTERVAL_SECONDS = float(os.getenv("ARCHIVE_FLUSH_INTERVAL_SECONDS", "10"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "9200"))

MESSAGES_ARCHIVED = Counter(
    "archive_messages_archived_total",
    "Kafka messages written to the object archive.",
    ["topic"],
)
ARCHIVE_UPLOADS = Counter(
    "archive_uploads_total",
    "Archive objects uploaded to MinIO.",
    ["topic"],
)
ARCHIVE_FAILURES = Counter(
    "archive_failures_total",
    "Archive writer failures.",
    ["reason"],
)
UPLOAD_LATENCY = Histogram(
    "archive_upload_latency_seconds",
    "Time spent uploading one archive batch to MinIO.",
    ["topic"],
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5),
)
BUFFERED_MESSAGES = Gauge(
    "archive_buffered_messages",
    "Messages currently buffered before archive upload.",
    ["topic"],
)
LAST_UPLOAD_TIMESTAMP = Gauge(
    "archive_last_upload_timestamp_seconds",
    "Unix timestamp of the latest successful archive upload.",
    ["topic"],
)

stop_event = threading.Event()


def request_shutdown(signum, frame) -> None:
    stop_event.set()


def create_minio_client() -> Minio:
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE,
    )
    while not stop_event.is_set():
        try:
            if not client.bucket_exists(MINIO_BUCKET):
                client.make_bucket(MINIO_BUCKET)
            return client
        except S3Error as exc:
            ARCHIVE_FAILURES.labels(reason="minio_unavailable").inc()
            print(f"Waiting for MinIO {MINIO_ENDPOINT}: {exc}")
            time.sleep(5)
    raise RuntimeError("Archive writer stopped before MinIO became available")


def create_consumer() -> KafkaConsumer:
    while not stop_event.is_set():
        try:
            return KafkaConsumer(
                *ARCHIVE_TOPICS,
                bootstrap_servers=[KAFKA_SERVER],
                group_id=KAFKA_GROUP_ID,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                value_deserializer=lambda value: json.loads(value.decode("utf-8")),
            )
        except Exception as exc:
            ARCHIVE_FAILURES.labels(reason="kafka_unavailable").inc()
            print(f"Waiting for Kafka {KAFKA_SERVER}: {exc}")
            time.sleep(5)
    raise RuntimeError("Archive writer stopped before Kafka became available")


def object_name(topic: str, first_event: dict) -> str:
    timestamp = first_event.get("timestamp")
    try:
        event_time = datetime.fromisoformat(timestamp.replace("Z", "+00:00")) if timestamp else datetime.now(timezone.utc)
    except ValueError:
        event_time = datetime.now(timezone.utc)
    uploaded_at = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return (
        f"topic={topic}/year={event_time:%Y}/month={event_time:%m}/day={event_time:%d}/"
        f"batch-{uploaded_at}.jsonl.gz"
    )


def flush_topic(client: Minio, topic: str, messages: list[dict]) -> None:
    if not messages:
        return

    started_at = time.time()
    payload = "\n".join(json.dumps(message, separators=(",", ":")) for message in messages).encode("utf-8")
    compressed = gzip.compress(payload)
    data = io.BytesIO(compressed)
    name = object_name(topic, messages[0])

    client.put_object(
        MINIO_BUCKET,
        name,
        data,
        length=len(compressed),
        content_type="application/jsonl",
        metadata={"Content-Encoding": "gzip", "Kafka-Topic": topic},
    )
    MESSAGES_ARCHIVED.labels(topic=topic).inc(len(messages))
    ARCHIVE_UPLOADS.labels(topic=topic).inc()
    UPLOAD_LATENCY.labels(topic=topic).observe(time.time() - started_at)
    LAST_UPLOAD_TIMESTAMP.labels(topic=topic).set(time.time())
    BUFFERED_MESSAGES.labels(topic=topic).set(0)
    print(f"Archived {len(messages)} messages from {topic} to s3://{MINIO_BUCKET}/{name}")


def flush_all(client: Minio, buffers: dict[str, list[dict]]) -> None:
    for topic, messages in list(buffers.items()):
        flush_topic(client, topic, messages)
        messages.clear()


def main() -> None:
    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)
    start_http_server(METRICS_PORT)

    minio_client = create_minio_client()
    consumer = create_consumer()
    buffers = {topic: [] for topic in ARCHIVE_TOPICS}
    last_flush = time.time()
    print(f"Archive writer consuming {', '.join(ARCHIVE_TOPICS)} into MinIO bucket {MINIO_BUCKET}")

    try:
        while not stop_event.is_set():
            records = consumer.poll(timeout_ms=1000)
            for messages in records.values():
                for message in messages:
                    topic = message.topic
                    archived_message = {
                        "archive_ingested_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                        "kafka_topic": topic,
                        "kafka_partition": message.partition,
                        "kafka_offset": message.offset,
                        "payload": message.value,
                    }
                    buffers.setdefault(topic, []).append(archived_message)
                    BUFFERED_MESSAGES.labels(topic=topic).set(len(buffers[topic]))

                    if len(buffers[topic]) >= BATCH_SIZE:
                        flush_topic(minio_client, topic, buffers[topic])
                        buffers[topic].clear()
                        consumer.commit()

            if time.time() - last_flush >= FLUSH_INTERVAL_SECONDS:
                flush_all(minio_client, buffers)
                consumer.commit()
                last_flush = time.time()
    finally:
        flush_all(minio_client, buffers)
        consumer.commit()
        consumer.close()


if __name__ == "__main__":
    main()

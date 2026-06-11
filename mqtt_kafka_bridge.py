import json
import os
import signal
import ssl
import threading
import time
from typing import Iterable

import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from prometheus_client import Counter, Gauge, Histogram, start_http_server


MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_QOS = int(os.getenv("MQTT_QOS", "1"))
MQTT_TLS_ENABLED = os.getenv("MQTT_TLS_ENABLED", "false").lower() == "true"
MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")
MQTT_CA_CERT = os.getenv("MQTT_CA_CERT")
MQTT_CLIENT_ID = os.getenv("MQTT_CLIENT_ID", "mqtt-kafka-bridge")

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
KAFKA_ACKS = os.getenv("KAFKA_ACKS", "all")
METRICS_PORT = int(os.getenv("METRICS_PORT", "9100"))

MQTT_TOPIC_TO_KAFKA_TOPIC = {
    "hospital/sensors/temperature": "temperature",
    "hospital/sensors/heart_rate": "heart_rate",
    "hospital/sensors/oxygen_saturation": "oxygen_saturation",
    "hospital/sensors/respiratory_rate": "respiratory_rate",
    "hospital/sensors/blood_pressure_systolic": "blood_pressure_systolic",
    "hospital/sensors/blood_pressure_diastolic": "blood_pressure_diastolic",
}

MESSAGES_RECEIVED = Counter(
    "bridge_mqtt_messages_received_total",
    "MQTT messages received by the hospital MQTT-to-Kafka bridge.",
    ["mqtt_topic", "sensor_type"],
)
MESSAGES_PRODUCED = Counter(
    "bridge_kafka_messages_produced_total",
    "Sensor messages successfully acknowledged by Kafka.",
    ["kafka_topic", "sensor_type"],
)
MESSAGES_FAILED = Counter(
    "bridge_messages_failed_total",
    "Messages the bridge failed to validate or publish.",
    ["reason"],
)
PUBLISH_LATENCY = Histogram(
    "bridge_publish_latency_seconds",
    "Time from MQTT receive to Kafka acknowledgement.",
    ["kafka_topic"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5),
)
MQTT_CONNECTED = Gauge("bridge_connected_to_mqtt", "1 when the bridge is connected to HiveMQ.")
KAFKA_CONNECTED = Gauge("bridge_connected_to_kafka", "1 when the bridge can publish to Kafka.")
LAST_MESSAGE_TIMESTAMP = Gauge(
    "bridge_last_message_timestamp_seconds",
    "Unix timestamp of the latest MQTT sensor message seen by the bridge.",
)


def bed_partition_key(room_id: int, bed_id: int) -> int:
    return (room_id << 16) | bed_id


def kafka_partitioner(key_bytes: bytes, all_partitions: Iterable[int], available_partitions: Iterable[int]) -> int:
    partitions = list(available_partitions or all_partitions)
    key = int.from_bytes(key_bytes, byteorder="big", signed=False)
    return partitions[key % len(partitions)]


producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    key_serializer=lambda key: int(key).to_bytes(4, byteorder="big", signed=False),
    value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
    acks=KAFKA_ACKS,
    retries=10,
    linger_ms=20,
    partitioner=kafka_partitioner,
)

stop_event = threading.Event()


def validate_event(event: dict, mqtt_topic: str) -> tuple[int, dict]:
    kafka_topic = MQTT_TOPIC_TO_KAFKA_TOPIC[mqtt_topic]
    sensor_type = event.get("sensor_type")
    valid_sensor_types = set(MQTT_TOPIC_TO_KAFKA_TOPIC.values())
    if sensor_type not in valid_sensor_types:
        raise ValueError(f"invalid sensor_type={sensor_type}")
    if kafka_topic != sensor_type:
        raise ValueError(f"sensor_type={sensor_type} does not match MQTT topic {mqtt_topic}")

    room_id = int(event["room_id"])
    bed_id = int(event["bed_id"])
    event["room_id"] = room_id
    event["bed_id"] = bed_id
    event["sensor_value"] = float(event["sensor_value"])
    event["partition_key"] = bed_partition_key(room_id, bed_id)
    return event["partition_key"], event


def on_connect(client: mqtt.Client, userdata, flags, reason_code, properties=None) -> None:
    if reason_code != 0:
        MQTT_CONNECTED.set(0)
        print(f"MQTT connection failed: {reason_code}")
        return

    MQTT_CONNECTED.set(1)
    subscriptions = [(topic, MQTT_QOS) for topic in MQTT_TOPIC_TO_KAFKA_TOPIC]
    client.subscribe(subscriptions)
    print(f"Subscribed to MQTT topics: {', '.join(MQTT_TOPIC_TO_KAFKA_TOPIC)}")


def on_disconnect(client: mqtt.Client, userdata, reason_code, properties=None) -> None:
    MQTT_CONNECTED.set(0)


def on_kafka_success(started_at: float, kafka_topic: str, sensor_type: str, _metadata) -> None:
    KAFKA_CONNECTED.set(1)
    MESSAGES_PRODUCED.labels(kafka_topic=kafka_topic, sensor_type=sensor_type).inc()
    PUBLISH_LATENCY.labels(kafka_topic=kafka_topic).observe(time.time() - started_at)


def on_kafka_error(exc: Exception, kafka_topic: str) -> None:
    KAFKA_CONNECTED.set(0)
    MESSAGES_FAILED.labels(reason="kafka_publish_failed").inc()
    print(f"Bridge failed to publish to Kafka topic {kafka_topic}: {exc}")


def on_message(client: mqtt.Client, userdata, message: mqtt.MQTTMessage) -> None:
    mqtt_topic = message.topic
    payload = message.payload.decode("utf-8", errors="replace")
    LAST_MESSAGE_TIMESTAMP.set(time.time())

    try:
        event = json.loads(payload)
        partition_key, validated = validate_event(event, mqtt_topic)
        kafka_topic = MQTT_TOPIC_TO_KAFKA_TOPIC[mqtt_topic]
        sensor_type = validated["sensor_type"]
        MESSAGES_RECEIVED.labels(mqtt_topic=mqtt_topic, sensor_type=sensor_type).inc()
        future = producer.send(kafka_topic, key=partition_key, value=validated)
        future.add_callback(on_kafka_success, time.time(), kafka_topic, sensor_type)
        future.add_errback(on_kafka_error, kafka_topic)
    except Exception as exc:
        MESSAGES_FAILED.labels(reason=type(exc).__name__).inc()
        print(f"Bridge rejected message on {mqtt_topic}: {exc}")


def create_mqtt_client() -> mqtt.Client:
    client = mqtt.Client(client_id=MQTT_CLIENT_ID, clean_session=False)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    if MQTT_USERNAME:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

    if MQTT_TLS_ENABLED:
        client.tls_set(
            ca_certs=MQTT_CA_CERT,
            cert_reqs=ssl.CERT_REQUIRED,
            tls_version=ssl.PROTOCOL_TLS_CLIENT,
        )
        client.tls_insecure_set(False)

    return client


def request_shutdown(signum, frame) -> None:
    stop_event.set()


def main() -> None:
    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)
    start_http_server(METRICS_PORT)

    client = create_mqtt_client()
    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            break
        except OSError as exc:
            print(f"Waiting for MQTT broker {MQTT_HOST}:{MQTT_PORT}: {exc}")
            time.sleep(5)
    client.loop_start()
    print(f"MQTT to Kafka bridge connected to MQTT {MQTT_HOST}:{MQTT_PORT} and Kafka {KAFKA_SERVER}")

    stop_event.wait()
    print("Stopping MQTT to Kafka bridge...")
    client.loop_stop()
    client.disconnect()
    producer.flush(timeout=10)
    producer.close(timeout=10)


if __name__ == "__main__":
    main()

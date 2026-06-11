import json
import os
import random
import ssl
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from prometheus_client import Counter, Gauge, start_http_server


MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_QOS = int(os.getenv("MQTT_QOS", "1"))
MQTT_TLS_ENABLED = os.getenv("MQTT_TLS_ENABLED", "false").lower() == "true"
MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")
MQTT_CA_CERT = os.getenv("MQTT_CA_CERT")
MQTT_CLIENT_ID = os.getenv("MQTT_CLIENT_ID", "hospital-bed-simulator")

ROOM_COUNT = int(os.getenv("ROOM_COUNT", "500"))
BEDS_PER_ROOM = int(os.getenv("BEDS_PER_ROOM", "2"))
PUSH_INTERVAL_SECONDS = float(os.getenv("PUSH_INTERVAL_SECONDS", "1"))
ANOMALY_RATE = float(os.getenv("ANOMALY_RATE", "0.00002"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "9400"))

MESSAGES_PUBLISHED = Counter(
    "producer_mqtt_messages_published_total",
    "MQTT telemetry messages published by the patient producer.",
    ["sensor_type"],
)
MESSAGES_FAILED = Counter(
    "producer_mqtt_messages_failed_total",
    "MQTT telemetry messages the patient producer failed to publish.",
    ["sensor_type"],
)
MQTT_CONNECTED = Gauge("producer_connected_to_mqtt", "1 when the patient producer is connected to HiveMQ.")
LAST_PUBLISH_TIMESTAMP = Gauge(
    "producer_last_publish_timestamp_seconds",
    "Unix timestamp of the latest successful patient telemetry publish.",
)

TOPICS = {
    "temperature": "hospital/sensors/temperature",
    "heart_rate": "hospital/sensors/heart_rate",
    "oxygen_saturation": "hospital/sensors/oxygen_saturation",
    "respiratory_rate": "hospital/sensors/respiratory_rate",
    "blood_pressure_systolic": "hospital/sensors/blood_pressure_systolic",
    "blood_pressure_diastolic": "hospital/sensors/blood_pressure_diastolic",
}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def patient_id_for(room_id: int, bed_id: int) -> str:
    return f"P-{room_id:03d}-{bed_id:02d}"


def partition_key(room_id: int, bed_id: int) -> int:
    return (room_id << 16) | bed_id


def sensor_value(sensor_type: str) -> float:
    if sensor_type == "temperature":
        value = random.normalvariate(37.0, 0.18)
        if random.random() < ANOMALY_RATE:
            value = random.choice([random.uniform(38.5, 41.0), random.uniform(34.0, 35.0)])
        return round(value, 2)

    if sensor_type == "heart_rate":
        value = random.normalvariate(78.0, 6.0)
        if random.random() < ANOMALY_RATE:
            value = random.choice([random.uniform(35.0, 48.0), random.uniform(125.0, 190.0)])
        return round(value, 1)

    if sensor_type == "oxygen_saturation":
        value = random.normalvariate(97.0, 1.0)
        if random.random() < ANOMALY_RATE:
            value = random.uniform(82.0, 90.0)
        return round(max(70.0, min(100.0, value)), 1)

    if sensor_type == "respiratory_rate":
        value = random.normalvariate(16.0, 2.0)
        if random.random() < ANOMALY_RATE:
            value = random.choice([random.uniform(6.0, 9.0), random.uniform(28.0, 40.0)])
        return round(value, 1)

    if sensor_type == "blood_pressure_systolic":
        value = random.normalvariate(118.0, 8.0)
        if random.random() < ANOMALY_RATE:
            value = random.choice([random.uniform(75.0, 88.0), random.uniform(165.0, 210.0)])
        return round(value, 1)

    if sensor_type == "blood_pressure_diastolic":
        value = random.normalvariate(76.0, 6.0)
        if random.random() < ANOMALY_RATE:
            value = random.choice([random.uniform(42.0, 50.0), random.uniform(105.0, 125.0)])
        return round(value, 1)

    raise ValueError(f"unknown sensor_type={sensor_type}")


def build_event(room_id: int, bed_id: int, sensor_type: str) -> dict:
    return {
        "timestamp": utc_now_iso(),
        "room_id": room_id,
        "bed_id": bed_id,
        "patient_id": patient_id_for(room_id, bed_id),
        "sensor_type": sensor_type,
        "sensor_value": sensor_value(sensor_type),
        "partition_key": partition_key(room_id, bed_id),
    }


def create_mqtt_client() -> mqtt.Client:
    client = mqtt.Client(client_id=MQTT_CLIENT_ID, clean_session=False)

    def on_connect(_client, _userdata, _flags, rc):
        MQTT_CONNECTED.set(1 if rc == 0 else 0)
        if rc != 0:
            print(f"MQTT producer connection failed: rc={rc}")

    def on_disconnect(_client, _userdata, _rc):
        MQTT_CONNECTED.set(0)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect

    if MQTT_USERNAME:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

    if MQTT_TLS_ENABLED:
        client.tls_set(
            ca_certs=MQTT_CA_CERT,
            cert_reqs=ssl.CERT_REQUIRED,
            tls_version=ssl.PROTOCOL_TLS_CLIENT,
        )
        client.tls_insecure_set(False)

    client.reconnect_delay_set(min_delay=1, max_delay=30)
    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            break
        except OSError as exc:
            print(f"Waiting for MQTT broker {MQTT_HOST}:{MQTT_PORT}: {exc}")
            time.sleep(5)
    client.loop_start()
    return client


def main() -> None:
    start_http_server(METRICS_PORT)
    client = create_mqtt_client()
    total_beds = ROOM_COUNT * BEDS_PER_ROOM
    print(
        f"Publishing MQTT telemetry for {ROOM_COUNT} rooms, {total_beds} beds, "
        f"{total_beds * len(TOPICS)} sensor streams; metrics on :{METRICS_PORT}"
    )

    try:
        while True:
            sent = 0
            publish_results = []
            successful_by_sensor = {sensor_type: 0 for sensor_type in TOPICS}
            failed_by_sensor = {sensor_type: 0 for sensor_type in TOPICS}
            started = time.time()
            for room_id in range(1, ROOM_COUNT + 1):
                for bed_id in range(1, BEDS_PER_ROOM + 1):
                    for sensor_type, topic in TOPICS.items():
                        event = build_event(room_id, bed_id, sensor_type)
                        result = client.publish(topic, json.dumps(event), qos=MQTT_QOS)
                        publish_results.append((result, sensor_type, room_id, bed_id))
                        sent += 1

            for result, sensor_type, room_id, bed_id in publish_results:
                result.wait_for_publish(timeout=5)
                if result.rc != mqtt.MQTT_ERR_SUCCESS:
                    failed_by_sensor[sensor_type] += 1
                    print(f"Failed to publish {sensor_type} for room {room_id} bed {bed_id}: rc={result.rc}")
                else:
                    successful_by_sensor[sensor_type] += 1

            successful_total = sum(successful_by_sensor.values())
            for sensor_type, count in successful_by_sensor.items():
                if count:
                    MESSAGES_PUBLISHED.labels(sensor_type=sensor_type).inc(count)
            for sensor_type, count in failed_by_sensor.items():
                if count:
                    MESSAGES_FAILED.labels(sensor_type=sensor_type).inc(count)
            if successful_total:
                LAST_PUBLISH_TIMESTAMP.set(time.time())

            elapsed = time.time() - started
            print(f"Published {sent} MQTT events in {elapsed:.2f}s")
            time.sleep(max(0.0, PUSH_INTERVAL_SECONDS - elapsed))
    except KeyboardInterrupt:
        print("Stopping MQTT producer...")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()

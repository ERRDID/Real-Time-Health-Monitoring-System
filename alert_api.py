import asyncio
import json
import os
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Deque

from fastapi import FastAPI, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaConsumer
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest


KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
ALERT_TOPIC = os.getenv("ALERT_TOPIC", "critical_alerts")
ALERT_BUFFER_SIZE = int(os.getenv("ALERT_BUFFER_SIZE", "200"))

app = FastAPI(title="Hospital Flink Alert API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)
alerts: Deque[dict] = deque(maxlen=ALERT_BUFFER_SIZE)
active_websockets: set[WebSocket] = set()
websocket_lock = threading.Lock()
main_event_loop: asyncio.AbstractEventLoop | None = None

HTTP_REQUESTS = Counter(
    "alert_api_requests_total",
    "HTTP requests handled by the hospital alert API.",
    ["method", "path", "status"],
)
HTTP_REQUEST_DURATION = Histogram(
    "alert_api_request_duration_seconds",
    "Alert API request latency.",
    ["method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5),
)
ALERTS_CONSUMED = Counter(
    "alert_api_alerts_consumed_total",
    "Critical or warning alerts consumed from Kafka.",
    ["severity", "sensor_type"],
)
ALERT_DELIVERY_LATENCY = Histogram(
    "alert_api_alert_delivery_latency_seconds",
    "Time from patient sensor event timestamp to Alert API consumption.",
    ["severity"],
    buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60),
)
BUFFERED_ALERTS = Gauge("alert_api_buffered_alerts", "Alerts currently buffered in memory.")
KAFKA_CONNECTED = Gauge("alert_api_kafka_connected", "1 when the Alert API Kafka consumer is connected.")
LATEST_ALERT_TIMESTAMP = Gauge(
    "alert_api_latest_alert_timestamp_seconds",
    "Unix timestamp of the latest alert consumed by the Alert API.",
)
WEBSOCKET_CLIENTS = Gauge(
    "alert_api_websocket_clients",
    "Flutter or web clients currently connected to the real-time alert stream.",
)


def parse_alert_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def format_alert_time(value: str | None) -> str | None:
    if not value:
        return None
    try:
        return parse_alert_time(value).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return value


def display_alert(alert: dict) -> dict:
    return {
        **alert,
        "time": format_alert_time(alert.get("timestamp")),
    }


async def broadcast_alert(alert: dict) -> None:
    payload = {"type": "alert", **display_alert(alert)}
    with websocket_lock:
        clients = list(active_websockets)

    stale_clients = []
    for websocket in clients:
        try:
            await websocket.send_json(payload)
        except Exception:
            stale_clients.append(websocket)

    if stale_clients:
        with websocket_lock:
            for websocket in stale_clients:
                active_websockets.discard(websocket)
            WEBSOCKET_CLIENTS.set(len(active_websockets))


def schedule_alert_broadcast(alert: dict) -> None:
    if main_event_loop and main_event_loop.is_running():
        asyncio.run_coroutine_threadsafe(broadcast_alert(alert), main_event_loop)


@app.middleware("http")
async def record_request_metrics(request: Request, call_next):
    started = time.time()
    response = await call_next(request)
    path = request.url.path
    HTTP_REQUESTS.labels(request.method, path, str(response.status_code)).inc()
    HTTP_REQUEST_DURATION.labels(request.method, path).observe(time.time() - started)
    return response


def recent_window(seconds: int = 60) -> list[dict]:
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=seconds)
    recent = []
    for alert in alerts:
        try:
            if parse_alert_time(alert["timestamp"]) >= cutoff:
                recent.append(alert)
        except Exception:
            continue
    return recent


def consume_alerts() -> None:
    while True:
        try:
            consumer = KafkaConsumer(
                ALERT_TOPIC,
                bootstrap_servers=[KAFKA_SERVER],
                group_id="grafana-alert-api",
                auto_offset_reset="latest",
                enable_auto_commit=True,
                value_deserializer=lambda value: json.loads(value.decode("utf-8")),
            )
            KAFKA_CONNECTED.set(1)
            for message in consumer:
                alert = message.value
                alerts.appendleft(alert)
                schedule_alert_broadcast(alert)
                BUFFERED_ALERTS.set(len(alerts))
                severity = str(alert.get("severity", "unknown"))
                sensor_type = str(alert.get("sensor_type", "unknown"))
                ALERTS_CONSUMED.labels(severity=severity, sensor_type=sensor_type).inc()
                try:
                    event_time = parse_alert_time(alert["timestamp"])
                    LATEST_ALERT_TIMESTAMP.set(event_time.timestamp())
                    ALERT_DELIVERY_LATENCY.labels(severity=severity).observe(
                        max(0.0, datetime.now(timezone.utc).timestamp() - event_time.timestamp())
                    )
                except Exception:
                    continue
        except Exception as exc:
            KAFKA_CONNECTED.set(0)
            print(f"Alert consumer disconnected: {exc}")
            time.sleep(5)


@app.on_event("startup")
async def start_consumer() -> None:
    global main_event_loop
    main_event_loop = asyncio.get_running_loop()
    thread = threading.Thread(target=consume_alerts, daemon=True)
    thread.start()


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "buffered_alerts": len(alerts)}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/alerts")
def recent_alerts() -> list[dict]:
    return [display_alert(alert) for alert in alerts]


@app.get("/critical-alerts")
def recent_critical_alerts() -> list[dict]:
    return [display_alert(alert) for alert in alerts if alert.get("severity") == "critical"]


@app.websocket("/alerts/ws")
async def stream_alerts(websocket: WebSocket) -> None:
    await websocket.accept()
    with websocket_lock:
        active_websockets.add(websocket)
        WEBSOCKET_CLIENTS.set(len(active_websockets))

    try:
        await websocket.send_json(
            {
                "type": "connected",
                "message": "Connected to hospital alert stream",
                "buffered_alerts": len(alerts),
            }
        )
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        with websocket_lock:
            active_websockets.discard(websocket)
            WEBSOCKET_CLIENTS.set(len(active_websockets))


@app.get("/summary")
def alert_summary() -> dict:
    recent = recent_window(60)
    critical_count = sum(1 for alert in recent if alert.get("severity") == "critical")
    warning_count = sum(1 for alert in recent if alert.get("severity") == "warning")
    if critical_count:
        status = "Critical"
        status_score = 2
    elif warning_count:
        status = "Warning"
        status_score = 1
    else:
        status = "Normal"
        status_score = 0

    latest = alerts[0] if alerts else {}
    return {
        "status": status,
        "status_score": status_score,
        "critical_count": critical_count,
        "warning_count": warning_count,
        "recent_alert_count": len(recent),
        "latest_room_id": latest.get("room_id"),
        "latest_bed_id": latest.get("bed_id"),
        "latest_sensor_type": latest.get("sensor_type"),
        "latest_sensor_value": latest.get("sensor_value"),
        "latest_timestamp": format_alert_time(latest.get("timestamp")),
    }

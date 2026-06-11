import os
from datetime import datetime
from typing import Any, Literal

import clickhouse_connect
from clickhouse_connect.driver.exceptions import ClickHouseError
from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, EmailStr


CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_DATABASE = os.getenv("CLICKHOUSE_DATABASE", "iot_platform")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "admin")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "admin123")
TABLE_NAME = "iot_platform.hospital_sensor_data"

SensorType = Literal[
    "temperature",
    "heart_rate",
    "oxygen_saturation",
    "respiratory_rate",
    "blood_pressure_systolic",
    "blood_pressure_diastolic",
]

SENSOR_UNITS = {
    "temperature": "C",
    "heart_rate": "bpm",
    "oxygen_saturation": "%",
    "respiratory_rate": "breaths/min",
    "blood_pressure_systolic": "mmHg",
    "blood_pressure_diastolic": "mmHg",
}

app = FastAPI(title="Hospital IoT Monitoring API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

users = []


class RegisterRequest(BaseModel):
    name: str
    email: EmailStr
    password: str


class LoginRequest(BaseModel):
    email: EmailStr
    password: str


def get_client():
    try:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
            database=CLICKHOUSE_DATABASE,
        )
    except ClickHouseError as exc:
        raise HTTPException(status_code=503, detail=f"ClickHouse unavailable: {exc}") from exc
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"ClickHouse unavailable: {exc}") from exc

    try:
        yield client
    finally:
        client.close()


def format_timestamp(value: Any) -> str:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return str(value)


def query_rows(client, sql: str, parameters: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    try:
        result = client.query(sql, parameters=parameters or {})
    except ClickHouseError as exc:
        raise HTTPException(status_code=503, detail=f"ClickHouse query failed: {exc}") from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Unexpected server error: {exc}") from exc

    columns = result.column_names
    return [dict(zip(columns, row)) for row in result.result_rows]


@app.post("/register")
def register(request: RegisterRequest):
    for user in users:
        if user["email"] == request.email:
            return JSONResponse(
                status_code=400,
                content={"message": "Email already registered"},
            )

    user = {
        "id": len(users) + 1,
        "name": request.name,
        "email": request.email,
        "password": request.password,
    }
    users.append(user)

    return {"message": "User registered successfully"}


@app.post("/login")
def login(request: LoginRequest):
    for user in users:
        if user["email"] == request.email and user["password"] == request.password:
            return {
                "message": "Login successful",
                "user": {
                    "id": user["id"],
                    "name": user["name"],
                    "email": user["email"],
                },
            }

    return JSONResponse(
        status_code=401,
        content={"message": "Invalid email or password"},
    )


@app.get("/floors")
def get_floors(client=Depends(get_client)):
    rows = query_rows(
        client,
        f"""
        SELECT
          intDiv(room_id - 1, 100) + 1 AS floor_id,
          countDistinct(room_id) AS room_count,
          sum(anomaly_flag) AS alert_count
        FROM {TABLE_NAME}
        GROUP BY floor_id
        ORDER BY floor_id
        """,
    )

    return [
        {
            "floor_id": int(row["floor_id"]),
            "room_count": int(row["room_count"]),
            "alert_count": int(row["alert_count"]),
        }
        for row in rows
    ]


@app.get("/floors/{floor_id}/rooms")
def get_rooms_by_floor(floor_id: int, client=Depends(get_client)):
    rows = query_rows(
        client,
        f"""
        SELECT
          room_id,
          countDistinct(bed_id) AS bed_count,
          max(anomaly_flag) AS has_alert
        FROM {TABLE_NAME}
        WHERE intDiv(room_id - 1, 100) + 1 = {{floor_id:UInt16}}
        GROUP BY room_id
        ORDER BY room_id
        """,
        {"floor_id": floor_id},
    )

    return [
        {
            "room_id": int(row["room_id"]),
            "bed_count": int(row["bed_count"]),
            "has_alert": bool(row["has_alert"]),
        }
        for row in rows
    ]


@app.get("/rooms/{room_id}/beds")
def get_beds_by_room(room_id: int, client=Depends(get_client)):
    rows = query_rows(
        client,
        f"""
        SELECT
          room_id,
          bed_id,
          argMax(patient_id, timestamp) AS patient_id,
          max(anomaly_flag) AS has_alert
        FROM {TABLE_NAME}
        WHERE room_id = {{room_id:UInt16}}
        GROUP BY room_id, bed_id
        ORDER BY bed_id
        """,
        {"room_id": room_id},
    )

    return [
        {
            "room_id": int(row["room_id"]),
            "bed_id": int(row["bed_id"]),
            "patient_id": row["patient_id"],
            "has_alert": bool(row["has_alert"]),
        }
        for row in rows
    ]


@app.get("/beds/{room_id}/{bed_id}/latest-vitals")
def get_latest_vitals(room_id: int, bed_id: int, client=Depends(get_client)):
    rows = query_rows(
        client,
        f"""
        SELECT
          sensor_type,
          argMax(sensor_value, timestamp) AS value,
          max(timestamp) AS latest_timestamp,
          argMax(anomaly_flag, timestamp) AS anomaly_flag,
          argMax(patient_id, timestamp) AS patient_id
        FROM {TABLE_NAME}
        WHERE room_id = {{room_id:UInt16}}
          AND bed_id = {{bed_id:UInt8}}
        GROUP BY sensor_type
        ORDER BY sensor_type
        """,
        {"room_id": room_id, "bed_id": bed_id},
    )

    patient_id = rows[0]["patient_id"] if rows else None
    return {
        "room_id": room_id,
        "bed_id": bed_id,
        "patient_id": patient_id,
        "vitals": [
            {
                "sensor_type": row["sensor_type"],
                "value": float(row["value"]),
                "unit": SENSOR_UNITS.get(row["sensor_type"], ""),
                "timestamp": format_timestamp(row["latest_timestamp"]),
                "anomaly": bool(row["anomaly_flag"]),
            }
            for row in rows
        ],
    }


@app.get("/beds/{room_id}/{bed_id}/vitals-history")
def get_vitals_history(
    room_id: int,
    bed_id: int,
    sensor_type: SensorType,
    minutes: int = Query(60, ge=1, le=1440),
    client=Depends(get_client),
):
    rows = query_rows(
        client,
        f"""
        SELECT timestamp, sensor_value
        FROM {TABLE_NAME}
        WHERE room_id = {{room_id:UInt16}}
          AND bed_id = {{bed_id:UInt8}}
          AND sensor_type = {{sensor_type:String}}
          AND timestamp >= now() - toIntervalMinute({{minutes:UInt32}})
        ORDER BY timestamp
        """,
        {
            "room_id": room_id,
            "bed_id": bed_id,
            "sensor_type": sensor_type,
            "minutes": minutes,
        },
    )

    return {
        "sensor_type": sensor_type,
        "unit": SENSOR_UNITS.get(sensor_type, ""),
        "points": [
            {
                "timestamp": format_timestamp(row["timestamp"]),
                "value": float(row["sensor_value"]),
            }
            for row in rows
        ],
    }


@app.get("/alerts/critical")
def get_critical_alerts(client=Depends(get_client)):
    rows = query_rows(
        client,
        f"""
        SELECT
          timestamp,
          room_id,
          bed_id,
          patient_id,
          sensor_type,
          sensor_value
        FROM {TABLE_NAME}
        WHERE anomaly_flag = 1
        ORDER BY timestamp DESC
        LIMIT 50
        """,
    )

    return [
        {
            "timestamp": format_timestamp(row["timestamp"]),
            "room_id": int(row["room_id"]),
            "bed_id": int(row["bed_id"]),
            "patient_id": row["patient_id"],
            "sensor_type": row["sensor_type"],
            "value": float(row["sensor_value"]),
            "unit": SENSOR_UNITS.get(row["sensor_type"], ""),
            "status": "critical",
        }
        for row in rows
    ]

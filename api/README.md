# Hospital IoT Monitoring API

Simple FastAPI backend for the Flutter demo app.

It reads sensor data from ClickHouse table:

```text
iot_platform.hospital_sensor_data
```

## Run Alone

From the `api` folder:

```powershell
python -m pip install -r requirements.txt
python -m uvicorn main:app --reload
```

Default local URL:

```text
http://127.0.0.1:8000
```

## Run With Docker Compose

From the project root:

```powershell
docker-compose up --build patient-data-api
```

Compose URL:

```text
http://127.0.0.1:8000
```

## Endpoints

```http
POST /register
POST /login
GET /floors
GET /floors/{floor_id}/rooms
GET /rooms/{room_id}/beds
GET /beds/{room_id}/{bed_id}/latest-vitals
GET /beds/{room_id}/{bed_id}/vitals-history?sensor_type=temperature&minutes=60
GET /alerts/critical
```

Auth examples:

```http
POST http://127.0.0.1:8000/register
Content-Type: application/json

{
  "name": "Amina",
  "email": "amina@test.com",
  "password": "123456"
}
```

```http
POST http://127.0.0.1:8000/login
Content-Type: application/json

{
  "email": "amina@test.com",
  "password": "123456"
}
```

Monitoring example:

```http
GET http://127.0.0.1:8000/beds/101/1/latest-vitals
```

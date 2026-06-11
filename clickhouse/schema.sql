CREATE DATABASE IF NOT EXISTS iot_platform;

CREATE TABLE IF NOT EXISTS iot_platform.hospital_sensor_data (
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
SETTINGS index_granularity = 8192;

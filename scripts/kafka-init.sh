#!/usr/bin/env bash
set -euo pipefail

echo "Creating Kafka topics..."
kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic temperature --partitions 24 --replication-factor 1
kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic heart_rate --partitions 24 --replication-factor 1
kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic oxygen_saturation --partitions 24 --replication-factor 1
kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic respiratory_rate --partitions 24 --replication-factor 1
kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic blood_pressure_systolic --partitions 24 --replication-factor 1
kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic blood_pressure_diastolic --partitions 24 --replication-factor 1
kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic critical_alerts --partitions 12 --replication-factor 1

echo "Kafka topics:"
kafka-topics --bootstrap-server kafka:29092 --list

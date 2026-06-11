#!/usr/bin/env bash
set -euo pipefail

echo "Submitting Flink hospital monitoring job..."
/opt/flink/bin/flink run \
  -d \
  -m flink-jobmanager:8081 \
  -py /opt/flink/jobs/flink_job.py

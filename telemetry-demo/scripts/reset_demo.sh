#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
printf '%s\n' 'DESTRUCTIVE: deletes this demo Kafka/PostgreSQL volumes, Parquet archive, checkpoints, controls, and ground truth.'
if [ "${1:-}" != '--yes-delete-demo-data' ]; then
  printf '%s\n' 'Run with --yes-delete-demo-data to confirm.'
  exit 1
fi
docker compose down --volumes --remove-orphans
# Only fixed project-relative paths, after Compose has stopped writers.
rm -rf data/telemetry data/checkpoints data/control data/ground_truth
printf '%s\n' 'Demo state deleted.'

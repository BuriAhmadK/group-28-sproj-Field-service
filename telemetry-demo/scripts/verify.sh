#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
docker compose ps
docker compose exec -T simulator python -m infrastructure.inspect_cluster
docker compose exec -T broker-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server broker-1:9092 describe --status
docker compose exec -T broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --describe --topic equipment.telemetry
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT equipment_type,count(*) FROM equipment GROUP BY equipment_type; SELECT equipment_id,fault_type,status,detected_at,last_seen_at,resolved_at FROM equipment_faults ORDER BY detected_at DESC;"'
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT telemetry_status,count(*) FROM gold.equipment_status GROUP BY 1; SELECT * FROM gold.daily_data_quality; SELECT count(*) AS minute_groups FROM gold.sensor_minute_summary; SELECT count(*) AS incident_facts FROM gold.fault_incidents;"'
find data/telemetry -name '*.parquet' | head -20

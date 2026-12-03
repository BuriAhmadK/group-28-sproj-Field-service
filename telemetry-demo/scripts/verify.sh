#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
docker compose ps
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic equipment.telemetry
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT equipment_type,count(*) FROM equipment GROUP BY equipment_type; SELECT equipment_id,fault_type,status,detected_at,last_seen_at,resolved_at FROM equipment_faults ORDER BY detected_at DESC;"'
find data/telemetry -name '*.parquet' | head -20

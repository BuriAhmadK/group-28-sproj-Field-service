#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
docker compose up --build -d --wait
control() { docker compose exec -T simulator python -m simulator.control "$@"; }
printf '%s\n' 'Injecting explicit, threshold, sustained and temporary scenarios. Observe scripts/verify.sh in another terminal.'
control inject --equipment GEN-001 --scenario cooling_fault --duration 105
control inject --equipment PUMP-001 --scenario excessive_vibration --duration 105
control inject --equipment COMP-001 --scenario low_discharge_pressure --duration 105
control inject --equipment GEN-002 --scenario temporary_low_oil_pressure --duration 10
printf '%s\n' 'At 20 seconds restart Spark to demonstrate checkpoint recovery; Kafka continues buffering.'
sleep 20
docker compose restart spark
printf '%s\n' 'Allow at least 90 seconds, then inspect incidents and data/ground_truth. Scenarios clear automatically after 105 seconds.'

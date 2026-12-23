-- Fleet: freshness and current open faults are separate dimensions.
SELECT equipment_id,equipment_type,telemetry_status,event_time,
       last_received_at,open_fault_count,high_severity_fault_count
FROM gold.equipment_status ORDER BY equipment_id;

-- One machine's minute history. A current minute is partial and may be revised.
SELECT minute_start,sensor_name,unit,sample_count,average_value,
       minimum_value,maximum_value,threshold_breach_count,configuration_version
FROM gold.sensor_minute_summary
WHERE equipment_id='GEN-001' AND sensor_name='engine_temperature'
ORDER BY minute_start DESC LIMIT 10;

-- Detailed accepted readings: numeric values without reparsing raw JSON.
SELECT e.event_time,r.sensor_name,r.value,r.unit,r.threshold_breached
FROM silver.telemetry_events e JOIN silver.sensor_readings r USING(event_id)
WHERE e.equipment_id='GEN-001'
ORDER BY e.event_time DESC,r.sensor_name LIMIT 20;

-- Incident facts are also gold, even at one row per incident.
SELECT fault_id,equipment_id,fault_type,severity,status,detected_at,
       resolved_at,resolved_duration_seconds,configuration_version
FROM gold.fault_incidents ORDER BY detected_at DESC LIMIT 10;
SELECT * FROM gold.daily_fault_summary ORDER BY detected_date DESC;

-- Maintenance status snapshots and sensor incident state are separate.
SELECT equipment_id,fault_type,status,jira_issue_key,jira_status,ticket_delivery_state
FROM gold.fault_maintenance ORDER BY detected_at DESC LIMIT 10;
SELECT equipment_id,fault_type,jira_issue_key,jira_status,incident_count,open_sensor_incident_count
FROM gold.maintenance_tickets ORDER BY created_at DESC LIMIT 10;

-- Data quality: deliveries, not individual sensor readings.
SELECT * FROM gold.daily_data_quality ORDER BY received_date DESC;
SELECT received_at,kafka_topic,kafka_partition,kafka_offset,reason_code,reason_detail
FROM silver.rejected_records ORDER BY received_at DESC LIMIT 10;

-- Audit opening and recovery evidence separately.
SELECT fault_id,transition,occurred_at,backfilled,configuration_version,evidence
FROM fault_transitions ORDER BY occurred_at DESC LIMIT 10;

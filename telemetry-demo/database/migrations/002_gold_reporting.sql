CREATE SCHEMA gold;
CREATE TABLE gold.sensor_minute_summary (
    equipment_id TEXT NOT NULL REFERENCES equipment(equipment_id),
    sensor_name TEXT NOT NULL,
    minute_start TIMESTAMPTZ NOT NULL,
    configuration_version TEXT NOT NULL REFERENCES processing_configurations(version),
    unit TEXT NOT NULL,
    sample_count BIGINT NOT NULL CHECK(sample_count>0),
    value_sum DOUBLE PRECISION NOT NULL,
    minimum_value DOUBLE PRECISION NOT NULL,
    maximum_value DOUBLE PRECISION NOT NULL,
    threshold_breach_count BIGINT NOT NULL CHECK(threshold_breach_count BETWEEN 0 AND sample_count),
    average_value DOUBLE PRECISION GENERATED ALWAYS AS (value_sum/sample_count) STORED,
    PRIMARY KEY(equipment_id,sensor_name,minute_start,configuration_version)
);
CREATE INDEX minute_summary_time ON gold.sensor_minute_summary(minute_start);

CREATE TABLE gold.reporting_settings (
    singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK(singleton),
    stale_after_seconds DOUBLE PRECISION NOT NULL CHECK(stale_after_seconds>0)
);

-- A fact at incident grain is gold even though it is not an aggregate.
CREATE VIEW gold.fault_incidents AS
SELECT f.fault_id,f.equipment_id,e.equipment_type,e.equipment_name,
       f.fault_type,f.detection_method,f.severity,f.status,
       f.detected_at,f.last_seen_at,f.resolved_at,
       EXTRACT(EPOCH FROM (f.resolved_at-f.detected_at))::double precision AS resolved_duration_seconds,
       t.configuration_version,t.backfilled AS opening_history_backfilled,
       f.evidence
FROM equipment_faults f JOIN equipment e USING(equipment_id)
LEFT JOIN fault_transitions t ON t.fault_id=f.fault_id AND t.transition='OPENED';

-- Counts describe the CURRENT status of the cohort detected on each UTC day.
CREATE VIEW gold.daily_fault_summary AS
SELECT (detected_at AT TIME ZONE 'UTC')::date AS detected_date,
       equipment_type,fault_type,severity,count(*) AS incident_count,
       count(*) FILTER(WHERE status='OPEN') AS currently_open_count,
       count(*) FILTER(WHERE status='RESOLVED') AS resolved_count,
       avg(resolved_duration_seconds) AS average_resolved_duration_seconds
FROM gold.fault_incidents
GROUP BY 1,2,3,4;

-- Evaluate time at query time: silence must become stale without another event.
-- Both event time and receipt time matter: replaying old backlog is not live data.
CREATE VIEW gold.equipment_status AS
SELECT e.equipment_id,e.equipment_type,e.equipment_name,
       l.event_time,l.last_received_at,l.readings,l.error_code,
       CASE WHEN l.equipment_id IS NULL THEN 'NO_DATA'
            WHEN now()-l.last_received_at > make_interval(secs=>s.stale_after_seconds)
              OR now()-l.event_time > make_interval(secs=>s.stale_after_seconds) THEN 'STALE'
            ELSE 'LIVE' END AS telemetry_status,
       COALESCE(f.open_fault_count,0) AS open_fault_count,
       COALESCE(f.high_severity_fault_count,0) AS high_severity_fault_count
FROM equipment e CROSS JOIN gold.reporting_settings s
LEFT JOIN silver.equipment_latest l USING(equipment_id)
LEFT JOIN (
    SELECT equipment_id,count(*) AS open_fault_count,
           count(*) FILTER(WHERE severity='HIGH') AS high_severity_fault_count
    FROM equipment_faults WHERE status='OPEN' GROUP BY equipment_id
) f USING(equipment_id);

CREATE VIEW gold.daily_data_quality AS
SELECT (received_at AT TIME ZONE 'UTC')::date AS received_date,
       count(*) AS source_record_count,
       count(*) FILTER(WHERE outcome='ACCEPTED') AS accepted_count,
       count(*) FILTER(WHERE outcome='DUPLICATE') AS duplicate_count,
       count(*) FILTER(WHERE outcome='REJECTED') AS rejected_count
FROM silver.source_records GROUP BY 1;

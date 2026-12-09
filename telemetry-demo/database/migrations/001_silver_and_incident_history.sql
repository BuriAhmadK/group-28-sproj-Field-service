-- Operational tables stay in public; analytical detail has an explicit owner.
CREATE SCHEMA silver;
CREATE TABLE processing_configurations (
    version TEXT PRIMARY KEY,
    document JSONB NOT NULL,
    registered_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE silver.telemetry_events (
    event_id UUID PRIMARY KEY,
    equipment_id TEXT NOT NULL REFERENCES equipment(equipment_id),
    equipment_type TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    error_code TEXT,
    content_sha256 TEXT NOT NULL,
    configuration_version TEXT NOT NULL REFERENCES processing_configurations(version),
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    UNIQUE(kafka_topic,kafka_partition,kafka_offset)
);
CREATE INDEX telemetry_equipment_time ON silver.telemetry_events(equipment_id,event_time);

CREATE TABLE silver.sensor_readings (
    event_id UUID NOT NULL REFERENCES silver.telemetry_events(event_id),
    sensor_name TEXT NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    unit TEXT NOT NULL,
    threshold_breached BOOLEAN NOT NULL,
    PRIMARY KEY(event_id,sensor_name)
);

-- One outcome per input location; retries cannot inflate quality counts.
CREATE TABLE silver.source_records (
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    outcome TEXT NOT NULL CHECK(outcome IN ('ACCEPTED','DUPLICATE','REJECTED')),
    event_id UUID,
    reason_code TEXT,
    reason_detail TEXT,
    raw_payload BYTEA,
    raw_key BYTEA,
    configuration_version TEXT NOT NULL REFERENCES processing_configurations(version),
    PRIMARY KEY(kafka_topic,kafka_partition,kafka_offset),
    CHECK((outcome='REJECTED' AND reason_code IS NOT NULL)
        OR (outcome<>'REJECTED' AND reason_code IS NULL AND raw_payload IS NULL))
);
CREATE INDEX source_records_received ON silver.source_records(received_at);
CREATE VIEW silver.rejected_records AS
SELECT * FROM silver.source_records WHERE outcome='REJECTED';

CREATE TABLE silver.equipment_latest (
    equipment_id TEXT PRIMARY KEY REFERENCES equipment(equipment_id),
    event_id UUID NOT NULL REFERENCES silver.telemetry_events(event_id),
    event_time TIMESTAMPTZ NOT NULL,
    last_received_at TIMESTAMPTZ NOT NULL,
    readings JSONB NOT NULL,
    error_code TEXT
);

CREATE TABLE fault_transitions (
    fault_id UUID NOT NULL REFERENCES equipment_faults(fault_id),
    transition TEXT NOT NULL CHECK(transition IN ('OPENED','RESOLVED')),
    occurred_at TIMESTAMPTZ NOT NULL,
    evidence JSONB NOT NULL,
    configuration_version TEXT REFERENCES processing_configurations(version),
    backfilled BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY(fault_id,transition)
);
-- Historical evidence was overwritten by the old sink. Label that limitation.
INSERT INTO fault_transitions(fault_id,transition,occurred_at,evidence,backfilled)
SELECT fault_id,'OPENED',detected_at,evidence,true FROM equipment_faults;
INSERT INTO fault_transitions(fault_id,transition,occurred_at,evidence,backfilled)
SELECT fault_id,'RESOLVED',resolved_at,evidence,true FROM equipment_faults WHERE status='RESOLVED';

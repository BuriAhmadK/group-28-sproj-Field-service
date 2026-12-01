CREATE TABLE IF NOT EXISTS equipment (
 equipment_id TEXT PRIMARY KEY,
 equipment_type TEXT NOT NULL CHECK (equipment_type IN ('generator','pump','compressor')),
 equipment_name TEXT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS equipment_faults (
 fault_id UUID PRIMARY KEY,
 equipment_id TEXT NOT NULL REFERENCES equipment(equipment_id),
 fault_type TEXT NOT NULL,
 detection_method TEXT NOT NULL CHECK (detection_method IN ('ERROR_CODE','THRESHOLD','SUSTAINED')),
 severity TEXT NOT NULL CHECK (severity IN ('LOW','MEDIUM','HIGH')),
 detected_at TIMESTAMPTZ NOT NULL,
 last_seen_at TIMESTAMPTZ NOT NULL,
 resolved_at TIMESTAMPTZ,
 status TEXT NOT NULL CHECK (status IN ('OPEN','RESOLVED')),
 evidence JSONB NOT NULL,
 source_partition INTEGER NOT NULL CHECK (source_partition >= 0),
 last_source_offset BIGINT NOT NULL CHECK (last_source_offset >= 0),
 CHECK (last_seen_at >= detected_at),
 CHECK ((status='OPEN' AND resolved_at IS NULL) OR
        (status='RESOLVED' AND resolved_at IS NOT NULL AND resolved_at >= detected_at))
);
CREATE UNIQUE INDEX IF NOT EXISTS unique_open_equipment_fault ON equipment_faults(equipment_id,fault_type) WHERE status='OPEN';
CREATE INDEX IF NOT EXISTS faults_equipment ON equipment_faults(equipment_id);
CREATE INDEX IF NOT EXISTS faults_status_time ON equipment_faults(status,detected_at);

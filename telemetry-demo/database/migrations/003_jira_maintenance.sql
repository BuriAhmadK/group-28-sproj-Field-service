-- One durable request per maintenance job, and one active job per machine/fault.
CREATE TABLE jira_activation (
    singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
    enabled_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE jira_maintenance_tickets (
    maintenance_id UUID PRIMARY KEY REFERENCES equipment_faults(fault_id),
    equipment_id TEXT NOT NULL REFERENCES equipment(equipment_id),
    fault_type TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    jira_issue_id TEXT UNIQUE,
    jira_issue_key TEXT,
    jira_issue_url TEXT,
    jira_status TEXT,
    jira_status_category TEXT,
    assignee_name TEXT,
    jira_updated_at TIMESTAMPTZ,
    last_synced_at TIMESTAMPTZ,
    next_status_sync_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    sync_error TEXT,
    CHECK ((jira_issue_id IS NULL) = (jira_issue_key IS NULL)),
    CHECK ((jira_issue_id IS NULL) = (jira_issue_url IS NULL))
);
CREATE UNIQUE INDEX jira_one_active_maintenance
    ON jira_maintenance_tickets(equipment_id, fault_type) WHERE completed_at IS NULL;
CREATE INDEX jira_status_sync_due
    ON jira_maintenance_tickets(next_status_sync_at) WHERE jira_issue_id IS NOT NULL;

CREATE TABLE jira_incident_links (
    fault_id UUID PRIMARY KEY REFERENCES equipment_faults(fault_id),
    maintenance_id UUID NOT NULL REFERENCES jira_maintenance_tickets(maintenance_id),
    linked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX jira_incidents_by_ticket ON jira_incident_links(maintenance_id);

-- PENDING is safe to submit; SENDING/UNCERTAIN always require reconciliation.
CREATE TABLE jira_ticket_outbox (
    maintenance_id UUID PRIMARY KEY REFERENCES jira_maintenance_tickets(maintenance_id),
    state TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (state IN ('PENDING','SENDING','UNCERTAIN','DELIVERED','REVIEW_REQUIRED')),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    reconcile_count INTEGER NOT NULL DEFAULT 0 CHECK (reconcile_count >= 0),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error TEXT,
    queued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ,
    CHECK ((state = 'DELIVERED') = (delivered_at IS NOT NULL))
);
CREATE INDEX jira_outbox_due ON jira_ticket_outbox(next_attempt_at)
    WHERE state IN ('PENDING','SENDING','UNCERTAIN');

-- Incident grain: each sensor incident carries the state of its maintenance ticket.
CREATE VIEW gold.fault_maintenance AS
SELECT f.*, l.maintenance_id, t.jira_issue_key, t.jira_issue_url,
       t.jira_status, t.jira_status_category, t.assignee_name,
       t.last_synced_at AS jira_last_synced_at, t.completed_at AS maintenance_completed_at,
       o.state AS ticket_delivery_state, o.last_error AS ticket_delivery_error,
       t.sync_error AS jira_sync_error
FROM gold.fault_incidents f LEFT JOIN jira_incident_links l USING(fault_id)
LEFT JOIN jira_maintenance_tickets t USING(maintenance_id)
LEFT JOIN jira_ticket_outbox o USING(maintenance_id);

-- Maintenance grain: count maintenance jobs here, even when several faults share one.
CREATE VIEW gold.maintenance_tickets AS
SELECT t.maintenance_id, t.equipment_id, e.equipment_type, e.equipment_name,
       t.fault_type, t.created_at, t.jira_issue_key, t.jira_issue_url, t.jira_status,
       t.jira_status_category, t.assignee_name, t.last_synced_at,
       t.completed_at, t.sync_error, o.state AS ticket_delivery_state,
       o.last_error AS ticket_delivery_error, count(l.fault_id) AS incident_count,
       count(l.fault_id) FILTER (WHERE f.status = 'OPEN') AS open_sensor_incident_count
FROM jira_maintenance_tickets t JOIN equipment e USING(equipment_id)
JOIN jira_ticket_outbox o USING(maintenance_id)
JOIN jira_incident_links l USING(maintenance_id) JOIN equipment_faults f USING(fault_id)
GROUP BY t.maintenance_id, e.equipment_type, e.equipment_name, o.state, o.last_error;

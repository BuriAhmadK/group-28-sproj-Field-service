"""PostgreSQL delivery state and Jira status snapshots; no HTTP in transactions."""
from psycopg.rows import dict_row
from database.connection import connect


def claim_creation_request():
    with connect() as connection, connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute('''SELECT o.*, o.state AS previous_state, t.equipment_id,t.fault_type,
            f.severity,f.detection_method,f.detected_at,h.evidence
            FROM jira_ticket_outbox o JOIN jira_maintenance_tickets t USING(maintenance_id)
            JOIN equipment_faults f ON f.fault_id=t.maintenance_id
            JOIN fault_transitions h ON h.fault_id=f.fault_id AND h.transition='OPENED'
            WHERE o.state IN ('PENDING','SENDING','UNCERTAIN') AND o.next_attempt_at<=now()
            ORDER BY o.next_attempt_at,o.queued_at LIMIT 1 FOR UPDATE OF o SKIP LOCKED''')
        job = cursor.fetchone()
        if job is None:
            return None
        state = 'SENDING' if job['previous_state'] == 'PENDING' else 'UNCERTAIN'
        cursor.execute('''UPDATE jira_ticket_outbox SET state=%s,
            attempt_count=attempt_count+1,reconcile_count=reconcile_count+%s,
            next_attempt_at=now()+interval '90 seconds' WHERE maintenance_id=%s
            RETURNING attempt_count,reconcile_count''',
            (state, int(state == 'UNCERTAIN'), job['maintenance_id']))
        job.update(cursor.fetchone())
        return job


def reschedule_creation(maintenance_id, state, error, delay):
    with connect() as connection:
        connection.execute('''UPDATE jira_ticket_outbox SET state=%s,last_error=%s,
            next_attempt_at=now()+make_interval(secs=>%s) WHERE maintenance_id=%s
            AND state<>'DELIVERED' ''', (state, error, float(delay), maintenance_id))


def record_created_ticket(maintenance_id, issue, site):
    with connect() as connection:
        connection.execute('''UPDATE jira_maintenance_tickets SET jira_issue_id=%s,
            jira_issue_key=%s,jira_issue_url=%s,next_status_sync_at=now()
            WHERE maintenance_id=%s AND (jira_issue_id IS NULL OR jira_issue_id=%s)''',
            (issue['id'], issue['key'], f'{site}/browse/{issue["key"]}', maintenance_id, issue['id']))
        if connection.execute('''SELECT jira_issue_id FROM jira_maintenance_tickets
            WHERE maintenance_id=%s''', (maintenance_id,)).fetchone()[0] != issue['id']:
            raise ValueError('Maintenance request already maps to a different Jira issue')
        connection.execute('''UPDATE jira_ticket_outbox SET state='DELIVERED',last_error=NULL,
            delivered_at=COALESCE(delivered_at,now()) WHERE maintenance_id=%s''', (maintenance_id,))


def tickets_due_for_sync(limit=10):
    with connect() as connection, connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute('''SELECT maintenance_id,jira_issue_id,equipment_id,fault_type
            FROM jira_maintenance_tickets WHERE jira_issue_id IS NOT NULL
            AND next_status_sync_at<=now() ORDER BY next_status_sync_at LIMIT %s''', (limit,))
        return cursor.fetchall()


def record_ticket_status(ticket, issue, site, interval):
    fields = issue['fields']
    status = fields['status']
    category = status['statusCategory']['key']
    assignee = fields.get('assignee') or {}
    identity = ticket['maintenance_id']
    with connect() as connection:
        # The detector takes the same lock when attaching new incidents. Jira
        # already responded, so this transaction does not wait on the network.
        connection.execute('SELECT equipment_id FROM equipment WHERE equipment_id=%s FOR UPDATE',
                           (ticket['equipment_id'],))
        completed_at = connection.execute('''SELECT completed_at FROM jira_maintenance_tickets
            WHERE maintenance_id=%s FOR UPDATE''', (identity,)).fetchone()[0]
        error = None
        if category == 'done':
            if completed_at is None:
                completed_at = fields.get('statuscategorychangedate') or connection.execute('SELECT now()').fetchone()[0]
        elif completed_at is not None:
            active = connection.execute('''SELECT maintenance_id FROM jira_maintenance_tickets
                WHERE equipment_id=%s AND fault_type=%s AND completed_at IS NULL''',
                (ticket['equipment_id'], ticket['fault_type'])).fetchone()
            if active is None:
                completed_at = None
            else:
                error = 'Older ticket reopened while newer maintenance is outstanding; review in Jira'
        connection.execute('''UPDATE jira_maintenance_tickets SET jira_issue_key=%s,jira_issue_url=%s,
            jira_status=%s,jira_status_category=%s,assignee_name=%s,jira_updated_at=%s,
            completed_at=%s,sync_error=%s,last_synced_at=now(),
            next_status_sync_at=now()+make_interval(secs=>%s) WHERE maintenance_id=%s''',
            (issue['key'], f'{site}/browse/{issue["key"]}', status['name'], category,
             assignee.get('displayName'), fields.get('updated'), completed_at, error, float(interval), identity))


def defer_ticket_status(maintenance_id, error, delay):
    with connect() as connection:
        connection.execute('''UPDATE jira_maintenance_tickets SET sync_error=%s,
            next_status_sync_at=now()+make_interval(secs=>%s) WHERE maintenance_id=%s''',
            (error, float(delay), maintenance_id))


def reopen_creation_request(maintenance_id, confirmed_absent=False):
    """Operator action: safely search again, or retry after confirming no issue exists."""
    state = 'PENDING' if confirmed_absent else 'UNCERTAIN'
    with connect() as connection:
        result = connection.execute('''UPDATE jira_ticket_outbox SET state=%s,reconcile_count=0,
            next_attempt_at=now(),last_error=NULL WHERE maintenance_id=%s AND state='REVIEW_REQUIRED' ''',
            (state, maintenance_id))
        return result.rowcount == 1

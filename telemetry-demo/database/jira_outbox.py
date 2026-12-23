"""Record Jira work in the incident transaction, without contacting Jira."""
import os
from datetime import datetime


def jira_enabled():
    return os.getenv('JIRA_ENABLED', 'false').lower() in ('true', '1', 'yes')


def activate_ticketing(connection):
    """Persist the first activation time; restarts must not move this boundary."""
    connection.execute('INSERT INTO jira_activation DEFAULT VALUES ON CONFLICT DO NOTHING')


def ticketing_enabled_at(connection):
    if not jira_enabled():
        return None
    row = connection.execute('SELECT enabled_at FROM jira_activation').fetchone()
    if row is None:
        raise RuntimeError('Jira ticketing was not initialized')
    return row[0]


def enqueue_jira_ticket(connection, event, enabled_at):
    """Attach a new live incident to outstanding maintenance, or queue new work."""
    if enabled_at is None or event['status'] != 'OPEN':
        return
    if datetime.fromisoformat(event['detected_at']) < enabled_at:
        return
    # Serialize with the status synchronizer for the same machine. This is a
    # short database lock; it is never held during a Jira HTTP request.
    connection.execute('SELECT equipment_id FROM equipment WHERE equipment_id=%s FOR UPDATE',
                       (event['equipment_id'],))
    maintenance = connection.execute('''SELECT maintenance_id FROM jira_maintenance_tickets
        WHERE equipment_id=%s AND fault_type=%s AND completed_at IS NULL''',
        (event['equipment_id'], event['fault_type'])).fetchone()
    if maintenance:
        maintenance_id = maintenance[0]
    else:
        maintenance_id = event['fault_id']
        connection.execute('''INSERT INTO jira_maintenance_tickets
            (maintenance_id,equipment_id,fault_type) VALUES (%s,%s,%s)''',
            (maintenance_id, event['equipment_id'], event['fault_type']))
        connection.execute('INSERT INTO jira_ticket_outbox (maintenance_id) VALUES (%s)',
                           (maintenance_id,))
    connection.execute('INSERT INTO jira_incident_links (fault_id,maintenance_id) VALUES (%s,%s)',
                       (event['fault_id'], maintenance_id))

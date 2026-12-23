"""Save operational incidents and transition history in PostgreSQL.

This module owns writes to equipment_faults and fault_transitions. Gold incident
reporting is a SQL view over those records, defined by the database migrations.
"""
import json
import logging
from psycopg.types.json import Jsonb
from database.connection import connect
from database.jira_outbox import enqueue_jira_ticket, ticketing_enabled_at

log = logging.getLogger(__name__)


def save_fault_event(connection, event, jira_enabled_at=None):
    """Replay guard precedes INSERT so replayed old OPENs cannot conflict with a newer OPEN."""
    event = dict(event)
    existing = connection.execute('SELECT source_partition,last_source_offset,status FROM equipment_faults WHERE fault_id=%s FOR UPDATE', (event['fault_id'],)).fetchone()
    if existing:
        if existing[0] != event['source_partition']:
            raise ValueError('Kafka partition changed; explicit migration required')
        if existing[1] >= event['last_source_offset'] or existing[2] == 'RESOLVED':
            return False
        connection.execute('UPDATE equipment_faults SET last_seen_at=%s,resolved_at=%s,status=%s,evidence=%s,last_source_offset=%s WHERE fault_id=%s',
                           (event['last_seen_at'], event['resolved_at'], event['status'], Jsonb(event['evidence']), event['last_source_offset'], event['fault_id']))
    else:
        fields = list(event)
        values = [Jsonb(event[k]) if k == 'evidence' else event[k] for k in fields]
        # Fixed lifecycle contract supplies these field names; no external SQL identifiers.
        from psycopg import sql
        connection.execute(sql.SQL('INSERT INTO equipment_faults ({}) VALUES ({})').format(
            sql.SQL(',').join(map(sql.Identifier, fields)), sql.SQL(',').join(sql.Placeholder() for _ in fields)), values)
    if not existing:
        save_fault_transition(connection, event, 'OPENED', event['detected_at'],
                              backfilled=event['status'] == 'RESOLVED')
        enqueue_jira_ticket(connection, event, jira_enabled_at)
    if event['status'] == 'RESOLVED':
        save_fault_transition(connection, event, 'RESOLVED', event['resolved_at'])
    return True


def save_fault_transition(connection, event, transition, occurred_at, backfilled=False):
    connection.execute('''INSERT INTO fault_transitions
        (fault_id,transition,occurred_at,evidence,configuration_version,backfilled)
        VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING''',
        (event['fault_id'], transition, occurred_at, Jsonb(event['evidence']),
         event['evidence'].get('configuration_version'), backfilled))


def write_fault_batch(frame, batch_id):
    # Consume the complete stateful result even when there are no fault outputs.
    count = 0
    try:
        with connect() as connection:
            jira_enabled_at = ticketing_enabled_at(connection)
            from pyspark.sql import functions as F
            ordered = frame.orderBy(F.get_json_object('payload', '$.source_partition').cast('int'),
                                    F.get_json_object('payload', '$.last_source_offset').cast('long'))
            for row in ordered.collect():
                event = json.loads(row.payload)
                count += int(save_fault_event(connection, event, jira_enabled_at))
                log.debug('Fault lifecycle %s %s', event['fault_id'], event['status'])
        log.info('Committed detection batch=%s lifecycle_writes=%s', batch_id, count)
    except Exception:
        log.exception('Batch %s rolled back; failing query for checkpoint replay', batch_id)
        raise

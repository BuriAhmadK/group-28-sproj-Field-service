import json
import logging
import os
import time
from pathlib import Path
import psycopg
from psycopg.types.json import Jsonb

log = logging.getLogger(__name__)


def connect():
    return psycopg.connect(host=os.getenv('POSTGRES_HOST', 'postgres'), port=int(os.getenv('POSTGRES_PORT', '5432')),
                          dbname=os.getenv('POSTGRES_DB', 'telemetry_db'), user=os.getenv('POSTGRES_USER', 'telemetry'),
                          password=os.getenv('POSTGRES_PASSWORD', 'local_demo_password'), connect_timeout=5)


def initialize(fleet):
    for attempt in range(10):
        try:
            with connect() as connection:
                connection.execute(Path('database/init.sql').read_text())
                for identity, metadata in fleet.registry().items():
                    connection.execute('INSERT INTO equipment(equipment_id,equipment_type,equipment_name) VALUES (%s,%s,%s) ON CONFLICT(equipment_id) DO UPDATE SET equipment_name=EXCLUDED.equipment_name,equipment_type=EXCLUDED.equipment_type',
                                       (identity, metadata['equipment_type'], metadata['equipment_name']))
            return
        except psycopg.OperationalError:
            log.exception('Database initialization failed attempt=%s', attempt+1)
            time.sleep(min(2**attempt, 10))
    raise RuntimeError('PostgreSQL unavailable')


def persist(connection, event):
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
    return True


def write_batch(frame, batch_id):
    # Consume the complete stateful result even when there are no fault outputs.
    count = 0
    try:
        with connect() as connection:
            from pyspark.sql import functions as F
            ordered = frame.orderBy(F.get_json_object('payload', '$.source_partition').cast('int'),
                                    F.get_json_object('payload', '$.last_source_offset').cast('long'))
            for row in ordered.collect():
                event = json.loads(row.payload)
                count += int(persist(connection, event))
                log.debug('Fault lifecycle %s %s', event['fault_id'], event['status'])
        log.info('Committed detection batch=%s lifecycle_writes=%s', batch_id, count)
    except Exception:
        log.exception('Batch %s rolled back; failing query for checkpoint replay', batch_id)
        raise

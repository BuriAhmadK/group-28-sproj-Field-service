"""Validate archived messages and save analytical detail in PostgreSQL.

Input outcomes, accepted events, numeric readings, and latest state share the
transaction opened by process_archived_telemetry.py. No incident writes occur here.
"""
from psycopg.types.json import Jsonb

from stream_processor.silver.validation import (
    Rejection, event_fingerprint, threshold_breached, validate_archived_message,
)


def save_source_outcome(connection, message, outcome, version, event_id=None, rejection=None):
    connection.execute('''INSERT INTO silver.source_records
        (kafka_topic,kafka_partition,kafka_offset,received_at,outcome,event_id,
         reason_code,reason_detail,raw_payload,raw_key,configuration_version)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING''',
        (*message.source_location, message.received_at, outcome, event_id,
         rejection.code if rejection else None, rejection.detail if rejection else None,
         message.payload if rejection else None, message.key if rejection else None, version))


def validate_and_save_archived_message(connection, message, equipment, detection, version):
    """Return (new_event, readings, outcome); source and event identities guard replay."""
    if connection.execute('''SELECT 1 FROM silver.source_records
        WHERE kafka_topic=%s AND kafka_partition=%s AND kafka_offset=%s''',
        message.source_location).fetchone():
        return None, [], 'REPLAY'
    event = validate_archived_message(message, equipment)
    if isinstance(event, Rejection):
        save_source_outcome(connection, message, 'REJECTED', version, rejection=event)
        return None, [], 'REJECTED'

    fingerprint = event_fingerprint(event)
    inserted = connection.execute('''INSERT INTO silver.telemetry_events
        (event_id,equipment_id,equipment_type,event_time,received_at,error_code,
         content_sha256,configuration_version,kafka_topic,kafka_partition,kafka_offset)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT(event_id) DO NOTHING RETURNING event_id''',
        (event.event_id,event.equipment_id,event.equipment_type,event.timestamp,message.received_at,
         event.error_code,fingerprint,version,*message.source_location)).fetchone()
    if not inserted:
        existing = connection.execute('SELECT content_sha256 FROM silver.telemetry_events WHERE event_id=%s',
                                      (event.event_id,)).fetchone()[0]
        if existing != fingerprint:
            rejection = Rejection('EVENT_ID_CONFLICT', 'Same event UUID carries different validated content')
            save_source_outcome(connection, message, 'REJECTED', version, event.event_id, rejection)
            return None, [], 'REJECTED'
        save_source_outcome(connection, message, 'DUPLICATE', version, event.event_id)
        return None, [], 'DUPLICATE'

    sensors = equipment.types[event.equipment_type].sensors
    readings = [(name, value, sensors[name].unit, threshold_breached(event, name, detection))
                for name, value in event.readings.items()]
    with connection.cursor() as cursor:
        cursor.executemany('''INSERT INTO silver.sensor_readings
            (event_id,sensor_name,value,unit,threshold_breached) VALUES (%s,%s,%s,%s,%s)''',
            [(event.event_id, *reading) for reading in readings])
    save_latest_equipment(connection, event, message.received_at)
    save_source_outcome(connection, message, 'ACCEPTED', version, event.event_id)
    return event, readings, 'ACCEPTED'


def save_latest_equipment(connection, event, received_at):
    connection.execute('''INSERT INTO silver.equipment_latest AS current
        (equipment_id,event_id,event_time,last_received_at,readings,error_code)
        VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT(equipment_id) DO UPDATE SET
        last_received_at=GREATEST(current.last_received_at,EXCLUDED.last_received_at),
        event_id=CASE WHEN EXCLUDED.event_time>current.event_time THEN EXCLUDED.event_id ELSE current.event_id END,
        event_time=GREATEST(current.event_time,EXCLUDED.event_time),
        readings=CASE WHEN EXCLUDED.event_time>current.event_time THEN EXCLUDED.readings ELSE current.readings END,
        error_code=CASE WHEN EXCLUDED.event_time>current.event_time THEN EXCLUDED.error_code ELSE current.error_code END''',
        (event.equipment_id,event.event_id,event.timestamp,received_at,Jsonb(event.readings),event.error_code))

"""Run inside the Spark image against real PostgreSQL; all fixtures roll back."""
from datetime import datetime, timedelta, timezone
import os
from uuid import uuid4

import pytest

from common.config import fleet, rules
from common.provenance import processing_configuration
from database.connection import connect
from database.migrate import apply_migrations
from simulator.equipment import Machine
from stream_processor.detection.save_fault_incidents import save_fault_event
from stream_processor.gold.minute_summaries import add_event_to_minutes, save_minute_summaries
from stream_processor.silver.save_validated_telemetry import validate_and_save_archived_message
from stream_processor.silver.validation import ArchivedMessage

pytestmark = pytest.mark.skipif(os.getenv('RUN_DATABASE_TESTS') != '1', reason='requires actual PostgreSQL')


@pytest.fixture
def database():
    with connect() as connection:
        try:
            yield connection
        finally:
            connection.rollback()


def test_atomic_layers_duplicates_conflicts_lateness_and_quality(database):
    equipment, detection = fleet(), rules()
    version, _ = processing_configuration(equipment, detection)
    topic = 'test-' + uuid4().hex
    now = datetime.now(timezone.utc)
    first = Machine('GEN-001', 'generator', equipment.types['generator'], 42).step(1)
    first.timestamp = now
    first.readings['engine_temperature'] = 100
    summaries = {}

    def ingest(event, offset, payload=None):
        raw = payload if payload is not None else event.model_dump_json().encode()
        source = ArchivedMessage(topic, 0, offset, now, b'GEN-001', raw)
        accepted, readings, outcome = validate_and_save_archived_message(database, source, equipment, detection, version)
        if accepted:
            add_event_to_minutes(summaries, accepted, readings, version)
        return outcome

    # Isolate latest-state assertions from the running fleet's existing timestamp.
    database.execute("DELETE FROM silver.equipment_latest WHERE equipment_id='GEN-001'")
    assert ingest(first, 0) == 'ACCEPTED'
    assert ingest(first, 0) == 'REPLAY'
    assert ingest(first, 1) == 'DUPLICATE'
    conflict = first.model_copy(deep=True)
    conflict.readings['engine_temperature'] = 90
    assert ingest(conflict, 2) == 'REJECTED'
    assert ingest(first, 3, b'{broken') == 'REJECTED'
    late = first.model_copy(deep=True, update={'event_id': uuid4(), 'timestamp': now-timedelta(minutes=2)})
    late.readings['engine_temperature'] = 70
    assert ingest(late, 4) == 'ACCEPTED'
    assert database.execute("SELECT event_id FROM silver.equipment_latest WHERE equipment_id='GEN-001'").fetchone()[0] == first.event_id
    assert database.execute('SELECT count(*) FROM silver.sensor_readings WHERE event_id IN (%s,%s)',
                            (first.event_id,late.event_id)).fetchone()[0] == 10
    assert database.execute('SELECT outcome,count(*) FROM silver.source_records WHERE kafka_topic=%s GROUP BY outcome ORDER BY outcome',
                            (topic,)).fetchall() == [('ACCEPTED',2),('DUPLICATE',1),('REJECTED',2)]
    assert database.execute('SELECT reason_code FROM silver.rejected_records WHERE kafka_topic=%s AND kafka_offset=2',
                            (topic,)).fetchone()[0] == 'EVENT_ID_CONFLICT'
    # Use a dedicated configuration key so the live pipeline cannot affect statistics.
    test_version = uuid4().hex
    database.execute('INSERT INTO processing_configurations(version,document) VALUES (%s,\'{}\')', (test_version,))
    isolated = {(identity,sensor,minute,test_version,unit): value
                for (identity,sensor,minute,_,unit),value in summaries.items()}
    save_minute_summaries(database, isolated)
    assert database.execute('''SELECT sum(sample_count),sum(threshold_breach_count),max(maximum_value)
        FROM gold.sensor_minute_summary WHERE configuration_version=%s AND sensor_name='engine_temperature' ''',
        (test_version,)).fetchone() == (2,1,100)
    # Rolling back the transaction must remove outcomes, detail, and summaries together.
    database.rollback()
    assert database.execute('SELECT count(*) FROM silver.source_records WHERE kafka_topic=%s', (topic,)).fetchone()[0] == 0
    assert database.execute('SELECT count(*) FROM silver.telemetry_events WHERE event_id=%s', (first.event_id,)).fetchone()[0] == 0
    assert database.execute('SELECT count(*) FROM gold.sensor_minute_summary WHERE configuration_version=%s', (test_version,)).fetchone()[0] == 0


def test_freshness_distinguishes_silence_backlog_and_no_data(database):
    now = datetime.now(timezone.utc)
    database.execute("UPDATE gold.reporting_settings SET stale_after_seconds=120")
    database.execute("DELETE FROM silver.equipment_latest WHERE equipment_id='GEN-002'")
    assert database.execute("SELECT telemetry_status FROM gold.equipment_status WHERE equipment_id='GEN-002'").fetchone()[0] == 'NO_DATA'
    equipment, detection = fleet(), rules()
    version, _ = processing_configuration(equipment, detection)
    event = Machine('GEN-002','generator',equipment.types['generator'],42).step(1)
    event.timestamp = now-timedelta(minutes=10)
    source = ArchivedMessage('test-'+uuid4().hex,0,0,now,b'GEN-002',event.model_dump_json().encode())
    validate_and_save_archived_message(database, source, equipment, detection, version)
    assert database.execute("SELECT telemetry_status FROM gold.equipment_status WHERE equipment_id='GEN-002'").fetchone()[0] == 'STALE'
    database.execute("UPDATE silver.equipment_latest SET event_time=%s WHERE equipment_id='GEN-002'", (now,))
    assert database.execute("SELECT telemetry_status FROM gold.equipment_status WHERE equipment_id='GEN-002'").fetchone()[0] == 'LIVE'
    database.execute("UPDATE silver.equipment_latest SET last_received_at=%s WHERE equipment_id='GEN-002'", (now-timedelta(minutes=10),))
    assert database.execute("SELECT telemetry_status FROM gold.equipment_status WHERE equipment_id='GEN-002'").fetchone()[0] == 'STALE'


def test_incident_transitions_are_immutable_and_gold_includes_incidents(database):
    now = datetime.now(timezone.utc)
    version, _ = processing_configuration(fleet(), rules())
    fault_id = uuid4()
    opening_evidence = {'configuration_version':version,'observed_value':100}
    event = dict(fault_id=fault_id,equipment_id='GEN-001',fault_type='TEST_ONLY_LAYERS',
                 detection_method='THRESHOLD',severity='HIGH',detected_at=now,last_seen_at=now,
                 resolved_at=None,status='OPEN',evidence=opening_evidence,source_partition=0,last_source_offset=1)
    assert save_fault_event(database,event)
    assert save_fault_event(database,dict(event,last_source_offset=2,evidence={'observed_value':110}))
    resolved = dict(event,status='RESOLVED',resolved_at=now+timedelta(seconds=90),
                    last_seen_at=now+timedelta(seconds=90),last_source_offset=3)
    assert save_fault_event(database,resolved)
    assert not save_fault_event(database,resolved)
    assert database.execute('SELECT count(*) FROM fault_transitions WHERE fault_id=%s',(fault_id,)).fetchone()[0] == 2
    assert database.execute("SELECT evidence FROM fault_transitions WHERE fault_id=%s AND transition='OPENED'",(fault_id,)).fetchone()[0] == opening_evidence
    assert database.execute('SELECT resolved_duration_seconds,configuration_version FROM gold.fault_incidents WHERE fault_id=%s',
                            (fault_id,)).fetchone() == (90,version)


def test_migrations_are_idempotent_and_guard_against_changed_history(database):
    before = database.execute('SELECT filename,sha256 FROM schema_migrations ORDER BY filename').fetchall()
    apply_migrations(database)
    assert database.execute('SELECT filename,sha256 FROM schema_migrations ORDER BY filename').fetchall() == before
    database.execute("UPDATE schema_migrations SET sha256='changed' WHERE filename=%s", (before[0][0],))
    with pytest.raises(ValueError, match='Applied migration changed'):
        apply_migrations(database)


def test_upgrade_from_original_schema_preserves_historical_incidents(database):
    """Upgrade a separate disposable database, including pre-existing incidents."""
    from pathlib import Path
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    database_name = 'test_medallion_' + uuid4().hex
    admin_dsn = make_conninfo(database.info.dsn, password=os.getenv('POSTGRES_PASSWORD', 'local_demo_password'))
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(database_name)))
        try:
            with psycopg.connect(make_conninfo(admin_dsn, dbname=database_name)) as original:
                original.execute((Path('database')/'init.sql').read_text())
                original.execute("INSERT INTO equipment VALUES ('GEN-001','generator','Historical generator',now())")
                fault_id = uuid4()
                original.execute('''INSERT INTO equipment_faults
                    (fault_id,equipment_id,fault_type,detection_method,severity,detected_at,
                     last_seen_at,resolved_at,status,evidence,source_partition,last_source_offset)
                    VALUES (%s,'GEN-001','OLD_FAULT','THRESHOLD','HIGH',now(),now(),now(),
                            'RESOLVED','{"historical":true}',0,1)''', (fault_id,))
            with psycopg.connect(make_conninfo(admin_dsn, dbname=database_name)) as upgraded:
                apply_migrations(upgraded)
                assert upgraded.execute('SELECT count(*) FROM equipment_faults WHERE fault_id=%s', (fault_id,)).fetchone()[0] == 1
                assert upgraded.execute('SELECT transition,backfilled,configuration_version FROM fault_transitions ORDER BY transition').fetchall() == [
                    ('OPENED',True,None),('RESOLVED',True,None)]
                assert upgraded.execute('SELECT opening_history_backfilled FROM gold.fault_incidents WHERE fault_id=%s', (fault_id,)).fetchone()[0]
        finally:
            admin.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(database_name)))

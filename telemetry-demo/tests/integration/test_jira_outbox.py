"""Real PostgreSQL: incident and maintenance queue semantics without calling Jira."""
import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from database.connection import connect
from stream_processor.detection.save_fault_incidents import save_fault_event

pytestmark = pytest.mark.skipif(os.getenv('RUN_DATABASE_TESTS') != '1', reason='requires demo PostgreSQL')


def test_outbox_recurrence_replay_completion_and_activation():
    now = datetime.now(timezone.utc)
    fault_type = 'JIRA_TEST_' + uuid4().hex

    def opening(offset, detected=now):
        return dict(fault_id=str(uuid4()), equipment_id='GEN-001', fault_type=fault_type,
                    detection_method='THRESHOLD', severity='HIGH', detected_at=detected.isoformat(),
                    last_seen_at=detected.isoformat(), resolved_at=None, status='OPEN',
                    evidence={'test': True}, source_partition=0, last_source_offset=offset)

    def resolve(connection, event, offset):
        return save_fault_event(connection, dict(event, status='RESOLVED', resolved_at=event['detected_at'],
                                                last_source_offset=offset), now)

    with connect() as connection:
        try:
            # Pre-activation and backfilled incidents never produce live requests.
            old = opening(1, now - timedelta(days=1))
            save_fault_event(connection, old, now)
            resolve(connection, old, 2)
            backfilled = opening(3)
            save_fault_event(connection, dict(backfilled, status='RESOLVED', resolved_at=backfilled['detected_at']), now)
            original = opening(4)
            assert save_fault_event(connection, original, now)
            assert not save_fault_event(connection, original, now)
            assert save_fault_event(connection, dict(original, last_source_offset=5), now)
            resolve(connection, original, 6)
            recurrence = opening(7)
            save_fault_event(connection, recurrence, now)
            links = connection.execute('''SELECT fault_id::text,maintenance_id::text FROM jira_incident_links
                WHERE fault_id IN (%s,%s,%s,%s)''', (old['fault_id'], backfilled['fault_id'], original['fault_id'], recurrence['fault_id'])).fetchall()
            assert dict(links) == {original['fault_id']: original['fault_id'], recurrence['fault_id']: original['fault_id']}
            assert connection.execute('SELECT incident_count,open_sensor_incident_count FROM gold.maintenance_tickets WHERE maintenance_id=%s',
                                      (original['fault_id'],)).fetchone() == (2, 1)
            assert connection.execute('SELECT count(*) FROM jira_ticket_outbox WHERE maintenance_id=%s',
                                      (original['fault_id'],)).fetchone()[0] == 1
            connection.execute('UPDATE jira_maintenance_tickets SET completed_at=now() WHERE maintenance_id=%s', (original['fault_id'],))
            resolve(connection, recurrence, 8)
            later = opening(9)
            save_fault_event(connection, later, now)
            assert connection.execute('SELECT maintenance_id::text FROM jira_incident_links WHERE fault_id=%s',
                                      (later['fault_id'],)).fetchone()[0] == later['fault_id']
            assert connection.execute('SELECT count(*) FROM gold.maintenance_tickets WHERE fault_type=%s', (fault_type,)).fetchone()[0] == 2
            connection.rollback()
        finally:
            connection.rollback()
    with connect() as connection:
        assert connection.execute('SELECT count(*) FROM jira_maintenance_tickets WHERE fault_type=%s', (fault_type,)).fetchone()[0] == 0

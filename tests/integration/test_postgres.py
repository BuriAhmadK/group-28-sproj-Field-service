"""Execute inside Spark: RUN_DATABASE_TESTS=1 python -m pytest tests/integration/test_postgres.py."""
import copy
import os
from datetime import datetime, timezone
from uuid import uuid4
import pytest
import psycopg
from stream_processor.sinks.postgres import connect, persist

pytestmark = pytest.mark.skipif(os.getenv('RUN_DATABASE_TESTS') != '1', reason='requires real PostgreSQL from Spark container')


def test_replay_order_uniqueness_and_rollback():
    identity='GEN-001'
    now=datetime.now(timezone.utc).isoformat()
    event=dict(fault_id=str(uuid4()),equipment_id=identity,fault_type='TEST_ONLY',detection_method='THRESHOLD',severity='HIGH',detected_at=now,last_seen_at=now,resolved_at=None,status='OPEN',evidence={'test':True},source_partition=0,last_source_offset=1)
    with connect() as c:
        try:
            assert persist(c,event)
            assert not persist(c,event)
            newer=dict(event,last_source_offset=3)
            assert persist(c,newer)
            assert not persist(c,dict(event,last_source_offset=2))
            with pytest.raises(psycopg.errors.UniqueViolation):
                with c.transaction():
                    persist(c,dict(event,fault_id=str(uuid4()),last_source_offset=4))
            resolved=dict(event,last_source_offset=5,status='RESOLVED',resolved_at=now)
            assert persist(c,resolved)
            assert not persist(c,resolved)
            new=dict(event,fault_id=str(uuid4()),last_source_offset=6)
            assert persist(c,new)
            assert not persist(c,event) # replay old OPEN while recurrence is open
            with pytest.raises(ValueError):
                with c.transaction():
                    persist(c,dict(new,last_source_offset=7,source_partition=2))
            c.rollback() # tests leave the actual demo database unchanged
        finally:
            c.rollback()
    with connect() as c:
        assert c.execute("SELECT count(*) FROM equipment_faults WHERE fault_type='TEST_ONLY'").fetchone()[0]==0

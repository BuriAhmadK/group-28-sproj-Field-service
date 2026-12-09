"""The live and historical paths share a contract but have distinct time policies."""
from datetime import datetime, timedelta, timezone
import json
from uuid import uuid4

import pandas as pd
import pytest

from common.config import fleet, rules
from simulator.equipment import Machine
from stream_processor.detection.state import make_fault_state_function
from stream_processor.silver.validation import (
    ArchivedMessage, Rejection, validate_archived_message,
)


class CheckpointState:
    """Minimal Spark state adapter for testing the real grouped processing function."""
    exists = False
    get = None

    def update(self, value):
        self.exists = True
        self.get = value


def live_batch(process, state, payload, offset):
    frame = pd.DataFrame([{
        'topic': 'equipment.telemetry', 'partition': 0, 'offset': offset,
        'value': payload, 'key': 'GEN-001',
    }])
    output = list(process(('GEN-001',), [frame], state))
    return [json.loads(row.payload) for batch in output for row in batch.itertuples()]


def archived_message(payload, offset):
    return ArchivedMessage('equipment.telemetry', 0, offset,
                           datetime.now(timezone.utc), b'GEN-001', payload)


@pytest.mark.parametrize('case', ['healthy', 'abnormal', 'numeric_string', 'missing_sensor', 'malformed'])
def test_both_paths_apply_the_same_telemetry_contract(case):
    equipment, detection = fleet(), rules()
    event = Machine('GEN-001', 'generator', equipment.types['generator'], 42).step(1)
    payload = event.model_dump(mode='json')
    if case == 'abnormal':
        payload['readings']['engine_temperature'] = 95
    elif case == 'numeric_string':
        payload['readings']['engine_temperature'] = '95'
    elif case == 'missing_sensor':
        del payload['readings']['oil_pressure']
    raw = b'{broken' if case == 'malformed' else json.dumps(payload).encode()
    historical = validate_archived_message(archived_message(raw, 0), equipment)
    state = CheckpointState()
    process = make_fault_state_function(equipment, detection.rules, 2, 'test-version')
    incidents = live_batch(process, state, raw, 0)
    accepted_live = 'last_timestamp' in json.loads(state.get[0])
    assert accepted_live == (not isinstance(historical, Rejection))
    assert accepted_live == (case in {'healthy', 'abnormal'})
    if case == 'abnormal':
        assert incidents[0]['fault_type'] == 'ENGINE_OVERHEATING'
        assert incidents[0]['evidence']['configuration_version'] == 'test-version'
        assert incidents[0]['evidence']['event_id'] == payload['event_id']


def test_late_history_is_retained_without_rewriting_live_incident_decisions():
    equipment, detection = fleet(), rules()
    event = Machine('GEN-001', 'generator', equipment.types['generator'], 42).step(1)
    event.timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    event.readings['engine_temperature'] = 95
    process = make_fault_state_function(equipment, detection.rules, 2, 'test-version')
    state = CheckpointState()
    raw = event.model_dump_json().encode()
    opened = live_batch(process, state, raw, 0)
    assert opened[0]['status'] == 'OPEN'
    assert live_batch(process, state, raw, 1) == []  # Same timestamp on retry.
    late = event.model_copy(deep=True, update={
        'event_id': uuid4(), 'timestamp': event.timestamp-timedelta(seconds=1),
    })
    late.readings['engine_temperature'] = 80
    late_raw = late.model_dump_json().encode()
    assert not isinstance(validate_archived_message(archived_message(late_raw, 2), equipment), Rejection)
    assert live_batch(process, state, late_raw, 2) == []
    snapshot = json.loads(state.get[0])
    assert snapshot['rules']['ENGINE_OVERHEATING']['active'] == opened[0]['fault_id']

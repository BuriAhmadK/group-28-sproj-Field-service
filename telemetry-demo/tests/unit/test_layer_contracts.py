"""Contracts that matter across bronze, silver and gold boundaries."""
from datetime import datetime, timezone
import json

import pytest

from common.config import fleet, rules
from common.provenance import processing_configuration
from simulator.equipment import Machine
from stream_processor.settings import PipelineSettings
from stream_processor.silver.validation import (
    ArchivedMessage, Rejection, event_fingerprint, threshold_breached, validate_archived_message,
)
from stream_processor.gold.minute_summaries import add_event_to_minutes


def sample_event():
    equipment = fleet()
    return Machine('GEN-001', 'generator', equipment.types['generator'], 42).step(1)


def message(payload, key=b'GEN-001'):
    return ArchivedMessage('equipment.telemetry', 0, 1, datetime.now(timezone.utc), key, payload)


@pytest.mark.parametrize('payload,key,code', [
    (None, b'GEN-001', 'MISSING_PAYLOAD'),
    (b'not json', b'GEN-001', 'INVALID_JSON'),
    (b'\xff', b'GEN-001', 'INVALID_ENCODING'),
    (b'{}', b'GEN-001', 'INVALID_ENVELOPE'),
])
def test_rejection_preserves_a_useful_reason(payload, key, code):
    rejected = validate_archived_message(message(payload, key), fleet())
    assert isinstance(rejected, Rejection)
    assert rejected.code == code
    assert rejected.detail


def test_abnormal_and_out_of_order_events_remain_valid_silver_data():
    event = sample_event()
    event.readings['engine_temperature'] = 95
    event.timestamp = datetime(2020, 1, 1, tzinfo=timezone.utc)
    accepted = validate_archived_message(message(event.model_dump_json().encode()), fleet())
    assert accepted.readings['engine_temperature'] == 95
    assert threshold_breached(accepted, 'engine_temperature', rules())
    # A breached sustained threshold is counted even before duration qualification.
    accepted.readings['oil_pressure'] = 10
    assert threshold_breached(accepted, 'oil_pressure', rules())
    assert not threshold_breached(accepted, 'rpm', rules())


def test_fingerprint_ignores_json_formatting_but_detects_changed_content():
    event = sample_event()
    reordered = json.dumps(dict(reversed(list(event.model_dump(mode='json').items()))), indent=2)
    accepted = validate_archived_message(message(reordered.encode()), fleet())
    assert event_fingerprint(event) == event_fingerprint(accepted)
    accepted.readings['engine_temperature'] += 1
    assert event_fingerprint(event) != event_fingerprint(accepted)


def test_minute_statistics_preserve_peaks_counts_units_and_configuration():
    event = sample_event()
    event.timestamp = datetime(2026, 1, 1, 1, 2, 59, tzinfo=timezone.utc)
    summaries = {}
    add_event_to_minutes(summaries, event, [('engine_temperature', 80, 'C', False)], 'version-a')
    add_event_to_minutes(summaries, event, [('engine_temperature', 100, 'C', True)], 'version-a')
    add_event_to_minutes(summaries, event, [('engine_temperature', 100, 'C', False)], 'version-b')
    key = ('GEN-001', 'engine_temperature', event.timestamp.replace(second=0), 'version-a', 'C')
    stats = summaries[key]
    assert (stats.sample_count, stats.value_sum, stats.minimum_value, stats.maximum_value,
            stats.threshold_breach_count) == (2, 180, 80, 100, 1)
    assert len(summaries) == 2


def test_configuration_identity_changes_with_rule_or_unit():
    equipment, detection = fleet(), rules()
    first, _ = processing_configuration(equipment, detection)
    assert processing_configuration(equipment, detection)[0] == first
    detection.rules[0].severity = 'MEDIUM'
    assert processing_configuration(equipment, detection)[0] != first
    equipment.types['generator'].sensors['rpm'].unit = 'different'
    assert processing_configuration(equipment, rules())[0] != first


@pytest.mark.parametrize('variable,value', [
    ('SILVER_TRIGGER_SECONDS', '0'), ('SILVER_MAX_FILES_PER_TRIGGER', '-1'),
    ('EQUIPMENT_STALE_AFTER_SECONDS', 'nan'), ('SIMULATION_INTERVAL_SECONDS', 'inf'),
    ('SILVER_CHECKPOINT_PATH', '/checkpoints/archive'),
    ('SILVER_CHECKPOINT_PATH', '/data/telemetry/checkpoint'),
])
def test_settings_reject_unsafe_runtime_values(monkeypatch, variable, value):
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValueError):
        PipelineSettings.from_environment(1)


def test_detector_refuses_to_reinterpret_versioned_checkpoint():
    from stream_processor.detection.state import make_fault_state_function

    class SavedState:
        exists = True
        get = (json.dumps({'configuration_version':'previous-version'}),)

    process = make_fault_state_function(fleet(), rules().rules, 2, 'new-version')
    with pytest.raises(ValueError, match='explicit state migration'):
        list(process(('GEN-001',), [], SavedState()))

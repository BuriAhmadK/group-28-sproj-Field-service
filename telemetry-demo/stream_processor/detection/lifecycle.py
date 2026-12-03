"""Pure deterministic state transition function, also used by Spark workers."""
from uuid import uuid5, NAMESPACE_URL
from datetime import datetime, timezone
import logging

log = logging.getLogger(__name__)


def evaluate(event, state, rules, metadata, max_gap):
    timestamp = event.timestamp.timestamp()
    previous = state.get('last_timestamp')
    if previous is not None and timestamp <= previous:
        return []
    gap = previous is not None and timestamp-previous > max_gap
    state['last_timestamp'] = timestamp
    outputs = []
    applicable = [r for r in rules if r.equipment_type == event.equipment_type]
    if event.error_code and not any(r.code == event.error_code for r in applicable):
        log.warning('Unsupported error code equipment=%s code=%s', event.equipment_id, event.error_code)
    for rule in applicable:
        current = state.setdefault('rules', {}).setdefault(rule.fault_type, {'start': None, 'active': None, 'recovery': 0})
        if gap:
            current['start'], current['recovery'] = None, 0
        value = event.error_code if rule.method == 'ERROR_CODE' else event.readings[rule.sensor]
        abnormal = value == rule.code if rule.method == 'ERROR_CODE' else (value > rule.threshold if rule.operator == '>' else value < rule.threshold)
        current['last_value'] = value
        current['last_valid_timestamp'] = timestamp
        current['abnormal'] = abnormal
        if abnormal:
            current['recovery'] = 0
            if current['start'] is None:
                current['start'] = timestamp
            duration = timestamp-current['start']
            if current['active'] is None and (rule.method != 'SUSTAINED' or duration >= rule.duration):
                current['active'] = str(uuid5(NAMESPACE_URL, f'{event.equipment_id}:{rule.fault_type}:{event.event_id}'))
                current['detected_at'] = event.timestamp.isoformat()
                log.info('Fault opened equipment=%s type=%s id=%s', event.equipment_id, rule.fault_type, current['active'])
            action = 'OBSERVE' if current['active'] else None
        else:
            current['start'] = None
            current['recovery'] += 1
            duration = 0
            action = 'RESOLVE' if current['active'] and current['recovery'] >= rule.recovery_count else None
        if action:
            evidence = dict(event_id=str(event.event_id), **metadata)
            if rule.method == 'ERROR_CODE':
                evidence.update(error_code=value, configured_error_code=rule.code)
            else:
                evidence.update(sensor=rule.sensor, observed_value=value, threshold=rule.threshold, operator=rule.operator)
                if rule.method == 'SUSTAINED':
                    evidence.update(abnormal_started_at=datetime.fromtimestamp(current['start'], timezone.utc).isoformat() if current['start'] is not None else None, observed_duration_seconds=duration, required_duration_seconds=rule.duration)
            if abnormal:
                current['last_abnormal_evidence'] = evidence.copy()
            elif action == 'RESOLVE':
                recovery_evidence = evidence
                evidence = dict(current['last_abnormal_evidence'], recovery=recovery_evidence)
            outputs.append(dict(fault_id=current['active'], equipment_id=event.equipment_id, fault_type=rule.fault_type,
                                detection_method=rule.method, severity=rule.severity, detected_at=current['detected_at'],
                                last_seen_at=event.timestamp.isoformat(), resolved_at=event.timestamp.isoformat() if action == 'RESOLVE' else None,
                                status='RESOLVED' if action == 'RESOLVE' else 'OPEN', evidence=evidence,
                                source_partition=metadata['kafka_partition'], last_source_offset=metadata['kafka_offset']))
            if action == 'RESOLVE':
                log.info('Fault resolved equipment=%s type=%s id=%s', event.equipment_id, rule.fault_type, current['active'])
                current['active'] = None
                current['recovery'] = 0
    return outputs

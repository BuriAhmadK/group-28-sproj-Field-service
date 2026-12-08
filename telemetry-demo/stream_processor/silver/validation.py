"""Pure conversion from an archived message to a trusted event or rejection."""
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json

from pydantic import ValidationError
from common.telemetry import validate_event


@dataclass(frozen=True)
class ArchivedMessage:
    topic: str
    partition: int
    offset: int
    received_at: datetime
    key: bytes | None
    payload: bytes | None

    @classmethod
    def from_spark_row(cls, row):
        # Spark returns naive Python datetimes; the session timezone is UTC.
        received_at = row.archived_at.replace(tzinfo=timezone.utc)
        return cls(row.kafka_topic, row.kafka_partition, row.kafka_offset, received_at,
                   bytes(row.kafka_key) if row.kafka_key is not None else None,
                   bytes(row.raw_payload) if row.raw_payload is not None else None)

    @property
    def source_location(self):
        return self.topic, self.partition, self.offset


@dataclass(frozen=True)
class Rejection:
    code: str
    detail: str


def validate_archived_message(message, equipment):
    if message.payload is None:
        return Rejection('MISSING_PAYLOAD', 'Kafka tombstone has no telemetry payload')
    try:
        key = message.key.decode('utf-8') if message.key is not None else None
        return validate_event(message.payload, key, equipment)
    except UnicodeError as exc:
        return Rejection('INVALID_ENCODING', str(exc)[:500])
    except json.JSONDecodeError as exc:
        return Rejection('INVALID_JSON', str(exc)[:500])
    except ValidationError as exc:
        return Rejection('INVALID_ENVELOPE', str(exc)[:1000])
    except (ValueError, TypeError) as exc:
        detail = str(exc)
        if 'identity' in detail:
            code = 'INVALID_IDENTITY'
        elif 'readings' in detail:
            code = 'INVALID_SENSOR_SET'
        else:
            code = 'INVALID_READING'
        return Rejection(code, detail[:500])


def event_fingerprint(event):
    canonical = json.dumps(event.model_dump(mode='json'), sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(canonical.encode()).hexdigest()


def threshold_breached(event, sensor_name, detection):
    """A threshold breach is not necessarily a qualified sustained incident."""
    value = event.readings[sensor_name]
    return any(
        rule.equipment_type == event.equipment_type and rule.sensor == sensor_name
        and ((rule.operator == '>' and value > rule.threshold)
             or (rule.operator == '<' and value < rule.threshold))
        for rule in detection.rules if rule.method != 'ERROR_CODE'
    )

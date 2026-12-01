"""Wire contract: numeric values stay numeric and abnormal values remain valid."""
from datetime import datetime, timezone
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, field_validator
from common.config import StrictModel, Fleet


class Telemetry(StrictModel):
    schema_version: Literal[1]
    event_id: UUID
    equipment_id: str = Field(pattern=r"^(GEN|PUMP|COMP)-\d{3,}$")
    equipment_type: Literal["generator", "pump", "compressor"]
    timestamp: AwareDatetime
    readings: dict[str, float]
    error_code: str | None

    @field_validator("schema_version", mode="before")
    @classmethod
    def integer_version(cls, value):
        if type(value) is not int:
            raise ValueError("schema_version must be integer")
        return value

    @field_validator("timestamp", mode="before")
    @classmethod
    def iso_timestamp(cls, value):
        import re
        if isinstance(value, datetime):
            return value
        if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)", value):
            raise ValueError("timestamp must be an ISO 8601 UTC string")
        return value

    @field_validator("timestamp")
    @classmethod
    def utc(cls, value):
        if value.utcoffset().total_seconds() != 0:
            raise ValueError("timestamp must be UTC")
        return value

    @field_validator("readings", mode="before")
    @classmethod
    def numeric(cls, value):
        import math
        if not isinstance(value, dict) or any(type(v) not in (int, float) or not math.isfinite(v) for v in value.values()):
            raise ValueError("readings must contain finite JSON numbers")
        return value


def validate_event(raw: bytes | str, key: str, equipment: Fleet) -> Telemetry:
    import json
    event = Telemetry.model_validate(json.loads(raw))
    registered = equipment.registry().get(event.equipment_id)
    if key != event.equipment_id or not registered or registered['equipment_type'] != event.equipment_type:
        raise ValueError("unregistered identity, mismatched type or Kafka key")
    sensors = equipment.types[event.equipment_type].sensors
    if set(event.readings) != set(sensors):
        raise ValueError("missing or unexpected readings")
    for name, value in event.readings.items():
        sensor = sensors[name]
        if value < sensor.minimum or (sensor.maximum is not None and value > sensor.maximum):
            raise ValueError(f"physically invalid {name}")
    return event

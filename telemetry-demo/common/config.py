"""Validated shared fleet and independent application configuration."""
import os
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Sensor(StrictModel):
    unit: str
    normal: tuple[float, float]
    initial: float
    target: float
    response: float = Field(gt=0, le=1)
    noise: float = Field(ge=0)
    minimum: float = 0
    maximum: float | None = None

    @model_validator(mode="after")
    def ranges(self):
        low, high = self.normal
        if not self.minimum <= low <= self.initial <= high or not low <= self.target <= high:
            raise ValueError("inconsistent sensor bounds")
        if self.maximum is not None and high > self.maximum:
            raise ValueError("normal range exceeds physical maximum")
        return self


class EquipmentType(StrictModel):
    prefix: str
    name: str
    count: int = Field(ge=1)
    sensors: dict[str, Sensor]


class Fleet(StrictModel):
    types: dict[Literal["generator", "pump", "compressor"], EquipmentType]

    def registry(self):
        return {f"{spec.prefix}-{n:03d}": {"equipment_type": kind, "equipment_name": f"{spec.name} {n:03d}"}
                for kind, spec in self.types.items() for n in range(1, spec.count + 1)}


class Rule(StrictModel):
    equipment_type: Literal["generator", "pump", "compressor"]
    fault_type: str
    method: Literal["ERROR_CODE", "THRESHOLD", "SUSTAINED"]
    severity: Literal["LOW", "MEDIUM", "HIGH"]
    code: str | None = None
    sensor: str | None = None
    operator: Literal["<", ">"] | None = None
    threshold: float | None = None
    duration: float = Field(default=0, ge=0)
    recovery_count: int = Field(default=3, ge=1)

    @model_validator(mode="after")
    def required(self):
        if self.method == "ERROR_CODE":
            if not self.code:
                raise ValueError("error-code rule needs code")
        elif self.sensor is None or self.operator is None or self.threshold is None:
            raise ValueError("sensor rule requires sensor/operator/threshold")
        if self.method == "SUSTAINED" and self.duration <= 0:
            raise ValueError("sustained rule needs positive duration")
        return self


class Rules(StrictModel):
    max_gap_intervals: float = Field(default=2, ge=1)
    rules: list[Rule]


class Scenario(StrictModel):
    kind: Literal["error_code", "threshold", "sustained", "temporary", "degradation", "malformed"]
    equipment_type: Literal["generator", "pump", "compressor"]
    sensor: str | None = None
    target: float | None = None
    code: str | None = None
    response: float = Field(default=0.35, gt=0, le=1)
    duration: float | None = Field(default=None, gt=0)
    expected_fault: str | None = None
    expected_detection: str | None = None
    fault_expected: bool = True

    @model_validator(mode="after")
    def parameters(self):
        if self.kind == "error_code" and not self.code:
            raise ValueError("scenario requires code")
        if self.kind in {"threshold", "sustained", "temporary", "degradation"} and (self.sensor is None or self.target is None):
            raise ValueError("scenario requires sensor and target")
        return self


class Simulation(StrictModel):
    interval: float = Field(gt=0)
    seed: int
    scenarios: dict[str, Scenario]
    schedule_enabled: bool = False


def load(name):
    with (Path(os.getenv("CONFIG_DIR", "config")) / name).open() as f:
        return yaml.safe_load(f)


def fleet():
    return Fleet.model_validate(load("equipment.yaml"))


def rules():
    result = Rules.model_validate(load("detection_rules.yaml"))
    definitions = fleet().types
    seen = set()
    for rule in result.rules:
        key = (rule.equipment_type, rule.fault_type)
        if key in seen or rule.equipment_type not in definitions:
            raise ValueError("duplicate or unregistered rule type")
        seen.add(key)
        if rule.sensor and rule.sensor not in definitions[rule.equipment_type].sensors:
            raise ValueError("rule references unknown sensor")
    return result


def simulation():
    result = Simulation.model_validate(load("simulation.yaml"))
    definitions = fleet().types
    for scenario in result.scenarios.values():
        if scenario.equipment_type not in definitions or (scenario.sensor and scenario.sensor not in definitions[scenario.equipment_type].sensors):
            raise ValueError("scenario references unknown sensor/type")
    return result


def logging_setup():
    import logging
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")

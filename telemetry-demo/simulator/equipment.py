"""Simple synthetic relationships; these are not mechanical/safety models."""
import hashlib
from datetime import datetime, timezone
from uuid import uuid4
import numpy as np
from common.config import EquipmentType, Scenario
from common.telemetry import Telemetry


class Machine:
    def __init__(self, identity: str, kind: str, spec: EquipmentType, seed: int):
        self.identity, self.kind, self.spec = identity, kind, spec
        stable = int.from_bytes(hashlib.sha256(identity.encode()).digest()[:8], 'big')
        self.rng = np.random.default_rng(np.random.SeedSequence([seed, stable]))
        self.values = {name: float(sensor.initial) for name, sensor in spec.sensors.items()}

    def step(self, interval: float, scenario: Scenario | None = None):
        old = self.values.copy()
        targets = {name: sensor.target for name, sensor in self.spec.sensors.items()}
        if self.kind == 'generator':
            targets['engine_temperature'] = 65 + .25 * old['load_percent']
            targets['fuel_level_percent'] = max(0, old['fuel_level_percent'] - .0005 * interval)
        elif self.kind == 'pump':
            targets['outlet_pressure'] += .008 * (old['flow_rate'] - self.spec.sensors['flow_rate'].target)
            targets['motor_temperature'] += .03 * (old['flow_rate'] - self.spec.sensors['flow_rate'].target)
        else:
            targets['discharge_temperature'] += .5 * (old['motor_current'] - self.spec.sensors['motor_current'].target)
        for name, sensor in self.spec.sensors.items():
            response = sensor.response
            if scenario and scenario.sensor == name:
                targets[name], response = scenario.target, scenario.response
            value = old[name] + (1 - (1-response)**interval) * (targets[name]-old[name]) + self.rng.normal(0, sensor.noise * interval**.5)
            # Only physical bounds apply to injected faults. Healthy bounds stabilize the demo.
            recovering = old[name] < sensor.normal[0] or old[name] > sensor.normal[1]
            if not (scenario and scenario.sensor == name) and not recovering and name != 'fuel_level_percent':
                value = np.clip(value, *sensor.normal)
            value = max(sensor.minimum, value)
            if sensor.maximum is not None:
                value = min(sensor.maximum, value)
            self.values[name] = round(float(value), 5)
        return Telemetry(schema_version=1, event_id=uuid4(), equipment_id=self.identity, equipment_type=self.kind,
                         timestamp=datetime.now(timezone.utc), readings=self.values.copy(),
                         error_code=scenario.code if scenario and scenario.kind == 'error_code' else None)

import asyncio
import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from uuid import uuid4
from pydantic import BaseModel, Field

from common.config import fleet, simulation, load, logging_setup
from simulator.control import directory, atomic_json
from simulator.equipment import Machine
from simulator.ground_truth import record
from simulator.producer import Publisher

log = logging.getLogger(__name__)


class Scheduled(BaseModel):
    equipment: str
    scenario: str
    start_delay: float = Field(ge=0)
    duration: float = Field(gt=0)


class Controller:
    def __init__(self, registry, settings):
        self.registry, self.settings, self.active = registry, settings, {}

    def clear(self, identity):
        previous = self.active.pop(identity, None)
        if previous:
            record(dict(previous['truth'], action='end', ended_at=datetime.now(timezone.utc).isoformat()))
            log.info('Scenario cleared %s', identity)

    def apply(self, command):
        identity = command['equipment']
        if identity not in self.registry:
            raise ValueError('unknown equipment')
        if command['action'] == 'clear':
            self.clear(identity)
            return
        if command['action'] != 'inject':
            raise ValueError('unknown command')
        name = command['scenario']
        scenario = self.settings.scenarios[name]
        if scenario.equipment_type != self.registry[identity]['equipment_type']:
            raise ValueError('scenario/equipment mismatch')
        duration = command.get('duration') if command.get('duration') is not None else scenario.duration
        if duration is not None and duration <= 0:
            raise ValueError('duration must be positive')
        self.clear(identity)
        truth = dict(scenario_id=command.get('command_id', str(uuid4())), equipment_id=identity,
                     equipment_type=scenario.equipment_type, scenario=name,
                     started_at=datetime.now(timezone.utc).isoformat(), expected_detection=scenario.expected_detection,
                     expected_fault=scenario.expected_fault, fault_expected=scenario.fault_expected)
        self.active[identity] = dict(scenario=scenario, end=time.monotonic()+duration if duration else None, truth=truth)
        record(dict(truth, action='start'))
        log.info('Scenario injected %s %s', identity, name)

    def poll(self):
        root = directory()
        (root / 'pending').mkdir(parents=True, exist_ok=True)
        for path in sorted((root / 'pending').glob('*.json')):
            ack = root / 'ack' / path.name
            if ack.exists():
                path.unlink()
                continue
            try:
                self.apply(json.loads(path.read_text()))
                result = {'success': True}
            except Exception as exc:
                log.exception('Control command failed %s', path.name)
                result = {'success': False, 'error': str(exc)}
            atomic_json(ack, result)
            path.unlink()
        for identity, active in list(self.active.items()):
            if active['end'] is not None and time.monotonic() >= active['end']:
                self.clear(identity)
        atomic_json(root / 'status.json', {'updated_at': datetime.now(timezone.utc).isoformat(),
                    'active': {identity: value['truth'] for identity, value in self.active.items()}})


async def main():
    logging_setup()
    configuration, settings = fleet(), simulation()
    registry = configuration.registry()
    interval = float(os.getenv('SIMULATION_INTERVAL_SECONDS', settings.interval))
    if interval <= 0:
        raise ValueError('sampling interval must be positive')
    seed = int(os.getenv('SIMULATION_RANDOM_SEED', settings.seed))
    control = Controller(registry, settings)
    schedule = [Scheduled.model_validate(item) for item in load('demo_scenarios.yaml')['scenarios']]
    for item in schedule:
        if item.equipment not in registry or item.scenario not in settings.scenarios or settings.scenarios[item.scenario].equipment_type != registry[item.equipment]['equipment_type']:
            raise ValueError('invalid scheduled scenario')
    publisher = Publisher()
    await publisher.initialize()
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    log.info('Simulator starting fleet=%s interval=%s seed=%s', len(registry), interval, seed)

    async def run_machine(identity, metadata):
        machine = Machine(identity, metadata['equipment_type'], configuration.types[metadata['equipment_type']], seed)
        while not stop.is_set():
            start = time.monotonic()
            active = control.active.get(identity)
            scenario = active['scenario'] if active else None
            event = machine.step(interval, scenario)
            payload = b'{malformed JSON' if scenario and scenario.kind == 'malformed' else event.model_dump_json().encode()
            await publisher.send(identity, payload)
            await asyncio.sleep(max(0, interval - (time.monotonic()-start)))

    async def commands():
        started, summary = time.monotonic(), time.monotonic()
        pending = list(schedule) if os.getenv('SIMULATION_SCHEDULE_ENABLED', str(settings.schedule_enabled)).lower() == 'true' else []
        while not stop.is_set():
            control.poll()
            for item in pending[:]:
                if time.monotonic()-started >= item.start_delay:
                    control.apply(dict(action='inject', **item.model_dump()))
                    pending.remove(item)
            if time.monotonic()-summary >= 10:
                log.info('Published events=%s active_scenarios=%s', publisher.count, len(control.active))
                summary = time.monotonic()
            await asyncio.sleep(.2)

    tasks = [asyncio.create_task(run_machine(i, m)) for i, m in registry.items()] + [asyncio.create_task(commands())]
    stop_task = asyncio.create_task(stop.wait())
    done, _ = await asyncio.wait([*tasks, stop_task], return_when=asyncio.FIRST_COMPLETED)
    try:
        for task in done:
            task.result()
    finally:
        for task in [*tasks, stop_task]:
            task.cancel()
        await asyncio.gather(*tasks, stop_task, return_exceptions=True)
        publisher.close()


if __name__ == '__main__':
    asyncio.run(main())

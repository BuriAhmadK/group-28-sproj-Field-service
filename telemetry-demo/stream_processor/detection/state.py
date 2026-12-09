import json
import logging
import pandas as pd
from common.telemetry import validate_event
from stream_processor.detection.lifecycle import evaluate


def make_fault_state_function(fleet, rules, max_gap, configuration_version=None):
    def process(key, frames, state):
        from common.config import logging_setup
        logging_setup()
        snapshot = json.loads(state.get[0]) if state.exists else {}
        previous_version = snapshot.get('configuration_version')
        if previous_version and previous_version != configuration_version:
            raise ValueError('Detector configuration changed; explicit state migration required')
        if configuration_version:
            snapshot['configuration_version'] = configuration_version
        # Arrow may split a group across frames; sorting each frame alone would be incorrect.
        rows = pd.concat(list(frames), ignore_index=True).sort_values(['partition', 'offset'])
        output, rejected = [], 0
        for row in rows.itertuples(index=False):
            try:
                event = validate_event(bytes(row.value), row.key, fleet)
            except (ValueError, TypeError, UnicodeError) as exc:
                rejected += 1
                logging.getLogger(__name__).warning('Validation rejected partition=%s offset=%s: %s', row.partition, row.offset, str(exc)[:180])
                continue
            metadata = dict(kafka_topic=row.topic, kafka_partition=int(row.partition), kafka_offset=int(row.offset))
            for lifecycle in evaluate(event, snapshot, rules, metadata, max_gap):
                evidence = lifecycle['evidence']
                if configuration_version:
                    evidence['configuration_version'] = configuration_version
                    evidence['rule_id'] = f'{event.equipment_type}:{lifecycle["fault_type"]}'
                if evidence.get('sensor'):
                    evidence['unit'] = fleet.types[event.equipment_type].sensors[evidence['sensor']].unit
                output.append({'payload': json.dumps(lifecycle)})
        state.update((json.dumps(snapshot),))
        logging.getLogger(__name__).debug('Detection group=%s input=%s rejected=%s lifecycle=%s', key, len(rows), rejected, len(output))
        yield pd.DataFrame(output, columns=['payload'])
    return process

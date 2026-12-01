import json
import logging
import pandas as pd
from common.telemetry import validate_event
from stream_processor.detection.lifecycle import evaluate


def state_function(fleet, rules, max_gap):
    def process(key, frames, state):
        from common.config import logging_setup
        logging_setup()
        snapshot = json.loads(state.get[0]) if state.exists else {}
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
                if evidence.get('sensor'):
                    evidence['unit'] = fleet.types[event.equipment_type].sensors[evidence['sensor']].unit
                output.append({'payload': json.dumps(lifecycle)})
        state.update((json.dumps(snapshot),))
        logging.getLogger(__name__).debug('Detection group=%s input=%s rejected=%s lifecycle=%s', key, len(rows), rejected, len(output))
        yield pd.DataFrame(output, columns=['payload'])
    return process

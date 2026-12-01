import json
import logging
import os
from pathlib import Path
from datetime import datetime, timezone


def record(value):
    root = Path(os.getenv('GROUND_TRUTH_PATH', '/data/ground_truth'))
    root.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc)
    with (root / f'{now:%Y-%m-%d}.jsonl').open('a') as f:
        f.write(json.dumps(dict(value, recorded_at=now.isoformat())) + '\n')
        f.flush()
    logging.getLogger(__name__).info('Ground truth %s %s', value['action'], value['equipment_id'])

"""Fail the application if a query stops; publish a lightweight heartbeat."""
import json
import logging
from pathlib import Path
import time

log = logging.getLogger(__name__)


def supervise_queries(queries):
    while True:
        for query in queries:
            if not query.isActive:
                raise RuntimeError(f'Query {query.name} terminated: {query.exception()}')
            progress = query.lastProgress
            if progress:
                log.info('Progress query=%s batch=%s input=%s',
                         query.name, progress['batchId'], progress['numInputRows'])
        temporary = Path('/tmp/spark-status.tmp')
        temporary.write_text(json.dumps({'queries': [q.name for q in queries], 'updated_at': time.time()}))
        temporary.replace('/tmp/spark-status.json')
        time.sleep(10)

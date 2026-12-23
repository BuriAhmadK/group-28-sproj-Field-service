"""Initialize schemas, equipment, and configuration before queries start."""
import logging
import time

import psycopg
from psycopg.types.json import Jsonb

from common.provenance import processing_configuration
from database.connection import connect
from database.migrate import apply_migrations
from database.jira_outbox import activate_ticketing, jira_enabled

log = logging.getLogger(__name__)


def initialize_database(equipment, detection, stale_after_seconds):
    version, document = processing_configuration(equipment, detection)
    for attempt in range(10):
        try:
            with connect() as connection:
                apply_migrations(connection)
                if jira_enabled():
                    activate_ticketing(connection)
                for identity, metadata in equipment.registry().items():
                    connection.execute('''INSERT INTO equipment
                        (equipment_id,equipment_type,equipment_name) VALUES (%s,%s,%s)
                        ON CONFLICT(equipment_id) DO UPDATE SET
                        equipment_name=EXCLUDED.equipment_name,equipment_type=EXCLUDED.equipment_type''',
                        (identity, metadata['equipment_type'], metadata['equipment_name']))
                connection.execute('''INSERT INTO processing_configurations(version,document)
                    VALUES (%s,%s) ON CONFLICT DO NOTHING''', (version, Jsonb(document)))
                connection.execute('''INSERT INTO gold.reporting_settings(singleton,stale_after_seconds)
                    VALUES (true,%s) ON CONFLICT(singleton) DO UPDATE SET
                    stale_after_seconds=EXCLUDED.stale_after_seconds''', (stale_after_seconds,))
            return version
        except psycopg.OperationalError:
            log.exception('Database initialization failed attempt=%s', attempt + 1)
            time.sleep(min(2 ** attempt, 10))
    raise RuntimeError('PostgreSQL unavailable')

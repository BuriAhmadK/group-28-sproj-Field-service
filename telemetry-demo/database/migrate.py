"""Apply ordered, immutable SQL migrations to new and existing databases."""
import hashlib
from pathlib import Path

DATABASE_DIRECTORY = Path(__file__).resolve().parent


def apply_migrations(connection):
    # Serialize startup when more than one application initializes the database.
    connection.execute('SELECT pg_advisory_xact_lock(28001208)')
    connection.execute((DATABASE_DIRECTORY / 'init.sql').read_text())
    connection.execute('''CREATE TABLE IF NOT EXISTS schema_migrations (
        filename TEXT PRIMARY KEY, sha256 TEXT NOT NULL,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT now())''')
    for path in sorted((DATABASE_DIRECTORY / 'migrations').glob('*.sql')):
        contents = path.read_text()
        checksum = hashlib.sha256(contents.encode()).hexdigest()
        existing = connection.execute(
            'SELECT sha256 FROM schema_migrations WHERE filename=%s', (path.name,)
        ).fetchone()
        if existing:
            if existing[0] != checksum:
                raise ValueError(f'Applied migration changed: {path.name}; add a new migration')
            continue
        connection.execute(contents)
        connection.execute('INSERT INTO schema_migrations(filename,sha256) VALUES (%s,%s)',
                           (path.name, checksum))

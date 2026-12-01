"""Atomic local command queue. No network control server is needed."""
import argparse
import json
import os
from pathlib import Path
from uuid import uuid4


def directory():
    return Path(os.getenv('CONTROL_PATH', '/data/control'))


def atomic_json(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(value, indent=2))
    temporary.replace(path)


def submit(command):
    identity = str(uuid4())
    atomic_json(directory() / 'pending' / f'{identity}.json', dict(command, command_id=identity))
    return identity


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action', required=True)
    inject = sub.add_parser('inject')
    inject.add_argument('--equipment', required=True)
    inject.add_argument('--scenario', required=True)
    inject.add_argument('--duration', type=float)
    clear = sub.add_parser('clear')
    clear.add_argument('--equipment', required=True)
    sub.add_parser('status')
    args = vars(parser.parse_args())
    if args['action'] == 'status':
        path = directory() / 'status.json'
        print(path.read_text() if path.exists() else 'Simulator has not written status yet')
    else:
        print(submit(args))


if __name__ == '__main__':
    main()

"""Run the independently deployed Jira maintenance worker."""
import argparse
import logging
import time

from database.connection import connect
from database.jira_outbox import jira_enabled
from database.migrate import apply_migrations
from integrations.jira.create_fault_tickets import submit_one
from integrations.jira.jira_client import JiraClient
from integrations.jira.settings import JiraSettings
from integrations.jira.sync_ticket_status import sync_due_tickets
from integrations.jira.ticket_repository import reopen_creation_request

log = logging.getLogger(__name__)


def main():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s %(message)s')
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group()
    action.add_argument('--reconcile', metavar='MAINTENANCE_ID', help='Search Jira again for a request needing review')
    action.add_argument('--retry-confirmed-absent', metavar='MAINTENANCE_ID', help='Retry a review request after confirming no Jira ticket exists')
    args = parser.parse_args()
    if args.reconcile or args.retry_confirmed_absent:
        if not reopen_creation_request(args.reconcile or args.retry_confirmed_absent, bool(args.retry_confirmed_absent)):
            parser.error('No matching creation request in REVIEW_REQUIRED state')
        return
    if not jira_enabled():
        log.info('Jira integration disabled (JIRA_ENABLED=false)')
        return
    settings = JiraSettings.from_environment()
    with connect() as connection:
        apply_migrations(connection)
    client = JiraClient(settings)
    log.info('Jira worker started project=%s', settings.project_key)
    try:
        while True:
            submit_one(client, settings)
            sync_due_tickets(client, settings)
            time.sleep(settings.create_poll_seconds)
    finally:
        client.close()


if __name__ == '__main__':
    main()

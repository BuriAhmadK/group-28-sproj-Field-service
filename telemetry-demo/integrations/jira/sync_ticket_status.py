"""Read technician workflow status for local reporting and maintenance deduplication."""
import logging
from integrations.jira.jira_client import JiraError
from integrations.jira import ticket_repository as repository

log = logging.getLogger(__name__)


def sync_due_tickets(client, settings):
    for ticket in repository.tickets_due_for_sync():
        identity = ticket['maintenance_id']
        try:
            issue = client.get_issue(ticket['jira_issue_id'])
            repository.record_ticket_status(ticket, issue, settings.site_url, settings.status_poll_seconds)
        except JiraError as error:
            repository.defer_ticket_status(identity, str(error), max(60, error.retry_after, settings.status_poll_seconds))
            log.warning('Jira status sync failed maintenance=%s: %s', identity, error)
            if error.status == 429:
                break

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from integrations.jira import create_fault_tickets as creation
from integrations.jira.jira_client import JiraError


@pytest.fixture
def queued(monkeypatch):
    job = dict(maintenance_id=uuid4(), equipment_id='PUMP-001', fault_type='EXCESSIVE_VIBRATION',
               detection_method='THRESHOLD', severity='HIGH', detected_at=datetime.now(timezone.utc),
               evidence={'sensor': 'vibration', 'observed_value': 9.2, 'threshold': 7, 'operator': '>', 'unit': 'mm/s'},
               previous_state='PENDING', attempt_count=1, reconcile_count=0)
    repository = Mock()
    repository.claim_creation_request.return_value = job
    monkeypatch.setattr(creation, 'repository', repository)
    client = Mock()
    client.find_by_label.return_value = []
    settings = SimpleNamespace(project_key='KAN', issue_type_id='10003', site_url='https://example.atlassian.net')
    return job, repository, client, settings


def test_created_issue_is_mapped_with_searchable_stable_label(queued):
    job, repo, client, settings = queued
    client.create_issue.return_value = {'id': '1234', 'key': 'KAN-1'}
    assert creation.submit_one(client, settings)
    payload = client.create_issue.call_args.args[0]['fields']
    assert payload['project']['key'] == 'KAN'
    assert payload['issuetype']['id'] == '10003'
    assert creation.correlation_label(job['maintenance_id']) in payload['labels']
    assert '9.2 mm/s' in str(payload['description'])
    repo.record_created_ticket.assert_called_once_with(job['maintenance_id'], client.create_issue.return_value, settings.site_url)


def test_reconciliation_adopts_existing_ticket_without_post(queued):
    job, repo, client, settings = queued
    job['previous_state'] = 'SENDING'
    client.find_by_label.return_value = [{'id': '1234', 'key': 'KAN-1'}]
    creation.submit_one(client, settings)
    client.create_issue.assert_not_called()
    repo.record_created_ticket.assert_called_once()


@pytest.mark.parametrize('count,state', [(1, 'UNCERTAIN'), (6, 'REVIEW_REQUIRED')])
def test_uncertain_creation_never_blindly_resubmits(queued, count, state):
    job, repo, client, settings = queued
    job.update(previous_state='UNCERTAIN', reconcile_count=count)
    creation.submit_one(client, settings)
    client.create_issue.assert_not_called()
    assert repo.reschedule_creation.call_args.args[1] == state


def test_failed_preflight_retries_without_post(queued):
    job, repo, client, settings = queued
    client.find_by_label.side_effect = JiraError('network unavailable')
    creation.submit_one(client, settings)
    client.create_issue.assert_not_called()
    assert repo.reschedule_creation.call_args.args[1] == 'PENDING'


@pytest.mark.parametrize('error,state', [
    (JiraError('rate limited', 429, 45), 'PENDING'),
    (JiraError('server error', 503, uncertain=True), 'UNCERTAIN'),
    (JiraError('invalid fields', 400), 'REVIEW_REQUIRED'),
])
def test_failed_creation_classification(queued, error, state):
    job, repo, client, settings = queued
    client.create_issue.side_effect = error
    creation.submit_one(client, settings)
    assert repo.reschedule_creation.call_args.args[1] == state
    assert repo.reschedule_creation.call_args.args[3] >= error.retry_after

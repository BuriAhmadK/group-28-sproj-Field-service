"""Construct maintenance tickets and deliver/reconcile queued creation requests."""
import logging
from integrations.jira.jira_client import JiraError
from integrations.jira import ticket_repository as repository

log = logging.getLogger(__name__)


def correlation_label(maintenance_id):
    return f'sproj-maintenance-{maintenance_id}'


def ticket_payload(job, settings):
    equipment = job['equipment_id']
    fault = job['fault_type']
    evidence = job['evidence']
    paragraphs = [
        f'Equipment: {equipment}', f'Fault type: {fault}',
        f'Severity: {job["severity"]}', f'Detection method: {job["detection_method"]}',
        f'Detected at (UTC): {job["detected_at"].isoformat()}',
        f'Opening incident ID: {job["maintenance_id"]}',
    ]
    if 'error_code' in evidence:
        paragraphs.append(f'Error code: {evidence["error_code"]}')
    if 'sensor' in evidence:
        paragraphs.append(f'Sensor: {evidence["sensor"]}; observed: {evidence.get("observed_value")} '
                          f'{evidence.get("unit", "")}; threshold: {evidence.get("operator")} {evidence.get("threshold")}')
    if 'observed_duration_seconds' in evidence:
        paragraphs.append(f'Abnormal duration: {evidence["observed_duration_seconds"]} seconds')
    paragraphs.append('Inspect the equipment and update this maintenance task as work progresses. '
                      'Sensor recovery and technician completion are tracked independently.')
    return {'fields': {
        'project': {'key': settings.project_key}, 'issuetype': {'id': settings.issue_type_id},
        'summary': f'[{job["severity"]}] {equipment}: {fault.replace("_", " ").title()}',
        'description': {'type': 'doc', 'version': 1, 'content': [
            {'type': 'paragraph', 'content': [{'type': 'text', 'text': paragraph}]}
            for paragraph in paragraphs
        ]},
        'labels': ['sproj-telemetry', correlation_label(job['maintenance_id']),
                   f'equipment-{equipment.lower()}', f'fault-{fault.lower().replace("_", "-")}',
                   f'severity-{job["severity"].lower()}'],
    }}


def retry_delay(job, minimum=0):
    return max(minimum, min(300, 2 ** min(job['attempt_count'], 8)))


def submit_one(client, settings):
    job = repository.claim_creation_request()
    if job is None:
        return False
    identity = job['maintenance_id']
    reconciling = job['previous_state'] != 'PENDING'
    label = correlation_label(identity)
    try:
        matches = client.find_by_label(label)
    except JiraError as error:
        state = ('UNCERTAIN' if reconciling else 'PENDING') if error.retryable else 'REVIEW_REQUIRED'
        repository.reschedule_creation(identity, state, str(error), retry_delay(job, error.retry_after))
        log.warning('Jira search failed maintenance=%s: %s', identity, error)
        return True
    if len(matches) > 1:
        repository.reschedule_creation(identity, 'REVIEW_REQUIRED', 'Multiple Jira tickets match the maintenance label', 0)
        log.error('Multiple tickets match maintenance=%s', identity)
        return True
    if matches:
        repository.record_created_ticket(identity, matches[0], settings.site_url)
        log.info('Reconciled Jira ticket maintenance=%s key=%s', identity, matches[0]['key'])
        return True
    if reconciling:
        # Jira search is eventually consistent. Never assume a negative result
        # means a timed-out POST did not create an issue.
        state = 'REVIEW_REQUIRED' if job['reconcile_count'] >= 6 else 'UNCERTAIN'
        repository.reschedule_creation(identity, state, 'Creation outcome unknown; no matching Jira ticket found',
                                      max(15, retry_delay(job)))
        return True
    try:
        result = client.create_issue(ticket_payload(job, settings))
    except JiraError as error:
        if error.uncertain:
            state = 'UNCERTAIN'
        else:
            state = 'PENDING' if error.retryable else 'REVIEW_REQUIRED'
        repository.reschedule_creation(identity, state, str(error), retry_delay(job, error.retry_after))
        log.warning('Jira creation deferred maintenance=%s state=%s: %s', identity, state, error)
    else:
        repository.record_created_ticket(identity, result, settings.site_url)
        log.info('Created Jira ticket maintenance=%s key=%s', identity, result['key'])
    return True

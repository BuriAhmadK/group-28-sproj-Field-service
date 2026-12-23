"""The small subset of Jira Cloud REST v3 used by the maintenance worker."""
from math import ceil
import time

import requests


class JiraError(Exception):
    def __init__(self, message, status=None, retry_after=0, uncertain=False):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after
        self.uncertain = uncertain

    @property
    def retryable(self):
        return self.status is None or self.status == 429 or self.status >= 500


class JiraClient:
    def __init__(self, settings):
        self.settings = settings
        self.session = requests.Session()
        self.session.auth = (settings.email, settings.token)
        self.session.headers.update({'Accept': 'application/json'})
        self.rate_limited_until = 0.0

    def close(self):
        self.session.close()

    def _request(self, method, path, **kwargs):
        creating = method == 'POST' and path == '/issue'
        remaining = ceil(self.rate_limited_until - time.monotonic())
        if remaining > 0:
            raise JiraError('Jira rate limit cooldown', 429, remaining)
        try:
            response = self.session.request(method, self.settings.api_base_url + '/rest/api/3' + path,
                                            timeout=(5, 15), allow_redirects=False, **kwargs)
        except requests.ConnectTimeout as exc:
            # Requests documents ConnectTimeout as safe to retry.
            raise JiraError('Jira connection timed out') from exc
        except requests.RequestException as exc:
            raise JiraError('Jira network request failed', uncertain=creating) from exc
        if not 200 <= response.status_code < 300:
            try:
                retry_after = max(0, int(response.headers.get('Retry-After', '0')))
            except ValueError:
                retry_after = 0
            if response.status_code == 429:
                # A single small worker can conservatively pause all Jira calls.
                retry_after = max(2, retry_after)
                self.rate_limited_until = time.monotonic() + retry_after
            # A server-side error to a create can arrive after Jira persisted it.
            raise JiraError(f'Jira HTTP {response.status_code}', response.status_code,
                            retry_after, creating and (response.status_code >= 500 or response.status_code in (408, 409)))
        try:
            return response.json()
        except ValueError as exc:
            raise JiraError('Jira returned invalid JSON', uncertain=creating) from exc

    def find_by_label(self, label):
        params = {
            'jql': f'project = "{self.settings.project_key}" AND labels = "{label}"',
            'fields': 'key', 'maxResults': 2,
        }
        matches = []
        while True:
            result = self._request('GET', '/search/jql', params=params)
            issues = result.get('issues')
            if not isinstance(issues, list) or any(not item.get('id') or not item.get('key') for item in issues):
                raise JiraError('Jira search returned invalid issues')
            matches.extend(issues)
            token = result.get('nextPageToken')
            if len(matches) >= 2 or not token:
                return matches
            if token == params.get('nextPageToken'):
                raise JiraError('Jira search repeated its pagination token')
            params['nextPageToken'] = token

    def create_issue(self, payload):
        result = self._request('POST', '/issue', json=payload)
        if not result.get('id') or not result.get('key'):
            raise JiraError('Jira creation response lacked an ID or key', uncertain=True)
        return result

    def get_issue(self, issue_id):
        issue = self._request('GET', f'/issue/{issue_id}', params={
            'fields': 'status,assignee,updated,statuscategorychangedate',
        })
        status = issue.get('fields', {}).get('status') or {}
        if (issue.get('id') != str(issue_id) or not issue.get('key') or not status.get('name')
                or not status.get('statusCategory', {}).get('key')):
            raise JiraError('Jira returned incomplete ticket status')
        return issue

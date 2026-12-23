"""Runtime configuration of the local Jira worker."""
from dataclasses import dataclass, field
import os
from urllib.parse import urlsplit


@dataclass(frozen=True)
class JiraSettings:
    site_url: str
    api_base_url: str
    email: str
    token: str = field(repr=False)
    project_key: str
    issue_type_id: str
    create_poll_seconds: float
    status_poll_seconds: float

    @classmethod
    def from_environment(cls):
        def required(name):
            value = os.getenv(name, '').strip()
            if not value:
                raise ValueError(f'Missing required setting {name}')
            return value

        site = required('JIRA_SITE_URL').rstrip('/')
        api = required('JIRA_API_BASE_URL').rstrip('/')
        site_parts, api_parts = urlsplit(site), urlsplit(api)
        if (site_parts.scheme != 'https' or not site_parts.netloc.endswith('.atlassian.net')
                or site_parts.path or site_parts.query or site_parts.fragment):
            raise ValueError('JIRA_SITE_URL must be an Atlassian HTTPS site URL')
        if api != site and not (api_parts.scheme == 'https' and api_parts.netloc == 'api.atlassian.com'
                                and api_parts.path.startswith('/ex/jira/')
                                and not api_parts.query and not api_parts.fragment):
            raise ValueError('JIRA_API_BASE_URL must be the Jira site or scoped API gateway')
        create_poll = float(os.getenv('JIRA_CREATE_POLL_SECONDS', '2'))
        status_poll = float(os.getenv('JIRA_STATUS_POLL_SECONDS', '15'))
        if not (1 <= create_poll <= 60 and 5 <= status_poll <= 3600):
            raise ValueError('Jira polling intervals are outside supported bounds')
        project = required('JIRA_PROJECT_KEY')
        if not project.isalnum():
            raise ValueError('JIRA_PROJECT_KEY must be an alphanumeric Jira key')
        return cls(site, api, required('JIRA_EMAIL'), required('JIRA_API_TOKEN'),
                   project, required('JIRA_ISSUE_TYPE_ID'), create_poll, status_poll)

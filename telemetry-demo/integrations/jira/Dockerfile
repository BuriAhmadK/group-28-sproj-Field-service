FROM python:3.11.11-slim-bookworm
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app
COPY integrations/jira/requirements.txt /app/jira-requirements.txt
RUN pip install --no-cache-dir -r jira-requirements.txt
COPY database database
COPY integrations integrations
CMD ["python", "-m", "integrations.jira.main"]

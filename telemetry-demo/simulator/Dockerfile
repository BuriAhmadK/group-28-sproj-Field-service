FROM python:3.11.11-slim-bookworm
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY infrastructure infrastructure
COPY common common
COPY simulator simulator
COPY config config
COPY tests tests
COPY pytest.ini pytest.ini
CMD ["python", "-m", "simulator.main"]

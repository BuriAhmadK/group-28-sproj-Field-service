FROM python:3.11.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
COPY requirements.txt /app/requirements.txt
COPY stream_processor/requirements.txt /app/spark-requirements.txt
RUN pip install --no-cache-dir -r spark-requirements.txt
# Resolve the exact Scala 2.12 connector and transitives at build time, not each restart.
COPY scripts/ivy-settings.xml scripts/resolve_connector.py /tmp/
RUN spark-submit --conf spark.jars.ivySettings=/tmp/ivy-settings.xml --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 /tmp/resolve_connector.py && \
    cp /root/.ivy2/jars/*.jar "$SPARK_HOME/jars/" && rm -rf /root/.ivy2
COPY infrastructure infrastructure
COPY common common
COPY simulator simulator
COPY stream_processor stream_processor
COPY database database
COPY config config
COPY tests tests
COPY pytest.ini pytest.ini
COPY scripts/spark-entrypoint.sh /app/spark-entrypoint.sh
CMD ["sh", "/app/spark-entrypoint.sh"]

"""Build a Kafka read plan for a streaming query.

This function does not instantiate a Python Kafka consumer or start processing.
Spark's JVM connector creates/reuses KafkaConsumer clients when queries execute.
Each query gets a generated group ID and tracks its progress in its checkpoint;
we intentionally do not force kafka.group.id or commit processing offsets to Kafka.
"""
import os


def read_kafka_telemetry(spark, settings):
    """Return a source that reads original telemetry keys, bytes and Kafka metadata."""
    return (spark.readStream.format('kafka')
            .option('kafka.bootstrap.servers', os.getenv(
                'KAFKA_BOOTSTRAP_SERVERS', 'broker-1:9092,broker-2:9092,broker-3:9092'))
            .option('subscribe', os.getenv('KAFKA_TELEMETRY_TOPIC', 'equipment.telemetry'))
            .option('startingOffsets', 'earliest').option('failOnDataLoss', 'true')
            .option('maxOffsetsPerTrigger', settings.max_offsets_per_trigger).load())

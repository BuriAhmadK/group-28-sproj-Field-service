"""Kafka source construction; each query owns its own progress/checkpoint."""
import os


def read_kafka_telemetry(spark, settings):
    return (spark.readStream.format('kafka')
            .option('kafka.bootstrap.servers', os.getenv(
                'KAFKA_BOOTSTRAP_SERVERS', 'broker-1:9092,broker-2:9092,broker-3:9092'))
            .option('subscribe', os.getenv('KAFKA_TELEMETRY_TOPIC', 'equipment.telemetry'))
            .option('startingOffsets', 'earliest').option('failOnDataLoss', 'true')
            .option('maxOffsetsPerTrigger', settings.max_offsets_per_trigger).load())

"""Start the raw archive, live detector, and archived-telemetry processor.

The archive and detector read Kafka independently. The historical processor reads
the archive's Parquet files, then saves silver readings and gold minute summaries.
"""
import logging
import os
from pathlib import Path

from pyspark.sql import SparkSession

from common.config import fleet, rules, simulation, logging_setup
from database.initialize import initialize_database
from stream_processor.settings import PipelineSettings
from stream_processor.read_kafka_telemetry import read_kafka_telemetry
from stream_processor.bronze.archive_raw_telemetry import start_raw_telemetry_archive
from stream_processor.silver.process_archived_telemetry import start_archived_telemetry_processing
from stream_processor.detection.detect_faults import start_fault_detection
from stream_processor.supervision import supervise_queries

log = logging.getLogger(__name__)


def main():
    logging_setup()
    equipment, detection = fleet(), rules()
    settings = PipelineSettings.from_environment(simulation().interval)
    configuration_version = initialize_database(equipment, detection, settings.stale_after_seconds)
    spark = (SparkSession.builder.appName('equipment-telemetry')
             .master(os.getenv('SPARK_MASTER', 'local[4]'))
             .config('spark.sql.shuffle.partitions', os.getenv('SPARK_SHUFFLE_PARTITIONS', '3'))
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    Path(settings.bronze_path).mkdir(parents=True, exist_ok=True)
    queries = []
    try:
        # Each source is a separate read plan, not a single KafkaConsumer object.
        # Starting the queries lets Spark manage their partition-reading clients.
        archive_kafka_source = read_kafka_telemetry(spark, settings)
        detection_kafka_source = read_kafka_telemetry(spark, settings)

        queries.append(start_raw_telemetry_archive(archive_kafka_source, settings))
        queries.append(start_fault_detection(
            detection_kafka_source, settings, equipment, detection, configuration_version))
        queries.append(start_archived_telemetry_processing(
            spark, settings, equipment, detection, configuration_version))
        log.info('Queries started configuration_version=%s', configuration_version)
        supervise_queries(queries)
    finally:
        for query in reversed(queries):
            query.stop()
        spark.stop()


if __name__ == '__main__':
    main()

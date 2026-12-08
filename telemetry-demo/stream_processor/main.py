"""Composition root: configure dependencies, start queries, supervise shutdown."""
import logging
import os
from pathlib import Path

from pyspark.sql import SparkSession

from common.config import fleet, rules, simulation, logging_setup
from database.initialize import initialize_database
from stream_processor.settings import PipelineSettings
from stream_processor.sources import read_kafka_telemetry
from stream_processor.bronze.archive import start_archive_query
from stream_processor.silver.stream import start_curated_query
from stream_processor.detection.stream import start_detection_query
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
        queries.append(start_archive_query(read_kafka_telemetry(spark, settings), settings))
        queries.append(start_detection_query(read_kafka_telemetry(spark, settings), settings,
                                             equipment, detection, configuration_version))
        queries.append(start_curated_query(spark, settings, equipment, detection, configuration_version))
        log.info('Queries started configuration_version=%s', configuration_version)
        supervise_queries(queries)
    finally:
        for query in reversed(queries):
            query.stop()
        spark.stop()


if __name__ == '__main__':
    main()

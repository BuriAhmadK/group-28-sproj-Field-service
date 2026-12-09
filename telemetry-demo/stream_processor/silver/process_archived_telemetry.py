"""Watch bronze Parquet files; save silver readings and gold minute summaries.

This job never reads Kafka and never creates operational fault incidents. Its
initial run backfills committed archive files; later runs process newly added files.
"""
from collections import Counter
import logging

from database.connection import connect
from stream_processor.bronze.archive_raw_telemetry import ARCHIVE_SCHEMA
from stream_processor.gold.minute_summaries import add_event_to_minutes, save_minute_summaries
from stream_processor.silver.save_validated_telemetry import validate_and_save_archived_message
from stream_processor.silver.validation import ArchivedMessage

log = logging.getLogger(__name__)


def process_archived_telemetry_batch(frame, batch_id, equipment, detection, configuration_version):
    summaries, outcomes = {}, Counter()
    try:
        with connect() as connection:
            # Bounded by maxFilesPerTrigger. Iterate instead of collecting the full batch.
            ordered = frame.orderBy('kafka_topic', 'kafka_partition', 'kafka_offset')
            for row in ordered.toLocalIterator():
                message = ArchivedMessage.from_spark_row(row)
                event, readings, outcome = validate_and_save_archived_message(
                    connection, message, equipment, detection, configuration_version)
                outcomes[outcome] += 1
                if event:
                    add_event_to_minutes(summaries, event, readings, configuration_version)
            save_minute_summaries(connection, summaries)
        log.info('Committed archived telemetry batch=%s outcomes=%s minute_groups=%s', batch_id, dict(outcomes), len(summaries))
    except Exception:
        log.exception('Archived telemetry batch=%s rolled back; failing query for checkpoint replay', batch_id)
        raise


def start_archived_telemetry_processing(spark, settings, equipment, detection, configuration_version):
    """Start the Parquet-reading job with its own source-progress checkpoint."""
    source = (spark.readStream.schema(ARCHIVE_SCHEMA)
              .option('maxFilesPerTrigger', settings.silver_max_files_per_trigger)
              .parquet(settings.bronze_path))
    return (source.writeStream.queryName('telemetry_curated')
            .foreachBatch(lambda frame, batch_id: process_archived_telemetry_batch(
                frame, batch_id, equipment, detection, configuration_version))
            .option('checkpointLocation', settings.silver_checkpoint)
            .trigger(processingTime=f'{settings.silver_trigger_seconds} seconds').start())

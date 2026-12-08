"""Read committed bronze files and build silver detail plus gold statistics."""
from collections import Counter
import logging

from database.connection import connect
from stream_processor.bronze.archive import ARCHIVE_SCHEMA
from stream_processor.gold.minute_summaries import add_event_to_minutes, save_minute_summaries
from stream_processor.silver.postgres import save_archived_message
from stream_processor.silver.validation import ArchivedMessage

log = logging.getLogger(__name__)


def write_curated_batch(frame, batch_id, equipment, detection, configuration_version):
    summaries, outcomes = {}, Counter()
    try:
        with connect() as connection:
            # Bounded by maxFilesPerTrigger. Iterate instead of collecting the full batch.
            ordered = frame.orderBy('kafka_topic', 'kafka_partition', 'kafka_offset')
            for row in ordered.toLocalIterator():
                message = ArchivedMessage.from_spark_row(row)
                event, readings, outcome = save_archived_message(
                    connection, message, equipment, detection, configuration_version)
                outcomes[outcome] += 1
                if event:
                    add_event_to_minutes(summaries, event, readings, configuration_version)
            save_minute_summaries(connection, summaries)
        log.info('Committed curated batch=%s outcomes=%s minute_groups=%s', batch_id, dict(outcomes), len(summaries))
    except Exception:
        log.exception('Curated batch=%s rolled back; failing query for checkpoint replay', batch_id)
        raise


def start_curated_query(spark, settings, equipment, detection, configuration_version):
    source = (spark.readStream.schema(ARCHIVE_SCHEMA)
              .option('maxFilesPerTrigger', settings.silver_max_files_per_trigger)
              .parquet(settings.bronze_path))
    return (source.writeStream.queryName('telemetry_curated')
            .foreachBatch(lambda frame, batch_id: write_curated_batch(
                frame, batch_id, equipment, detection, configuration_version))
            .option('checkpointLocation', settings.silver_checkpoint)
            .trigger(processingTime=f'{settings.silver_trigger_seconds} seconds').start())

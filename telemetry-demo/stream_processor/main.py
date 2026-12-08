import logging
import json
from pathlib import Path
import os
import time
from pyspark.sql import SparkSession, functions as F
from common.config import fleet, rules, simulation, logging_setup
from stream_processor.schemas import ENVELOPE
from stream_processor.stateful import state_function
from stream_processor.sinks.postgres import initialize, write_batch

log = logging.getLogger(__name__)


def main():
    logging_setup()
    equipment, detection, settings = fleet(), rules(), simulation()
    initialize(equipment)
    interval = float(os.getenv('SIMULATION_INTERVAL_SECONDS', settings.interval))
    if interval <= 0:
        raise ValueError('sampling interval must be positive')
    spark = (SparkSession.builder.appName('equipment-telemetry').master(os.getenv('SPARK_MASTER', 'local[4]'))
             .config('spark.sql.shuffle.partitions', os.getenv('SPARK_SHUFFLE_PARTITIONS', '3'))
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    def source():
        return (spark.readStream.format('kafka')
                .option('kafka.bootstrap.servers', os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'broker-1:9092,broker-2:9092,broker-3:9092'))
                .option('subscribe', os.getenv('KAFKA_TELEMETRY_TOPIC', 'equipment.telemetry'))
                .option('startingOffsets', 'earliest').option('failOnDataLoss', 'true')
                .option('maxOffsetsPerTrigger', os.getenv('MAX_OFFSETS_PER_TRIGGER', '10000')).load())
    raw = source().withColumn('parsed', F.from_json(F.col('value').cast('string'), ENVELOPE))
    archive = raw.select(
        F.col('topic').alias('kafka_topic'), F.col('partition').alias('kafka_partition'), F.col('offset').alias('kafka_offset'),
        F.col('timestamp').alias('kafka_timestamp'), F.col('key').alias('kafka_key'), F.col('value').alias('raw_payload'),
        F.current_timestamp().alias('archived_at'), F.col('parsed.equipment_id').alias('equipment_id'),
        F.when(F.col('parsed.equipment_type').isin('generator', 'pump', 'compressor'), F.col('parsed.equipment_type')).otherwise('unknown').alias('equipment_type'),
        F.to_timestamp('parsed.timestamp').alias('event_timestamp'))
    archive_checkpoint = os.getenv('ARCHIVE_CHECKPOINT_PATH', '/checkpoints/archive')
    detection_checkpoint = os.getenv('DETECTION_CHECKPOINT_PATH', '/checkpoints/detection')
    if archive_checkpoint == detection_checkpoint:
        raise ValueError('checkpoints must be independent')
    query1 = (archive.writeStream.queryName('telemetry_archive').format('parquet').outputMode('append')
              .option('compression', 'snappy').option('path', os.getenv('PARQUET_ARCHIVE_PATH', '/data/telemetry'))
              .option('checkpointLocation', archive_checkpoint).partitionBy('equipment_type')
              .trigger(processingTime=f"{os.getenv('ARCHIVE_TRIGGER_SECONDS', '30')} seconds").start())
    # Explicit Spark parsing, followed by strict validation of original JSON to reject coerced numeric strings.
    incoming = source().withColumn('parsed', F.from_json(F.col('value').cast('string'), ENVELOPE))
    incoming = incoming.select('topic', 'partition', 'offset', 'value', F.col('key').cast('string').alias('key'), F.col('parsed.equipment_id').alias('equipment_id'))
    events = incoming.groupBy('equipment_id').applyInPandasWithState(
        state_function(equipment, detection.rules, detection.max_gap_intervals * interval),
        outputStructType='payload string', stateStructType='snapshot string', outputMode='Append', timeoutConf='NoTimeout')
    query2 = (events.writeStream.queryName('fault_detection').outputMode('append').foreachBatch(write_batch)
              .option('checkpointLocation', detection_checkpoint)
              .trigger(processingTime=f"{os.getenv('DETECTION_TRIGGER_SECONDS', '5')} seconds").start())
    log.info('Queries started archive_checkpoint=%s detection_checkpoint=%s', archive_checkpoint, detection_checkpoint)
    try:
        while True:
            for query in (query1, query2):
                if not query.isActive:
                    raise RuntimeError(f'Query {query.name} terminated: {query.exception()}')
                progress = query.lastProgress
                if progress:
                    log.info('Progress query=%s batch=%s input=%s', query.name, progress['batchId'], progress['numInputRows'])
            temporary = Path('/tmp/spark-status.tmp')
            temporary.write_text(json.dumps({'queries': [query1.name, query2.name], 'updated_at': time.time()}))
            temporary.replace('/tmp/spark-status.json')
            time.sleep(10)
    finally:
        query1.stop()
        query2.stop()
        spark.stop()


if __name__ == '__main__':
    main()

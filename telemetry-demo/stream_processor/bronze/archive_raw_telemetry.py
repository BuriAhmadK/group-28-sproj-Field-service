"""Preserve Kafka bytes and source coordinates without filtering rejected data."""
from pyspark.sql import functions as F, types as T
from stream_processor.schemas import ENVELOPE

ARCHIVE_SCHEMA = T.StructType([
    T.StructField('kafka_topic', T.StringType()),
    T.StructField('kafka_partition', T.IntegerType()),
    T.StructField('kafka_offset', T.LongType()),
    T.StructField('kafka_timestamp', T.TimestampType()),
    T.StructField('kafka_key', T.BinaryType()),
    T.StructField('raw_payload', T.BinaryType()),
    T.StructField('archived_at', T.TimestampType()),
    T.StructField('equipment_id', T.StringType()),
    T.StructField('event_timestamp', T.TimestampType()),
    T.StructField('equipment_type', T.StringType()),
])


def project_archive_records(source):
    parsed = source.withColumn('parsed', F.from_json(F.col('value').cast('string'), ENVELOPE))
    return parsed.select(
        F.col('topic').alias('kafka_topic'), F.col('partition').alias('kafka_partition'),
        F.col('offset').alias('kafka_offset'), F.col('timestamp').alias('kafka_timestamp'),
        F.col('key').alias('kafka_key'), F.col('value').alias('raw_payload'),
        F.current_timestamp().alias('archived_at'), F.col('parsed.equipment_id').alias('equipment_id'),
        F.when(F.col('parsed.equipment_type').isin('generator', 'pump', 'compressor'),
               F.col('parsed.equipment_type')).otherwise('unknown').alias('equipment_type'),
        F.to_timestamp('parsed.timestamp').alias('event_timestamp'))


def start_raw_telemetry_archive(source, settings):
    return (project_archive_records(source).writeStream.queryName('telemetry_archive')
            .format('parquet').outputMode('append').option('compression', 'snappy')
            .option('path', settings.bronze_path)
            .option('checkpointLocation', settings.archive_checkpoint).partitionBy('equipment_type')
            .trigger(processingTime=f'{settings.archive_trigger_seconds} seconds').start())

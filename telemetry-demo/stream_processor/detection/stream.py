"""The operational fast path: Kafka to checkpointed fault detection."""
from pyspark.sql import functions as F
from stream_processor.schemas import ENVELOPE
from stream_processor.detection.state import make_fault_state_function
from stream_processor.detection.postgres import write_fault_batch


def start_detection_query(source, settings, equipment, detection, configuration_version):
    incoming = source.withColumn('parsed', F.from_json(F.col('value').cast('string'), ENVELOPE))
    incoming = incoming.select('topic', 'partition', 'offset', 'value',
                               F.col('key').cast('string').alias('key'),
                               F.col('parsed.equipment_id').alias('equipment_id'))
    events = incoming.groupBy('equipment_id').applyInPandasWithState(
        make_fault_state_function(equipment, detection.rules,
                       detection.max_gap_intervals * settings.sampling_interval_seconds,
                       configuration_version),
        outputStructType='payload string', stateStructType='snapshot string',
        outputMode='Append', timeoutConf='NoTimeout')
    return (events.writeStream.queryName('fault_detection').outputMode('append').foreachBatch(write_fault_batch)
            .option('checkpointLocation', settings.detection_checkpoint)
            .trigger(processingTime=f'{settings.detection_trigger_seconds} seconds').start())

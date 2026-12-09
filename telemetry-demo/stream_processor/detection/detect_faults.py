"""Validate live Kafka telemetry, evaluate fault rules, and save incident changes.

The input is the dedicated Kafka source passed by main.py, not the Parquet archive.
Rule state survives restarts in the detection checkpoint. SQL reporting later
exposes saved incidents through gold.fault_incidents.
"""
from pyspark.sql import functions as F
from stream_processor.schemas import ENVELOPE
from stream_processor.detection.state import make_fault_state_function
from stream_processor.detection.save_fault_incidents import write_fault_batch


def start_fault_detection(source, settings, equipment, detection, configuration_version):
    """Start the live detector; state.py validates original bytes before evaluation."""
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

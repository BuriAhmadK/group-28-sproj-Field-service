"""Incremental minute statistics, fed only by newly inserted silver events."""
from dataclasses import dataclass


@dataclass
class MinuteStatistics:
    sample_count: int = 0
    value_sum: float = 0
    minimum_value: float = float('inf')
    maximum_value: float = float('-inf')
    threshold_breach_count: int = 0

    def add_reading(self, value, breached):
        self.sample_count += 1
        self.value_sum += value
        self.minimum_value = min(self.minimum_value, value)
        self.maximum_value = max(self.maximum_value, value)
        self.threshold_breach_count += int(breached)


def add_event_to_minutes(summaries, event, readings, configuration_version):
    minute_start = event.timestamp.replace(second=0, microsecond=0)
    for sensor_name, value, unit, breached in readings:
        key = event.equipment_id, sensor_name, minute_start, configuration_version, unit
        summaries.setdefault(key, MinuteStatistics()).add_reading(value, breached)


def save_minute_summaries(connection, summaries):
    """Shares the silver transaction: an event and its statistics commit together."""
    rows = [(*key, stats.sample_count, stats.value_sum, stats.minimum_value,
             stats.maximum_value, stats.threshold_breach_count)
            for key, stats in sorted(summaries.items())]
    with connection.cursor() as cursor:
        cursor.executemany('''INSERT INTO gold.sensor_minute_summary AS current
            (equipment_id,sensor_name,minute_start,configuration_version,unit,
             sample_count,value_sum,minimum_value,maximum_value,threshold_breach_count)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT(equipment_id,sensor_name,minute_start,configuration_version)
            DO UPDATE SET sample_count=current.sample_count+EXCLUDED.sample_count,
                value_sum=current.value_sum+EXCLUDED.value_sum,
                minimum_value=LEAST(current.minimum_value,EXCLUDED.minimum_value),
                maximum_value=GREATEST(current.maximum_value,EXCLUDED.maximum_value),
                threshold_breach_count=current.threshold_breach_count+EXCLUDED.threshold_breach_count''', rows)

"""Read and validate runtime settings once, before starting streaming queries."""
from dataclasses import dataclass
import os
from pathlib import Path


@dataclass(frozen=True)
class PipelineSettings:
    bronze_path: str
    archive_checkpoint: str
    detection_checkpoint: str
    silver_checkpoint: str
    archive_trigger_seconds: float
    detection_trigger_seconds: float
    silver_trigger_seconds: float
    silver_max_files_per_trigger: int
    max_offsets_per_trigger: int
    stale_after_seconds: float
    sampling_interval_seconds: float

    @classmethod
    def from_environment(cls, default_sampling_interval):
        settings = cls(
            bronze_path=os.getenv('PARQUET_ARCHIVE_PATH', '/data/telemetry'),
            archive_checkpoint=os.getenv('ARCHIVE_CHECKPOINT_PATH', '/checkpoints/archive'),
            detection_checkpoint=os.getenv('DETECTION_CHECKPOINT_PATH', '/checkpoints/detection'),
            silver_checkpoint=os.getenv('SILVER_CHECKPOINT_PATH', '/checkpoints/silver'),
            archive_trigger_seconds=float(os.getenv('ARCHIVE_TRIGGER_SECONDS', '30')),
            detection_trigger_seconds=float(os.getenv('DETECTION_TRIGGER_SECONDS', '5')),
            silver_trigger_seconds=float(os.getenv('SILVER_TRIGGER_SECONDS', '10')),
            silver_max_files_per_trigger=int(os.getenv('SILVER_MAX_FILES_PER_TRIGGER', '12')),
            max_offsets_per_trigger=int(os.getenv('MAX_OFFSETS_PER_TRIGGER', '10000')),
            stale_after_seconds=float(os.getenv('EQUIPMENT_STALE_AFTER_SECONDS', '120')),
            sampling_interval_seconds=float(os.getenv('SIMULATION_INTERVAL_SECONDS', str(default_sampling_interval))),
        )
        from math import isfinite
        values = (settings.archive_trigger_seconds, settings.detection_trigger_seconds,
                  settings.silver_trigger_seconds, settings.silver_max_files_per_trigger,
                  settings.max_offsets_per_trigger, settings.stale_after_seconds,
                  settings.sampling_interval_seconds)
        if any(not isfinite(value) or value <= 0 for value in values):
            raise ValueError('Pipeline intervals, staleness threshold and batch bounds must be finite and positive')
        paths = [Path(path).resolve() for path in (
            settings.bronze_path, settings.archive_checkpoint,
            settings.detection_checkpoint, settings.silver_checkpoint)]
        for index, path in enumerate(paths):
            for other in paths[index + 1:]:
                if path == other or path in other.parents or other in path.parents:
                    raise ValueError('Archive and checkpoint paths must be separate, non-nested directories')
        return settings

from datetime import datetime, timezone
import time

from src.monitoring.logger import get_pipeline_logger


class RunTracker:
    def __init__(self, run_id, mode, logger=None):
        self.run_id = run_id
        self.mode = mode
        self.logger = logger or get_pipeline_logger()
        self.started_at_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        self._start_mono = time.monotonic()
        self._entity_starts = {}
        self.entities = {}

    def start_entity(self, entity):
        self._entity_starts[entity] = time.monotonic()

    def finish_entity(
        self,
        entity,
        status,
        records_extracted=0,
        soft_deleted=0,
        records_loaded=0,
        error=None,
    ):
        started = self._entity_starts.get(entity, self._start_mono)
        duration = round(time.monotonic() - started, 3)
        self.entities[entity] = {
            "status": status,
            "records_extracted": records_extracted,
            "soft_deleted": soft_deleted,
            "records_loaded": records_loaded,
            "duration_seconds": duration,
            "error": error,
        }

    def to_dict(self):
        return {
            "run_id": self.run_id,
            "mode": self.mode,
            "started_at_utc": self.started_at_utc,
            "duration_seconds": round(time.monotonic() - self._start_mono, 3),
            "entities": self.entities,
        }

    def log_summary(self):
        summary = self.to_dict()
        parts = [
            f"{entity}={stats['status']}(ext={stats['records_extracted']},del={stats['soft_deleted']},load={stats['records_loaded']},{stats['duration_seconds']}s)"
            for entity, stats in summary["entities"].items()
        ]
        self.logger.info(
            "Tổng kết run | run_id=%s | mode=%s | elapsed=%ss | %s",
            summary["run_id"],
            summary["mode"],
            summary["duration_seconds"],
            " | ".join(parts) if parts else "no_entities",
        )
        return summary

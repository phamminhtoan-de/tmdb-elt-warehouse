from datetime import datetime, timezone
import json
import logging
import tempfile
from unittest import enterModuleContext
from unittest.mock import patch

from src import logger


def isolate_logs():
    directory = enterModuleContext(tempfile.TemporaryDirectory())
    enterModuleContext(patch.dict("os.environ", TMDB_LOG_DIR=directory))
    for name in (logger.INGESTION_LOGGER_NAME, "extract", "load"):
        enterModuleContext(patch.object(logging.getLogger(name), "handlers", []))


class FakeMinioStorage:
    def __init__(self, bucket="tmdb-raw"):
        self.bucket = bucket
        self.objects = {}
        self.modified = {}

    def build_uri(self, key_or_prefix):
        return f"s3://{self.bucket}/{str(key_or_prefix).lstrip('/')}"

    def put_bytes(self, object_key, data, content_type="application/octet-stream"):
        self.objects[str(object_key).lstrip("/")] = bytes(data)

    def get_bytes(self, object_key):
        key = str(object_key).lstrip("/")
        if key not in self.objects:
            raise FileNotFoundError(key)
        return self.objects[key]

    def put_json(self, object_key, payload):
        self.put_bytes(
            object_key,
            json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            content_type="application/json",
        )

    def get_json(self, object_key):
        return json.loads(self.get_bytes(object_key).decode("utf-8"))

    def exists(self, object_key):
        return str(object_key).lstrip("/") in self.objects

    def list_keys(self, prefix):
        prefix = str(prefix).lstrip("/")
        return sorted(key for key in self.objects if key.startswith(prefix))

    def list_success_markers(self, prefix):
        prefix = str(prefix).lstrip("/")
        return [
            (key, self.modified.get(key, datetime.now(timezone.utc)))
            for key in sorted(self.objects)
            if key.startswith(prefix) and key.endswith("/_SUCCESS")
        ]


class FakeApiClient:
    def __init__(self, changed_ids=None, not_found_ids=None, fail_ids=None):
        self.calls = []
        self.changed_ids = changed_ids if changed_ids is not None else [550]
        self.not_found_ids = set(not_found_ids or [])
        self.fail_ids = set(fail_ids or [])

    def get_json(self, endpoint, params=None, allow_404_soft_delete=False):
        self.calls.append((endpoint, dict(params or {})))
        if endpoint.endswith("/changes"):
            results = [{"id": item_id, "adult": False} for item_id in self.changed_ids]
            return {"data": {"results": results, "total_pages": 1}, "not_found": False}
        if endpoint == "/genre/movie/list":
            return {"data": {"genres": [{"id": 28, "name": "Action"}]}, "not_found": False}
        item_id = int(endpoint.rsplit("/", 1)[-1])
        if item_id in self.fail_ids:
            raise RuntimeError(f"Simulated API failure for {item_id}")
        if item_id in self.not_found_ids:
            return {"data": None, "not_found": True}
        return {"data": {"id": item_id, "title": f"Movie {item_id}"}, "not_found": False}


class InMemoryStateStore:
    def __init__(self):
        self.checkpoints = {}
        self.checkpoint_order = []
        self.extract_batches = {}

    def save_checkpoint(self, run_id, entity, phase, status, **kwargs):
        key = (run_id, entity, phase)
        record = {"run_id": run_id, "entity": entity, "phase": phase, "status": status, **kwargs}
        self.checkpoints[key] = record
        if phase == "full_ids":
            self.checkpoint_order.append(key)

    def get_checkpoint(self, run_id, entity, phase):
        return self.checkpoints.get((run_id, entity, phase))

    def get_latest_full_checkpoint(self, entity):
        for key in reversed(self.checkpoint_order):
            if key[1] == entity:
                return self.checkpoints[key]
        return None

    def get_pending_full_runs(self, entity, index_uri):
        rows = []
        for (run_id, row_entity, phase), item in self.checkpoints.items():
            if row_entity != entity or phase != "full_ids" or item.get("parquet_path") != index_uri:
                continue
            detail = self.checkpoints.get((run_id, entity, "detail_fetch"))
            if detail and detail.get("status") == "COMPLETED":
                rows.append((item.get("chunk_index", 0), run_id))
        return [run_id for _, run_id in sorted(rows)]

    def init_extract_batches(self, run_id, entity, batches):
        bucket = self.extract_batches.setdefault((run_id, entity), {})
        for batch_index, object_key in batches:
            bucket.setdefault(
                batch_index,
                {
                    "batch_index": batch_index,
                    "object_key": object_key,
                    "record_count": 0,
                    "soft_deleted_count": 0,
                    "status": "PENDING",
                },
            )

    def get_extract_batches(self, run_id, entity):
        return dict(self.extract_batches.get((run_id, entity), {}))

    def upsert_extract_batch_status(
        self,
        run_id,
        entity,
        batch_index,
        object_key,
        status,
        record_count=0,
        soft_deleted_count=0,
    ):
        bucket = self.extract_batches.setdefault((run_id, entity), {})
        bucket[batch_index] = {
            "batch_index": batch_index,
            "object_key": object_key,
            "record_count": record_count,
            "soft_deleted_count": soft_deleted_count,
            "status": status,
        }

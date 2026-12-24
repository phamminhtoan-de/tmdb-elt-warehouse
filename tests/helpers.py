from datetime import datetime, timezone
import json
import logging
import tempfile
from unittest import enterModuleContext
from unittest.mock import patch

from src import logger
from src.load.state_store import (
    _build_checkpoint_dict,
    bronze_model_name,
    make_batch_id,
    to_utc_date,
    to_utc_timestamptz,
)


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
        self.batches = {}
        self.batch_order = []
        self.files = {}
        self.transforms = {}

    def start_batch(
        self,
        run_id,
        entity,
        *,
        extract_mode,
        source_type,
        source_name="tmdb",
        watermark_start=None,
        watermark_end=None,
        cur=None,
    ):
        batch_id = make_batch_id(entity, run_id)
        existing = self.batches.get(batch_id)
        if existing is None:
            self.batches[batch_id] = {
                "batch_id": batch_id,
                "run_id": str(run_id),
                "source_name": source_name,
                "entity_name": str(entity),
                "source_type": source_type,
                "extract_mode": extract_mode,
                "watermark_start": to_utc_timestamptz(watermark_start),
                "watermark_end": to_utc_timestamptz(watermark_end),
                "watermark_applied": False,
                "checkpoint": {},
                "status": "RUNNING",
                "total_records": 0,
                "total_files": 0,
                "total_bytes": 0,
                "retry_count": 0,
                "started_at": datetime.now(timezone.utc),
                "finished_at": None,
                "error_message": None,
            }
            self.batch_order.append(batch_id)
        else:
            if existing["status"] == "FAILED":
                existing["retry_count"] += 1
            existing["source_type"] = source_type
            existing["extract_mode"] = extract_mode
            if watermark_start is not None:
                existing["watermark_start"] = to_utc_timestamptz(watermark_start)
            if watermark_end is not None:
                existing["watermark_end"] = to_utc_timestamptz(watermark_end)
            existing["status"] = "RUNNING"
            existing["finished_at"] = None
            existing["error_message"] = None
        return batch_id

    def finish_batch(
        self,
        run_id,
        entity,
        status,
        *,
        total_records=None,
        total_files=None,
        total_bytes=None,
        error_message=None,
        watermark_start=None,
        watermark_end=None,
        cur=None,
    ):
        batch_id = make_batch_id(entity, run_id)
        row = self.batches.get(batch_id)
        if row is None:
            return
        row["status"] = status
        if total_records is not None:
            row["total_records"] = int(total_records)
        if total_files is not None:
            row["total_files"] = int(total_files)
        if total_bytes is not None:
            row["total_bytes"] = int(total_bytes)
        if watermark_start is not None:
            row["watermark_start"] = to_utc_timestamptz(watermark_start)
        if watermark_end is not None:
            row["watermark_end"] = to_utc_timestamptz(watermark_end)
        row["finished_at"] = datetime.now(timezone.utc)
        row["error_message"] = str(error_message)[:2000] if error_message else None

    def get_batch(self, run_id, entity, cur=None):
        return self.batches.get(make_batch_id(entity, run_id))

    def get_watermark(self, entity):
        applied = [
            row["watermark_end"]
            for row in self.batches.values()
            if row["entity_name"] == entity
            and row["watermark_applied"]
            and row["watermark_end"] is not None
        ]
        return to_utc_date(max(applied)) if applied else None

    def update_watermark(self, entity, sync_date, run_id, cur=None):
        wm_end = to_utc_timestamptz(sync_date)
        batch_id = make_batch_id(entity, run_id)
        row = self.batches.get(batch_id)
        if row is None or wm_end is None:
            return False
        applied = [
            item["watermark_end"]
            for item in self.batches.values()
            if item["entity_name"] == entity
            and item["watermark_applied"]
            and item["watermark_end"] is not None
        ]
        if applied and max(applied) >= wm_end:
            return False
        row["watermark_end"] = wm_end
        row["watermark_applied"] = True
        return True

    def save_checkpoint(
        self,
        run_id,
        entity,
        phase,
        status,
        chunk_index=0,
        last_successful_page=0,
        last_processed_id=None,
        parquet_path=None,
        start_date=None,
        end_date=None,
        extra=None,
        extract_mode=None,
        source_type=None,
    ):
        batch_id = make_batch_id(entity, run_id)
        if batch_id not in self.batches:
            mode = extract_mode or ("full" if phase == "full_ids" else "incremental")
            src = source_type or ("api_full_export" if mode == "full" else "api_incremental")
            self.start_batch(
                run_id,
                entity,
                extract_mode=mode,
                source_type=src,
                watermark_start=start_date,
                watermark_end=end_date,
            )
        row = self.batches[batch_id]
        if start_date is not None:
            row["watermark_start"] = to_utc_timestamptz(start_date)
        if end_date is not None:
            row["watermark_end"] = to_utc_timestamptz(end_date)
        cp = row["checkpoint"]
        existing_phase = dict(cp.get(phase) or {})
        existing_phase.update(
            {
                "status": status,
                "chunk_index": int(chunk_index),
                "last_successful_page": int(last_successful_page),
                "last_processed_id": int(last_processed_id) if last_processed_id is not None else None,
                "updated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            }
        )
        if parquet_path is not None:
            existing_phase["parquet_path"] = str(parquet_path)
        if start_date is not None:
            existing_phase["start_date"] = to_utc_date(start_date).isoformat()
        if end_date is not None:
            existing_phase["end_date"] = to_utc_date(end_date).isoformat()
        if extra:
            existing_phase.update(extra)
        cp["phase"] = phase
        cp[phase] = existing_phase

    def get_checkpoint(self, run_id, entity, phase):
        row = self.batches.get(make_batch_id(entity, run_id))
        if not row or phase not in row["checkpoint"]:
            return None
        return _build_checkpoint_dict(
            run_id,
            entity,
            phase,
            row["checkpoint"][phase],
            row["watermark_start"],
            row["watermark_end"],
        )

    def get_entity_checkpoints(self, run_id, entity):
        row = self.batches.get(make_batch_id(entity, run_id))
        if not row:
            return {}
        return {
            phase: _build_checkpoint_dict(
                run_id, entity, phase, data, row["watermark_start"], row["watermark_end"]
            )
            for phase, data in row["checkpoint"].items()
            if phase != "phase"
        }

    def get_latest_full_checkpoint(self, entity):
        for batch_id in reversed(self.batch_order):
            row = self.batches.get(batch_id)
            if (
                row
                and row["entity_name"] == entity
                and row["extract_mode"] == "full"
                and "full_ids" in row["checkpoint"]
            ):
                return _build_checkpoint_dict(
                    row["run_id"],
                    entity,
                    "full_ids",
                    row["checkpoint"]["full_ids"],
                    row["watermark_start"],
                    row["watermark_end"],
                )
        return None

    def get_pending_full_runs(self, entity, index_uri):
        model_name = bronze_model_name(entity)
        rows = []
        for batch_id, row in self.batches.items():
            if row["entity_name"] != entity or row["extract_mode"] != "full":
                continue
            if row["status"] != "SUCCESS":
                continue
            full_cp = row["checkpoint"].get("full_ids") or {}
            uri = full_cp.get("parquet_path") or full_cp.get("index_uri")
            if uri != index_uri:
                continue
            tr = self.transforms.get((batch_id, model_name, "bronze"))
            if tr and tr["status"] == "SUCCESS":
                continue
            rows.append((full_cp.get("chunk_index", full_cp.get("offset", 0)), row["run_id"]))
        return [run_id for _, run_id in sorted(rows)]

    def get_latest_bronze_load_date(self, entity):
        model_name = bronze_model_name(entity)
        dates = []
        for batch_id, row in self.batches.items():
            if row["entity_name"] != entity:
                continue
            tr = self.transforms.get((batch_id, model_name, "bronze"))
            if not tr or tr.get("status") != "SUCCESS":
                continue
            stamp = row.get("watermark_end") or row.get("finished_at") or tr.get("source_loaded_at")
            parsed = to_utc_date(stamp)
            if parsed is not None:
                dates.append(parsed)
        return max(dates) if dates else None

    def reset_run(self, run_id, entity):
        batch_id = make_batch_id(entity, run_id)
        self.batches.pop(batch_id, None)
        self.files.pop(batch_id, None)
        for key in list(self.transforms):
            if key[0] == batch_id:
                del self.transforms[key]

    def init_file_logs(self, run_id, entity, bucket_name, files):
        batch_id = make_batch_id(entity, run_id)
        bucket = self.files.setdefault(batch_id, {})
        for file_number, object_path in files:
            bucket.setdefault(
                int(file_number),
                {
                    "file_number": int(file_number),
                    "bucket_name": bucket_name,
                    "object_path": object_path,
                    "row_count": 0,
                    "soft_deleted_count": 0,
                    "file_size_bytes": 0,
                    "schema_version": 1,
                    "status": "PENDING",
                },
            )

    def get_file_logs(self, run_id, entity, cur=None):
        return dict(self.files.get(make_batch_id(entity, run_id), {}))

    def upsert_file_log(
        self,
        run_id,
        entity,
        bucket_name,
        file_number,
        object_path,
        status,
        *,
        row_count=0,
        soft_deleted_count=0,
        file_size_bytes=0,
        schema_version=1,
        cur=None,
    ):
        batch_id = make_batch_id(entity, run_id)
        bucket = self.files.setdefault(batch_id, {})
        bucket[int(file_number)] = {
            "file_number": int(file_number),
            "bucket_name": bucket_name,
            "object_path": object_path,
            "row_count": int(row_count),
            "soft_deleted_count": int(soft_deleted_count),
            "file_size_bytes": int(file_size_bytes),
            "schema_version": int(schema_version),
            "status": status,
        }

    def mark_files_loaded(self, run_id, entity, file_sizes=None, cur=None):
        bucket = self.files.get(make_batch_id(entity, run_id), {})
        for num, entry in bucket.items():
            if file_sizes and num in file_sizes and entry["file_size_bytes"] == 0:
                entry["file_size_bytes"] = int(file_sizes[num])
            entry["status"] = "LOADED"

    def sync_batch_from_manifest(
        self,
        run_id,
        entity,
        bucket_name,
        manifest,
        *,
        parquet_path=None,
        synced_date=None,
        cur=None,
    ):
        batch_id = make_batch_id(entity, run_id)
        parts = manifest.get("parts") or []
        if batch_id not in self.batches:
            self.batches[batch_id] = {
                "batch_id": batch_id,
                "run_id": str(run_id),
                "source_name": "tmdb",
                "entity_name": str(entity),
                "source_type": "parquet_sync",
                "extract_mode": "full" if manifest.get("mode") == "full" else "incremental",
                "watermark_start": None,
                "watermark_end": to_utc_timestamptz(synced_date),
                "watermark_applied": False,
                "checkpoint": (
                    {"phase": "detail_fetch", "detail_fetch": {"status": "COMPLETED", "parquet_path": parquet_path}}
                    if parquet_path
                    else {}
                ),
                "status": "SUCCESS",
                "total_records": int(manifest.get("total_records", 0) or 0),
                "total_files": len(parts),
                "total_bytes": int(
                    manifest.get("total_bytes")
                    or sum(int(part.get("file_size_bytes", 0) or 0) for part in parts)
                ),
                "retry_count": 0,
                "started_at": datetime.now(timezone.utc),
                "finished_at": datetime.now(timezone.utc),
                "error_message": None,
            }
            self.batch_order.append(batch_id)
        bucket = self.files.setdefault(batch_id, {})
        for idx, part in enumerate(parts, start=1):
            num = int(part.get("batch_index", idx) or idx)
            bucket.setdefault(
                num,
                {
                    "file_number": num,
                    "bucket_name": bucket_name,
                    "object_path": part["object_key"],
                    "row_count": int(part.get("record_count", 0) or 0),
                    "soft_deleted_count": int(part.get("soft_deleted_count", 0) or 0),
                    "file_size_bytes": int(part.get("file_size_bytes", 0) or 0),
                    "schema_version": 1,
                    "status": "EXTRACTED",
                },
            )

    def get_successful_runs(self, entity, run_ids):
        model_name = bronze_model_name(entity)
        return {
            rid
            for rid in run_ids
            if (self.transforms.get((make_batch_id(entity, rid), model_name, "bronze")) or {}).get("status")
            == "SUCCESS"
        }

    def lock_batch_for_load(self, run_id, entity, cur):
        batch_id = make_batch_id(entity, run_id)
        key = (batch_id, bronze_model_name(entity), "bronze")
        row = self.transforms.setdefault(
            key,
            {
                "batch_id": batch_id,
                "model_name": bronze_model_name(entity),
                "source_layer": "raw",
                "target_layer": "bronze",
                "source_loaded_at": None,
                "input_records": 0,
                "output_records": 0,
                "inserted_records": 0,
                "updated_records": 0,
                "rejected_records": 0,
                "status": "PENDING",
                "error_message": None,
            },
        )
        return {"status": row["status"], "records_loaded": int(row["output_records"] or 0)}

    def upsert_bronze_transform_status(
        self,
        run_id,
        entity,
        status,
        *,
        input_records=0,
        output_records=0,
        inserted_records=0,
        updated_records=0,
        rejected_records=0,
        error_message=None,
        target_schema=None,
        target_table=None,
        cur=None,
    ):
        batch_id = make_batch_id(entity, run_id)
        key = (batch_id, bronze_model_name(entity), "bronze")
        self.transforms[key] = {
            "batch_id": batch_id,
            "model_name": bronze_model_name(entity),
            "source_layer": "raw",
            "target_layer": "bronze",
            "source_loaded_at": datetime.now(timezone.utc) if status == "SUCCESS" else None,
            "input_records": int(input_records),
            "output_records": int(output_records),
            "inserted_records": int(inserted_records),
            "updated_records": int(updated_records),
            "rejected_records": int(rejected_records),
            "status": status,
            "error_message": str(error_message)[:2000] if error_message else None,
        }

    def mark_downstream_transforms_stale(self, run_id, entity, cur):
        batch_id = make_batch_id(entity, run_id)
        for key, row in self.transforms.items():
            if key[0] == batch_id and key[2] != "bronze" and row["status"] == "SUCCESS":
                row["status"] = "STALE"

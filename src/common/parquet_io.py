from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import nullcontext
from contextvars import copy_context
from dataclasses import dataclass
from datetime import datetime, timezone
import io
import json
import logging
from time import monotonic
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from src.common.minio_client import parse_s3_uri
from src.logger import log_context, log_event


class ExtractValidationError(Exception):
    pass


class ParquetValidationError(Exception):
    pass


PARQUET_SCHEMA = pa.schema(
    [
        ("id", pa.int64()),
        ("payload", pa.string()),
        ("is_deleted", pa.bool_()),
        ("batch_id", pa.string()),
        ("extracted_at", pa.string()),
    ]
)

EXPECTED_COLUMNS = list(PARQUET_SCHEMA.names)


def get_utc_now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_record(record_id, payload_dict, batch_id, is_deleted=False, extracted_at=None):
    payload_str = (
        json.dumps(payload_dict, ensure_ascii=False)
        if payload_dict is not None
        else None
    )
    parsed_id = int(record_id) if record_id is not None and not isinstance(record_id, bool) else None
    return {
        "id": parsed_id,
        "payload": payload_str,
        "is_deleted": bool(is_deleted),
        "batch_id": str(batch_id),
        "extracted_at": extracted_at or get_utc_now_iso(),
    }


def convert_records_to_table(records):
    columns = {
        "id": [
            int(r["id"]) if r["id"] is not None and not isinstance(r["id"], bool) else None
            for r in records
        ],
        "payload": [r["payload"] for r in records],
        "is_deleted": [bool(r["is_deleted"]) for r in records],
        "batch_id": [str(r["batch_id"]) for r in records],
        "extracted_at": [str(r["extracted_at"]) for r in records],
    }
    return pa.Table.from_pydict(columns, schema=PARQUET_SCHEMA)


def convert_records_to_parquet_bytes(records, compression="snappy"):
    table = convert_records_to_table(records)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression=compression)
    return buffer.getvalue(), table.num_rows


def is_string_type(arrow_type):
    return pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type)


ARROW_TYPE_CHECKERS = {
    pa.int64(): (pa.types.is_int64, "int64"),
    pa.string(): (is_string_type, "string"),
    pa.bool_(): (pa.types.is_boolean, "bool"),
}


def validate_parquet_table(table, expected_count=None, allow_zero_records=True, label="parquet"):
    actual_columns = list(table.schema.names)
    if actual_columns != EXPECTED_COLUMNS:
        raise ParquetValidationError(
            f"Schema cột không khớp tại {label}: nhận {actual_columns}, cần {EXPECTED_COLUMNS}"
        )

    schema = table.schema
    for field in PARQUET_SCHEMA:
        checker, type_label = ARROW_TYPE_CHECKERS[field.type]
        if not checker(schema.field(field.name).type):
            raise ParquetValidationError(f"Cột '{field.name}' phải là {type_label} tại {label}")

    num_rows = table.num_rows
    if expected_count is not None and num_rows != expected_count:
        raise ParquetValidationError(
            f"Số dòng Parquet không khớp tại {label}: có {num_rows}, kỳ vọng {expected_count}"
        )
    if not allow_zero_records and num_rows == 0:
        raise ParquetValidationError(f"Dữ liệu Parquet rỗng (0 dòng) tại {label}")

    return num_rows


def load_validated_parquet_table(data, expected_count=None, allow_zero_records=True, label="parquet"):
    try:
        table = pq.read_table(pa.BufferReader(data))
    except Exception as exc:
        raise ParquetValidationError(f"Không thể đọc dữ liệu Parquet {label}: {exc}") from exc

    num_rows = validate_parquet_table(
        table,
        expected_count=expected_count,
        allow_zero_records=allow_zero_records,
        label=label,
    )
    return table, num_rows


def validate_parquet_bytes(data, expected_count=None, allow_zero_records=True, label="parquet"):
    _, num_rows = load_validated_parquet_table(
        data,
        expected_count=expected_count,
        allow_zero_records=allow_zero_records,
        label=label,
    )
    return num_rows


def validate_manifest_identity(manifest, entity, run_id):
    if not isinstance(manifest, dict) or manifest.get("entity") != entity:
        raise ParquetValidationError(f"Manifest không khớp entity {entity!r}")
    if manifest.get("run_id") != str(run_id):
        raise ParquetValidationError(f"Manifest không khớp run_id {run_id!r}")


def validate_manifest_structure(manifest, allow_zero_records=True, entity=None, run_id=None, label="_SUCCESS"):
    if not isinstance(manifest, dict) or not isinstance(manifest.get("parts"), list):
        raise ParquetValidationError(f"Manifest _SUCCESS không hợp lệ tại {label}")
    if entity is not None or run_id is not None:
        validate_manifest_identity(manifest, entity, run_id)
    if "total_records" not in manifest or isinstance(manifest["total_records"], bool):
        raise ParquetValidationError(f"Manifest _SUCCESS thiếu 'total_records' tại {label}")
    try:
        manifest_total = int(manifest["total_records"])
    except (TypeError, ValueError) as exc:
        raise ParquetValidationError(
            f"Manifest _SUCCESS có 'total_records' không hợp lệ tại {label}: {manifest['total_records']!r}"
        ) from exc
    if manifest_total < 0:
        raise ParquetValidationError(
            f"Manifest _SUCCESS có 'total_records' âm tại {label}: {manifest_total}"
        )
    if not allow_zero_records and manifest_total == 0:
        raise ParquetValidationError(f"Dataset Parquet rỗng (0 dòng) tại {label}")
    for part in manifest["parts"]:
        if not isinstance(part, dict) or not part.get("object_key"):
            raise ParquetValidationError(f"Thông tin part không hợp lệ trong {label}: {part!r}")
    return manifest


def load_validated_manifest(storage, run_uri, allow_zero_records=True, entity=None, run_id=None):
    if storage is None:
        raise ParquetValidationError("Thiếu MinioStorage để đọc manifest từ MinIO")
    bucket, prefix = parse_s3_uri(run_uri)
    if bucket != storage.bucket:
        raise ParquetValidationError(
            f"Bucket không khớp tại {run_uri}: nhận {bucket}, kỳ vọng {storage.bucket}"
        )
    normalized_prefix = prefix if not prefix or prefix.endswith("/") else f"{prefix}/"
    success_key = f"{normalized_prefix}_SUCCESS"

    if not storage.exists(success_key):
        raise ParquetValidationError(f"Thiếu marker _SUCCESS tại {storage.build_uri(success_key)}")

    try:
        manifest = storage.get_json(success_key)
    except Exception as exc:
        raise ParquetValidationError(f"Không thể đọc manifest _SUCCESS tại {success_key}: {exc}") from exc

    return validate_manifest_structure(
        manifest,
        allow_zero_records=allow_zero_records,
        entity=entity,
        run_id=run_id,
        label=success_key,
    )


def validate_run_parquet_dataset(storage, run_uri, expected_count=None, allow_zero_records=True, entity=None, run_id=None):
    manifest = load_validated_manifest(
        storage,
        run_uri,
        allow_zero_records=allow_zero_records,
        entity=entity,
        run_id=run_id,
    )

    total_rows = 0
    total_soft_deleted = 0
    for part in manifest["parts"]:
        object_key = part["object_key"]
        if not storage.exists(object_key):
            raise ParquetValidationError(f"Thiếu file part trên MinIO: {object_key}")
        data = storage.get_bytes(object_key)
        part_rows = validate_parquet_bytes(
            data,
            expected_count=part.get("record_count"),
            allow_zero_records=True,
            label=object_key,
        )
        total_rows += part_rows
        total_soft_deleted += int(part.get("soft_deleted_count", 0))

    manifest_total = int(manifest["total_records"])
    if total_rows != manifest_total:
        raise ParquetValidationError(
            f"Tổng số dòng trong các part ({total_rows}) không khớp manifest ({manifest_total}) tại {run_uri}"
        )
    if expected_count is not None and total_rows != int(expected_count):
        raise ParquetValidationError(
            f"Tổng số dòng dataset không khớp tại {run_uri}: có {total_rows}, kỳ vọng {expected_count}"
        )
    if not allow_zero_records and total_rows == 0:
        raise ParquetValidationError(f"Dataset Parquet rỗng (0 dòng) tại {run_uri}")

    return {
        "manifest": manifest,
        "record_count": total_rows,
        "soft_deleted_count": total_soft_deleted,
    }


def save_changed_ids_object(storage, object_key, ids_iterable, batch_size):
    payload = {
        "batch_size": int(batch_size),
        "ids": sorted({int(x) for x in ids_iterable}),
    }
    storage.put_json(object_key, payload)


def load_changed_ids_object(storage, object_key, default_batch_size):
    if not storage.exists(object_key):
        raise ExtractValidationError(f"Thiếu {object_key}. Khôi phục file hoặc chạy lại với run_id mới.")
    data = storage.get_json(object_key)
    if isinstance(data, dict):
        if not isinstance(data.get("ids"), list):
            raise ExtractValidationError(f"Danh sách ID không hợp lệ tại {object_key}")
        ids = {int(x) for x in data["ids"]}
        batch_size = int(data.get("batch_size") or default_batch_size)
        return ids, batch_size
    return {int(x) for x in data}, int(default_batch_size)


def upload_verified_part(storage, object_key, records, compression):
    parquet_bytes, row_count = convert_records_to_parquet_bytes(records, compression=compression)
    storage.put_bytes(object_key, parquet_bytes, content_type="application/octet-stream")
    uploaded_bytes = storage.get_bytes(object_key)
    validate_parquet_bytes(
        uploaded_bytes,
        expected_count=row_count,
        allow_zero_records=True,
        label=object_key,
    )
    return row_count, len(parquet_bytes)


def write_success_manifest(storage, run_prefix, run_id, entity, manifest_parts, *, full=False):
    total_records = sum(int(part["record_count"]) for part in manifest_parts)
    soft_deleted_count = sum(int(part["soft_deleted_count"]) for part in manifest_parts)
    total_bytes = sum(int(part.get("file_size_bytes", 0) or 0) for part in manifest_parts)
    manifest = {
        "run_id": str(run_id),
        "entity": str(entity),
        "parts": manifest_parts,
        "total_records": total_records,
        "soft_deleted_count": soft_deleted_count,
        "total_bytes": total_bytes,
    }
    if full:
        manifest["mode"] = "full"
    storage.put_json(f"{run_prefix}_SUCCESS", manifest)
    return total_records, soft_deleted_count


def mark_file_log_failed(state_store, run_id, entity, bucket_name, file_number, object_path):
    if state_store is None:
        return
    try:
        state_store.upsert_file_log(
            run_id=run_id,
            entity=entity,
            bucket_name=bucket_name,
            file_number=file_number,
            object_path=object_path,
            status="FAILED",
            row_count=0,
            soft_deleted_count=0,
            file_size_bytes=0,
        )
    except Exception:
        pass


def fetch_batch_records(
    batch,
    fetch_fn,
    max_concurrency,
    entity,
    run_id,
    soft_delete_on_404,
    logger,
    pool=None,
):
    batch_records = []
    soft_deleted_in_batch = 0

    with (nullcontext(pool) if pool is not None else ThreadPoolExecutor(max_workers=max_concurrency)) as executor:
        futures = {executor.submit(copy_context().run, fetch_fn, item): item for item in batch}
        for future in as_completed(futures):
            rec_id, data, is_deleted = future.result()
            if rec_id is None and data is None:
                continue
            if is_deleted and not soft_delete_on_404:
                log_event(logger, "SKIPPED", entity=entity, run_id=run_id,
                          level=logging.WARNING, reason="http_404", id=rec_id)
                continue
            if is_deleted:
                soft_deleted_in_batch += 1
            batch_records.append(make_record(rec_id, data, run_id, is_deleted=is_deleted))

    return batch_records, soft_deleted_in_batch


@dataclass(frozen=True)
class PartWriteSpec:
    fetch_fn: Any
    max_concurrency: int
    storage: Any
    run_prefix: str
    compression: str
    state_store: Any
    run_id: str
    entity: str
    soft_delete_on_404: bool
    logger: Any
    pool: Any = None


def reuse_completed_part(prior, batch_index, object_key, *, storage=None, strict_key=False):
    if prior is None or prior.get("status") not in {"EXTRACTED", "LOADED", "SUCCESS"}:
        return None
    prior_key = prior.get("object_path") or prior.get("object_key")
    if strict_key:
        if prior_key != object_key:
            raise ExtractValidationError(f"Part mismatch: {object_key}")
    elif storage is not None and not storage.exists(object_key):
        return None
    row_count = prior.get("row_count")
    if row_count is None:
        row_count = prior.get("record_count", 0)
    return {
        "batch_index": int(batch_index),
        "object_key": object_key,
        "record_count": int(row_count or 0),
        "soft_deleted_count": int(prior.get("soft_deleted_count", 0) or 0),
        "file_size_bytes": int(prior.get("file_size_bytes", 0) or 0),
    }


def write_detail_part(spec, batch, batch_index, object_key):
    stage = "API"
    try:
        with log_context(entity=spec.entity, batch=batch_index, batch_id=spec.run_id):
            batch_records, soft_deleted_in_batch = fetch_batch_records(
                batch=batch,
                fetch_fn=spec.fetch_fn,
                max_concurrency=spec.max_concurrency,
                entity=spec.entity,
                run_id=spec.run_id,
                soft_delete_on_404=spec.soft_delete_on_404,
                logger=spec.logger,
                pool=spec.pool,
            )
        stage = "STORAGE"
        with log_context(entity=spec.entity, batch=batch_index, batch_id=spec.run_id):
            row_count, file_size_bytes = upload_verified_part(
                spec.storage, object_key, batch_records, spec.compression
            )

        stage = "DATABASE"
        if spec.state_store is not None:
            spec.state_store.upsert_file_log(
                run_id=spec.run_id,
                entity=spec.entity,
                bucket_name=spec.storage.bucket,
                file_number=batch_index,
                object_path=object_key,
                status="EXTRACTED",
                row_count=row_count,
                soft_deleted_count=soft_deleted_in_batch,
                file_size_bytes=file_size_bytes,
            )
            spec.state_store.save_checkpoint(
                run_id=spec.run_id,
                entity=spec.entity,
                phase="detail_fetch",
                status="IN_PROGRESS",
                last_processed_id=batch[-1],
                parquet_path=spec.storage.build_uri(spec.run_prefix),
            )

        return {
            "batch_index": batch_index,
            "object_key": object_key,
            "record_count": row_count,
            "soft_deleted_count": soft_deleted_in_batch,
            "file_size_bytes": file_size_bytes,
        }
    except Exception:
        log_event(spec.logger, "FAILED", entity=spec.entity, run_id=spec.run_id, stage=stage,
                  batch=batch_index, object=object_key, level=logging.ERROR, exc_info=True)
        mark_file_log_failed(
            spec.state_store,
            spec.run_id,
            spec.entity,
            spec.storage.bucket,
            batch_index,
            object_key,
        )
        raise


def run_batched_fetch_minio(
    items,
    fetch_fn,
    batch_size,
    max_concurrency,
    storage,
    run_prefix,
    compression,
    state_store,
    run_id,
    entity,
    soft_delete_on_404,
    logger,
):
    if not items:
        return []

    spec = PartWriteSpec(
        fetch_fn=fetch_fn,
        max_concurrency=max_concurrency,
        storage=storage,
        run_prefix=run_prefix,
        compression=compression,
        state_store=state_store,
        run_id=run_id,
        entity=entity,
        soft_delete_on_404=soft_delete_on_404,
        logger=logger,
    )
    batches = [
        (batch_index, f"{run_prefix}part-{batch_index:05d}.parquet", items[offset : offset + batch_size])
        for batch_index, offset in enumerate(range(0, len(items), batch_size), start=1)
    ]

    existing = {}
    if state_store is not None:
        state_store.init_file_logs(
            run_id,
            entity,
            storage.bucket,
            [(batch_idx, obj_key) for batch_idx, obj_key, _ in batches],
        )
        existing = state_store.get_file_logs(run_id, entity)

    manifest_parts = []
    started = monotonic()
    processed = 0
    for batch_index, object_key, batch in batches:
        reused = reuse_completed_part(
            existing.get(batch_index), batch_index, object_key, storage=storage
        )
        if reused is not None:
            log_event(logger, "REUSED", entity=entity, run_id=run_id, mode="incremental",
                      batch=batch_index, object=object_key)
            manifest_parts.append(reused)
            continue

        manifest_parts.append(write_detail_part(spec, batch, batch_index, object_key))

        elapsed = monotonic() - started
        processed += len(batch)
        done = min(batch_index * batch_size, len(items))
        log_event(logger, "RUNNING", event="batch_processed", entity=entity, run_id=run_id, mode="incremental",
                  batch=batch_index, batch_size=len(batch), processed_in_run=processed, processed=done,
                  total=len(items), remaining=len(items) - done, percent=round(100 * done / len(items), 2),
                  elapsed_s=round(elapsed, 3), rate_ids_per_s=round(processed / elapsed, 2) if elapsed else 0,
                  first_batch=processed == len(batch), last_batch=done == len(items))
    return manifest_parts

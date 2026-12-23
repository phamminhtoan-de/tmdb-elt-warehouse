from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import nullcontext
from contextvars import copy_context
import logging
from time import monotonic
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

from src.logger import log_context, log_event
from src.common.parquet import make_record, convert_records_to_parquet_bytes
from src.common.validators import ExtractValidationError, validate_parquet_bytes


def build_run_prefix(entity, run_id):
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("Thiếu run_id")
    return f"{entity}/run_id={quote(run_id, safe='')}/"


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
    return row_count


def write_success_manifest(storage, run_prefix, run_id, entity, manifest_parts, *, full=False):
    total_records = sum(int(part["record_count"]) for part in manifest_parts)
    soft_deleted_count = sum(int(part["soft_deleted_count"]) for part in manifest_parts)
    manifest = {
        "run_id": str(run_id),
        "entity": str(entity),
        "parts": manifest_parts,
        "total_records": total_records,
        "soft_deleted_count": soft_deleted_count,
    }
    if full:
        manifest["mode"] = "full"
    storage.put_json(f"{run_prefix}_SUCCESS", manifest)
    return total_records, soft_deleted_count


def mark_extract_batch_failed(state_store, run_id, entity, batch_index, object_key):
    if state_store is None:
        return
    try:
        state_store.upsert_extract_batch_status(
            run_id=run_id,
            entity=entity,
            batch_index=batch_index,
            object_key=object_key,
            status="FAILED",
            record_count=0,
            soft_deleted_count=0,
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
    if prior is None or prior.get("status") != "SUCCESS":
        return None
    if strict_key:
        if prior["object_key"] != object_key:
            raise ExtractValidationError(f"Part mismatch: {object_key}")
    elif storage is not None and not storage.exists(object_key):
        return None
    return {
        "batch_index": int(batch_index),
        "object_key": object_key,
        "record_count": int(prior["record_count"]),
        "soft_deleted_count": int(prior["soft_deleted_count"]),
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
            row_count = upload_verified_part(spec.storage, object_key, batch_records, spec.compression)

        stage = "DATABASE"
        if spec.state_store is not None:
            spec.state_store.upsert_extract_batch_status(
                run_id=spec.run_id,
                entity=spec.entity,
                batch_index=batch_index,
                object_key=object_key,
                status="SUCCESS",
                record_count=row_count,
                soft_deleted_count=soft_deleted_in_batch,
            )
            spec.state_store.save_checkpoint(
                run_id=spec.run_id,
                entity=spec.entity,
                phase="detail_fetch",
                status="IN_PROGRESS",
                last_processed_id=max(batch),
                parquet_path=spec.storage.build_uri(spec.run_prefix),
            )

        return {
            "batch_index": batch_index,
            "object_key": object_key,
            "record_count": row_count,
            "soft_deleted_count": soft_deleted_in_batch,
        }
    except Exception:
        log_event(spec.logger, "FAILED", entity=spec.entity, run_id=spec.run_id, stage=stage,
                  batch=batch_index, object=object_key, level=logging.ERROR, exc_info=True)
        mark_extract_batch_failed(spec.state_store, spec.run_id, spec.entity, batch_index, object_key)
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
        state_store.init_extract_batches(
            run_id,
            entity,
            [(batch_idx, obj_key) for batch_idx, obj_key, _ in batches],
        )
        existing = state_store.get_extract_batches(run_id, entity)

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

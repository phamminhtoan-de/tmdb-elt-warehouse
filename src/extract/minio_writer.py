from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import quote

from src.common.parquet import make_record, records_to_parquet_bytes
from src.common.validators import ExtractValidationError, validate_parquet_bytes


def run_prefix(entity, run_id):
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("Thiếu run_id")
    return f"{entity}/run_id={quote(run_id, safe='')}/"


def save_changed_ids_object(storage, object_key, ids_iterable, batch_size, remaining_count=0):
    payload = {
        "batch_size": int(batch_size),
        "ids": sorted({int(x) for x in ids_iterable}),
    }
    if remaining_count:
        payload["remaining_count"] = remaining_count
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
        return ids, batch_size, data.get("remaining_count")
    return {int(x) for x in data}, int(default_batch_size), None


def save_remaining_ids_object(
    storage,
    object_key,
    ids_iterable,
    batch_size,
    window_start_date,
    window_end_date,
    source_run_id,
):
    payload = {
        "batch_size": int(batch_size),
        "window_start_date": window_start_date.isoformat() if window_start_date is not None else None,
        "window_end_date": window_end_date.isoformat() if window_end_date is not None else None,
        "source_run_id": str(source_run_id),
        "ids": sorted({int(x) for x in ids_iterable}),
    }
    storage.put_json(object_key, payload)


def load_remaining_ids_object(storage, object_key, default_batch_size):
    if not storage.exists(object_key):
        return [], int(default_batch_size), None, None, None
    data = storage.get_json(object_key)
    if isinstance(data, dict):
        ids = sorted({int(x) for x in (data.get("ids") or [])})
        batch_size = int(data.get("batch_size") or default_batch_size)
        return (
            ids,
            batch_size,
            data.get("window_start_date"),
            data.get("window_end_date"),
            data.get("source_run_id"),
        )
    return sorted({int(x) for x in data}), int(default_batch_size), None, None, None


def upload_verified_part(storage, object_key, records, compression):
    parquet_bytes, row_count = records_to_parquet_bytes(records, compression=compression)
    storage.put_bytes(object_key, parquet_bytes, content_type="application/octet-stream")
    uploaded_bytes = storage.get_bytes(object_key)
    validate_parquet_bytes(
        uploaded_bytes,
        expected_count=row_count,
        allow_zero_records=True,
        label=object_key,
    )
    return row_count


def write_success_manifest(storage, run_prefix, run_id, entity, manifest_parts):
    total_records = sum(int(part["record_count"]) for part in manifest_parts)
    soft_deleted_count = sum(int(part["soft_deleted_count"]) for part in manifest_parts)
    manifest = {
        "run_id": str(run_id),
        "entity": str(entity),
        "parts": manifest_parts,
        "total_records": total_records,
        "soft_deleted_count": soft_deleted_count,
    }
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
):
    batch_records = []
    soft_deleted_in_batch = 0

    with ThreadPoolExecutor(max_workers=max_concurrency) as executor:
        futures = {executor.submit(fetch_fn, item): item for item in batch}
        for future in as_completed(futures):
            rec_id, data, is_deleted = future.result()
            if rec_id is None and data is None:
                continue
            if is_deleted and not soft_delete_on_404:
                logger.warning(
                    "Bỏ qua HTTP 404 cho %s id=%s (soft_delete_on_404=false)",
                    entity,
                    rec_id,
                )
                continue
            if is_deleted:
                soft_deleted_in_batch += 1
            batch_records.append(make_record(rec_id, data, run_id, is_deleted=is_deleted))

    return batch_records, soft_deleted_in_batch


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
    for batch_index, object_key, batch in batches:
        batch_state = existing.get(batch_index)
        if (
            batch_state is not None
            and batch_state["status"] == "SUCCESS"
            and storage.exists(object_key)
        ):
            logger.info(
                "Bỏ qua batch %d (%s) đã SUCCESS trên DB & MinIO",
                batch_index,
                object_key,
            )
            manifest_parts.append(
                {
                    "batch_index": batch_index,
                    "object_key": object_key,
                    "record_count": int(batch_state["record_count"]),
                    "soft_deleted_count": int(batch_state["soft_deleted_count"]),
                }
            )
            continue

        try:
            batch_records, soft_deleted_in_batch = fetch_batch_records(
                batch=batch,
                fetch_fn=fetch_fn,
                max_concurrency=max_concurrency,
                entity=entity,
                run_id=run_id,
                soft_delete_on_404=soft_delete_on_404,
                logger=logger,
            )
            row_count = upload_verified_part(storage, object_key, batch_records, compression)

            if state_store is not None:
                state_store.upsert_extract_batch_status(
                    run_id=run_id,
                    entity=entity,
                    batch_index=batch_index,
                    object_key=object_key,
                    status="SUCCESS",
                    record_count=row_count,
                    soft_deleted_count=soft_deleted_in_batch,
                )
                state_store.save_checkpoint(
                    run_id=run_id,
                    entity=entity,
                    phase="detail_fetch",
                    status="IN_PROGRESS",
                    last_processed_id=max(batch),
                    parquet_path=storage.build_uri(run_prefix),
                )

            manifest_parts.append(
                {
                    "batch_index": batch_index,
                    "object_key": object_key,
                    "record_count": row_count,
                    "soft_deleted_count": soft_deleted_in_batch,
                }
            )
        except Exception:
            mark_extract_batch_failed(state_store, run_id, entity, batch_index, object_key)
            raise

    return manifest_parts

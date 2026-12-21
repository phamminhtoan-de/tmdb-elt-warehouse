from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
import re

from src.logger import get_ingestion_logger
from src.common.parquet import make_record, records_to_parquet_bytes
from src.common.minio_client import is_s3_uri, parse_s3_uri
from src.common.validators import (
    validate_changes_page,
    validate_detail_record,
    validate_genres_response,
    validate_parquet_bytes,
)

TMDB_MAX_CHANGES_WINDOW_DAYS = 14


def utc_today():
    return datetime.now(timezone.utc).date()


def parse_utc_date(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc).date()
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        return datetime.strptime(text, "%Y-%m-%d").date()
    raise ValueError(f"Ngày UTC không hợp lệ: {value!r}")


def compute_date_window(
    mode,
    last_synced_date,
    incremental_cfg,
    start_date_override=None,
    end_date_override=None,
    today_utc=None,
):
    end_date = parse_utc_date(end_date_override) or parse_utc_date(today_utc) or utc_today()
    explicit_start = parse_utc_date(start_date_override)

    if explicit_start is not None:
        if explicit_start > end_date:
            raise ValueError(
                f"start_date ({explicit_start}) không được lớn hơn end_date ({end_date})"
            )
        return explicit_start, end_date

    if mode == "full" or last_synced_date is None:
        backfill_days = int(incremental_cfg.get("initial_backfill_days", 1))
        start_date = end_date - timedelta(days=backfill_days - 1)
    else:
        lookback_days = int(incremental_cfg.get("lookback_days", 1))
        synced = parse_utc_date(last_synced_date)
        start_date = synced - timedelta(days=lookback_days)
        if start_date > end_date:
            start_date = end_date

    return start_date, end_date


def split_date_chunks(start_date, end_date, max_chunk_days=TMDB_MAX_CHANGES_WINDOW_DAYS):
    start = parse_utc_date(start_date)
    end = parse_utc_date(end_date)
    if start is None or end is None or start > end:
        raise ValueError(f"Khoảng ngày không hợp lệ: {start}..{end}")
    if (
        isinstance(max_chunk_days, bool)
        or not isinstance(max_chunk_days, int)
        or max_chunk_days < 1
        or max_chunk_days > 14
    ):
        raise ValueError(f"max_chunk_days phải trong khoảng 1..14, nhận {max_chunk_days!r}")

    chunks = []
    cur = start
    while cur <= end:
        chunk_end = min(end, cur + timedelta(days=max_chunk_days - 1))
        chunks.append((cur, chunk_end))
        cur = chunk_end + timedelta(days=1)
    return chunks


def _safe_dir_name(run_id):
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", str(run_id)).strip("_") or "run"


def _run_prefix(entity, run_id):
    return f"{entity}/run_id={_safe_dir_name(run_id)}/"


def _save_changed_ids_object(storage, object_key, ids_iterable, batch_size):
    payload = {
        "batch_size": int(batch_size),
        "ids": sorted({int(x) for x in ids_iterable}),
    }
    storage.put_json(object_key, payload)


def _load_changed_ids_object(storage, object_key, default_batch_size):
    if not storage.exists(object_key):
        return set(), int(default_batch_size)
    data = storage.get_json(object_key)
    if isinstance(data, dict):
        ids = {int(x) for x in (data.get("ids") or [])}
        batch_size = int(data.get("batch_size") or default_batch_size)
        return ids, batch_size
    return {int(x) for x in data}, int(default_batch_size)


def _save_remaining_ids_object(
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


def _load_remaining_ids_object(storage, object_key, default_batch_size):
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


def fetch_changed_ids(
    api_client,
    entity,
    changes_endpoint,
    date_chunks,
    incremental_cfg,
    checkpoint_cfg,
    state_store,
    run_id,
    storage,
    run_prefix,
    resume_cp=None,
    logger=None,
    window_start_date=None,
    window_end_date=None,
):
    log = logger or get_ingestion_logger("extract")
    changed_ids_key = f"{run_prefix}changed_ids.json"
    remaining_ids_key = f"{run_prefix}remaining_ids.json"
    default_batch_size = int(checkpoint_cfg.get("detail_batch_size", 100))

    if (
        resume_cp is not None
        and resume_cp.get("status") == "COMPLETED"
        and storage.exists(changed_ids_key)
    ):
        cached_ids, locked_batch_size = _load_changed_ids_object(
            storage, changed_ids_key, default_batch_size
        )
        cached = sorted(cached_ids)
        remaining_ids, _, _, _, _ = _load_remaining_ids_object(
            storage, remaining_ids_key, locked_batch_size
        )
        log.info(
            "Resume change_list đã hoàn tất cho %s: đọc lại %d IDs từ %s (batch_size=%d, remaining=%d)",
            entity,
            len(cached),
            storage.build_uri(changed_ids_key),
            locked_batch_size,
            len(remaining_ids),
        )
        return cached, remaining_ids, locked_batch_size

    if resume_cp is not None and storage.exists(changed_ids_key):
        seen_ids, locked_batch_size = _load_changed_ids_object(
            storage, changed_ids_key, default_batch_size
        )
    else:
        seen_ids, locked_batch_size = set(), default_batch_size

    start_chunk = int(resume_cp.get("chunk_index", 0)) if resume_cp is not None else 0
    resume_page = int(resume_cp.get("last_successful_page", 0)) + 1 if resume_cp is not None else 1

    include_adult = bool(incremental_cfg.get("include_adult", False))
    max_pages = incremental_cfg.get("max_pages")
    max_ids_per_run = incremental_cfg.get("max_ids_per_run")
    flush_interval = int(checkpoint_cfg.get("page_flush_interval", 5))

    for chunk_idx in range(start_chunk, len(date_chunks)):
        chunk_start, chunk_end = date_chunks[chunk_idx]
        page = resume_page if chunk_idx == start_chunk else 1

        while True:
            if max_pages is not None and page > max_pages:
                break

            params = {
                "start_date": chunk_start.strftime("%Y-%m-%d"),
                "end_date": chunk_end.strftime("%Y-%m-%d"),
                "page": page,
            }
            resp = api_client.get_json(changes_endpoint, params=params, allow_404_soft_delete=False)
            data = validate_changes_page(resp["data"], changes_endpoint)

            for item in data.get("results") or []:
                if not isinstance(item, dict):
                    continue
                if not include_adult and item.get("adult") is True:
                    continue
                item_id = item.get("id")
                if isinstance(item_id, bool) or not isinstance(item_id, int):
                    continue
                seen_ids.add(item_id)

            total_pages = int(data.get("total_pages") or 1)
            reached_end = page >= total_pages or (max_pages is not None and page >= max_pages)

            if page % flush_interval == 0 or reached_end:
                _save_changed_ids_object(storage, changed_ids_key, seen_ids, locked_batch_size)
                if state_store is not None:
                    next_chunk = chunk_idx + 1 if reached_end else chunk_idx
                    saved_page = 0 if reached_end else page
                    state_store.save_checkpoint(
                        run_id=run_id,
                        entity=entity,
                        phase="change_list",
                        status="IN_PROGRESS",
                        chunk_index=next_chunk,
                        last_successful_page=saved_page,
                        parquet_path=storage.build_uri(changed_ids_key),
                        start_date=window_start_date,
                        end_date=window_end_date,
                    )

            if reached_end:
                break
            page += 1

    sorted_ids = sorted(seen_ids)
    remaining_ids = []
    if max_ids_per_run is not None:
        limit = int(max_ids_per_run)
        if len(sorted_ids) > limit:
            remaining_ids = sorted_ids[limit:]
            sorted_ids = sorted_ids[:limit]

    _save_changed_ids_object(storage, changed_ids_key, sorted_ids, locked_batch_size)
    if state_store is not None:
        state_store.save_checkpoint(
            run_id=run_id,
            entity=entity,
            phase="change_list",
            status="COMPLETED",
            chunk_index=len(date_chunks),
            last_successful_page=0,
            parquet_path=storage.build_uri(changed_ids_key),
            start_date=window_start_date,
            end_date=window_end_date,
        )

    log.info(
        "Hoàn tất change_list cho %s | chunks=%d | unique_ids=%d | remaining_ids=%d | batch_size=%d",
        entity,
        len(date_chunks),
        len(sorted_ids),
        len(remaining_ids),
        locked_batch_size,
    )
    return sorted_ids, remaining_ids, locked_batch_size


def _fetch_one_detail(
    api_client,
    entity,
    detail_endpoint,
    item_id,
    append_to_response,
):
    endpoint = detail_endpoint.format(id=item_id)
    params = {"append_to_response": append_to_response} if append_to_response else None
    resp = api_client.get_json(endpoint, params=params, allow_404_soft_delete=True)
    if resp["not_found"]:
        return item_id, None, True
    data = validate_detail_record(
        resp["data"],
        entity=entity,
        endpoint=endpoint,
    )
    return item_id, data, False


def _upload_verified_part(storage, object_key, records, compression):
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


def _write_success_manifest(storage, run_prefix, run_id, entity, manifest_parts):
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


def _run_batched_fetch_minio(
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

    batches = []
    for batch_index, offset in enumerate(range(0, len(items), batch_size), start=1):
        object_key = f"{run_prefix}part-{batch_index:05d}.parquet"
        batches.append((batch_index, object_key, items[offset : offset + batch_size]))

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

            row_count = _upload_verified_part(storage, object_key, batch_records, compression)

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
            if state_store is not None:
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
            raise

    return manifest_parts


def _extract_full_refresh(
    entity,
    entity_cfg,
    run_id,
    storage,
    run_prefix,
    compression,
    api_client,
    state_store,
    window_end_date,
    logger,
):
    endpoint = entity_cfg["endpoint"]
    response_key = entity_cfg.get("response_key", "genres")
    resp = api_client.get_json(endpoint, allow_404_soft_delete=False)
    items = validate_genres_response(resp["data"], response_key, endpoint)
    records = [make_record(item.get("id"), item, run_id, is_deleted=False) for item in items]

    object_key = f"{run_prefix}part-00001.parquet"
    if state_store is not None:
        state_store.init_extract_batches(run_id, entity, [(1, object_key)])

    try:
        count = _upload_verified_part(storage, object_key, records, compression)
        manifest_parts = [
            {
                "batch_index": 1,
                "object_key": object_key,
                "record_count": count,
                "soft_deleted_count": 0,
            }
        ]
        _write_success_manifest(storage, run_prefix, run_id, entity, manifest_parts)

        run_uri = storage.build_uri(run_prefix)
        if state_store is not None:
            state_store.upsert_extract_batch_status(
                run_id=run_id,
                entity=entity,
                batch_index=1,
                object_key=object_key,
                status="SUCCESS",
                record_count=count,
                soft_deleted_count=0,
            )
            state_store.save_checkpoint(
                run_id=run_id,
                entity=entity,
                phase="detail_fetch",
                status="COMPLETED",
                parquet_path=run_uri,
                start_date=window_end_date,
                end_date=window_end_date,
            )
    except Exception:
        if state_store is not None:
            try:
                state_store.upsert_extract_batch_status(
                    run_id=run_id,
                    entity=entity,
                    batch_index=1,
                    object_key=object_key,
                    status="FAILED",
                    record_count=0,
                    soft_deleted_count=0,
                )
            except Exception:
                pass
        raise

    logger.info("Hoàn tất full_refresh %s | rows=%d | uri=%s", entity, count, run_uri)
    return {
        "parquet_path": run_uri,
        "record_count": count,
        "soft_deleted_count": 0,
        "window_start_date": window_end_date,
        "window_end_date": window_end_date,
        "remaining_ids_count": 0,
        "has_remaining_ids": False,
    }


def _extract_incremental_changes(
    entity,
    entity_cfg,
    extract_cfg,
    soft_delete_on_404,
    run_id,
    run_date_utc,
    storage,
    run_prefix,
    compression,
    api_client,
    state_store,
    watermark_date,
    mode,
    start_date_override,
    end_date_override,
    resume_cps,
    logger,
):
    incremental_cfg = extract_cfg.get("incremental") or {}
    checkpoint_cfg = extract_cfg.get("checkpoint") or {}
    api_cfg = extract_cfg.get("api") or {}

    change_list_cp = (resume_cps or {}).get("change_list")
    default_batch_size = int(checkpoint_cfg.get("detail_batch_size", 100))
    max_ids_per_run = incremental_cfg.get("max_ids_per_run")

    previous_remaining_cp = None
    changed_ids = None
    remaining_ids = []
    locked_batch_size = default_batch_size

    is_new_run_change_list = change_list_cp is None or change_list_cp.get("status") != "COMPLETED"
    if (
        is_new_run_change_list
        and mode != "full"
        and start_date_override is None
        and end_date_override is None
        and state_store is not None
        and hasattr(state_store, "get_pending_remaining_ids_checkpoint")
    ):
        pending_cp = state_store.get_pending_remaining_ids_checkpoint(entity)
        if (
            pending_cp is not None
            and pending_cp.get("run_id") != run_id
            and is_s3_uri(pending_cp.get("parquet_path"))
        ):
            pending_bucket, pending_key = parse_s3_uri(pending_cp["parquet_path"])
            if pending_bucket == storage.bucket and storage.exists(pending_key):
                pending_ids, locked_batch_size, orig_start, orig_end, _ = _load_remaining_ids_object(
                    storage, pending_key, default_batch_size
                )
                start_date = (
                    parse_utc_date(pending_cp.get("start_date"))
                    or parse_utc_date(orig_start)
                    or parse_utc_date(run_date_utc)
                    or utc_today()
                )
                end_date = (
                    parse_utc_date(pending_cp.get("end_date"))
                    or parse_utc_date(orig_end)
                    or start_date
                )
                if max_ids_per_run is not None:
                    limit = int(max_ids_per_run)
                    if len(pending_ids) > limit:
                        changed_ids = pending_ids[:limit]
                        remaining_ids = pending_ids[limit:]
                    else:
                        changed_ids = pending_ids
                else:
                    changed_ids = pending_ids

                changed_ids_key = f"{run_prefix}changed_ids.json"
                _save_changed_ids_object(storage, changed_ids_key, changed_ids, locked_batch_size)
                state_store.save_checkpoint(
                    run_id=run_id,
                    entity=entity,
                    phase="change_list",
                    status="COMPLETED",
                    chunk_index=0,
                    last_successful_page=0,
                    parquet_path=storage.build_uri(changed_ids_key),
                    start_date=start_date,
                    end_date=end_date,
                )
                previous_remaining_cp = pending_cp
                logger.info(
                    "Extract %s | drain remaining_ids từ run_id=%s | window=%s..%s | selected=%d | remaining=%d",
                    entity,
                    pending_cp.get("run_id"),
                    start_date,
                    end_date,
                    len(changed_ids),
                    len(remaining_ids),
                )

    if changed_ids is None:
        if (
            change_list_cp is not None
            and change_list_cp.get("start_date") is not None
            and change_list_cp.get("end_date") is not None
            and start_date_override is None
            and end_date_override is None
        ):
            start_date = parse_utc_date(change_list_cp.get("start_date"))
            end_date = parse_utc_date(change_list_cp.get("end_date"))
        else:
            start_date, end_date = compute_date_window(
                mode=mode,
                last_synced_date=watermark_date,
                incremental_cfg=incremental_cfg,
                start_date_override=start_date_override,
                end_date_override=end_date_override,
                today_utc=run_date_utc,
            )

        date_chunks = split_date_chunks(
            start_date,
            end_date,
            max_chunk_days=TMDB_MAX_CHANGES_WINDOW_DAYS,
        )

        logger.info(
            "Extract %s | mode=%s | window=%s..%s | chunks=%d",
            entity,
            mode,
            start_date,
            end_date,
            len(date_chunks),
        )

        changed_ids, remaining_ids, locked_batch_size = fetch_changed_ids(
            api_client=api_client,
            entity=entity,
            changes_endpoint=entity_cfg["changes_endpoint"],
            date_chunks=date_chunks,
            incremental_cfg=incremental_cfg,
            checkpoint_cfg=checkpoint_cfg,
            state_store=state_store,
            run_id=run_id,
            storage=storage,
            run_prefix=run_prefix,
            resume_cp=change_list_cp,
            logger=logger,
            window_start_date=start_date,
            window_end_date=end_date,
        )

    remaining_ids_key = f"{run_prefix}remaining_ids.json"
    if remaining_ids:
        _save_remaining_ids_object(
            storage=storage,
            object_key=remaining_ids_key,
            ids_iterable=remaining_ids,
            batch_size=locked_batch_size,
            window_start_date=start_date,
            window_end_date=end_date,
            source_run_id=run_id,
        )

    detail_endpoint = entity_cfg["detail_endpoint"]
    append_to_response = entity_cfg.get("append_to_response")

    manifest_parts = _run_batched_fetch_minio(
        items=changed_ids,
        fetch_fn=lambda item_id: _fetch_one_detail(
            api_client,
            entity,
            detail_endpoint,
            item_id,
            append_to_response,
        ),
        batch_size=locked_batch_size,
        max_concurrency=int(api_cfg.get("max_concurrency", 5)),
        storage=storage,
        run_prefix=run_prefix,
        compression=compression,
        state_store=state_store,
        run_id=run_id,
        entity=entity,
        soft_delete_on_404=soft_delete_on_404,
        logger=logger,
    )

    total_count, soft_deleted_count = _write_success_manifest(
        storage, run_prefix, run_id, entity, manifest_parts
    )
    run_uri = storage.build_uri(run_prefix)

    if state_store is not None:
        if previous_remaining_cp is not None:
            state_store.save_checkpoint(
                run_id=previous_remaining_cp["run_id"],
                entity=entity,
                phase="remaining_ids",
                status="COMPLETED",
                parquet_path=previous_remaining_cp.get("parquet_path"),
                start_date=start_date,
                end_date=end_date,
            )

        if remaining_ids:
            state_store.save_checkpoint(
                run_id=run_id,
                entity=entity,
                phase="remaining_ids",
                status="IN_PROGRESS",
                parquet_path=storage.build_uri(remaining_ids_key),
                start_date=start_date,
                end_date=end_date,
            )
        elif (resume_cps or {}).get("remaining_ids", {}).get("status") == "IN_PROGRESS":
            state_store.save_checkpoint(
                run_id=run_id,
                entity=entity,
                phase="remaining_ids",
                status="COMPLETED",
                parquet_path=(resume_cps or {}).get("remaining_ids", {}).get("parquet_path"),
                start_date=start_date,
                end_date=end_date,
            )

        state_store.save_checkpoint(
            run_id=run_id,
            entity=entity,
            phase="detail_fetch",
            status="COMPLETED",
            last_processed_id=max(changed_ids) if changed_ids else None,
            parquet_path=run_uri,
            start_date=start_date,
            end_date=end_date,
        )

    logger.info(
        "Hoàn tất extract %s | rows=%d | soft_deleted=%d | remaining_ids=%d | uri=%s",
        entity,
        total_count,
        soft_deleted_count,
        len(remaining_ids),
        run_uri,
    )
    return {
        "parquet_path": run_uri,
        "record_count": total_count,
        "soft_deleted_count": soft_deleted_count,
        "window_start_date": start_date,
        "window_end_date": end_date,
        "remaining_ids_count": len(remaining_ids),
        "has_remaining_ids": bool(remaining_ids),
    }


def extract_entity(
    entity,
    run_id,
    run_date_utc,
    config,
    api_client,
    state_store,
    watermark_date,
    mode,
    storage,
    start_date_override=None,
    end_date_override=None,
    resume_cps=None,
    logger=None,
):
    log = logger or get_ingestion_logger("extract")
    extract_cfg = config["extract"]
    load_cfg = config.get("load") or {}
    append_cfg = load_cfg.get("append") or load_cfg.get("upsert") or {}
    soft_delete_on_404 = bool(append_cfg.get("soft_delete_on_404", True))

    entity_cfg = extract_cfg["entities"][entity]
    storage_cfg = extract_cfg.get("storage") or {}
    compression = storage_cfg.get("compression", "snappy")

    normalized_run_date = (parse_utc_date(run_date_utc) or utc_today()).isoformat()
    run_prefix = _run_prefix(entity, run_id)

    strategy = entity_cfg["strategy"]
    default_end = parse_utc_date(end_date_override) or parse_utc_date(normalized_run_date) or utc_today()

    if strategy == "full":
        return _extract_full_refresh(
            entity=entity,
            entity_cfg=entity_cfg,
            run_id=run_id,
            storage=storage,
            run_prefix=run_prefix,
            compression=compression,
            api_client=api_client,
            state_store=state_store,
            window_end_date=default_end,
            logger=log,
        )
    if strategy == "incremental":
        return _extract_incremental_changes(
            entity=entity,
            entity_cfg=entity_cfg,
            extract_cfg=extract_cfg,
            soft_delete_on_404=soft_delete_on_404,
            run_id=run_id,
            run_date_utc=normalized_run_date,
            storage=storage,
            run_prefix=run_prefix,
            compression=compression,
            api_client=api_client,
            state_store=state_store,
            watermark_date=watermark_date,
            mode=mode,
            start_date_override=start_date_override,
            end_date_override=end_date_override,
            resume_cps=resume_cps,
            logger=log,
        )
    raise ValueError(f"Chiến lược extract không được hỗ trợ cho {entity}: {strategy!r}")

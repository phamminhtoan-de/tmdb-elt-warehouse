from datetime import date, datetime, timedelta, timezone

from src.extract.minio_writer import (
    load_changed_ids_object,
    load_remaining_ids_object,
    mark_extract_batch_failed,
    run_batched_fetch_minio,
    run_prefix,
    save_changed_ids_object,
    save_remaining_ids_object,
    upload_verified_part,
    write_success_manifest,
)
from src.logger import get_ingestion_logger
from src.common.parquet import make_record
from src.common.minio_client import is_s3_uri, parse_s3_uri
from src.common.validators import (
    ExtractValidationError,
    validate_changes_page,
    validate_detail_record,
    validate_genres_response,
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


def split_ids_by_limit(ids, max_ids_per_run):
    if max_ids_per_run is None:
        return ids, []
    limit = int(max_ids_per_run)
    return ids[:limit], ids[limit:]


def extract_page_ids(data, include_adult):
    valid_ids = []
    for item in data.get("results") or []:
        if not isinstance(item, dict):
            continue
        if not include_adult and item.get("adult") is True:
            continue
        item_id = item.get("id")
        if isinstance(item_id, bool) or not isinstance(item_id, int):
            continue
        valid_ids.append(item_id)
    return valid_ids


def restore_change_list_state(
    resume_cp,
    storage,
    changed_ids_key,
    remaining_ids_key,
    default_batch_size,
    entity,
    log,
):
    if resume_cp is None:
        return set(), default_batch_size, None

    seen_ids, locked_batch_size, remaining_count = load_changed_ids_object(
        storage, changed_ids_key, default_batch_size
    )
    if resume_cp.get("status") != "COMPLETED" and not remaining_count:
        return seen_ids, locked_batch_size, None

    cached = sorted(seen_ids)
    remaining_ids, _, _, _, _ = load_remaining_ids_object(
        storage, remaining_ids_key, locked_batch_size
    )
    if remaining_count is not None and len(remaining_ids) != remaining_count:
        raise ExtractValidationError(f"Thiếu ID tại {remaining_ids_key}")
    if resume_cp.get("status") != "COMPLETED":
        seen_ids.update(remaining_ids)
        return seen_ids, locked_batch_size, None

    log.info("Tiếp tục %s với %d ID đã lưu và %d ID còn lại", entity, len(cached), len(remaining_ids))
    return seen_ids, locked_batch_size, (cached, remaining_ids, locked_batch_size)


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

    seen_ids, locked_batch_size, completed_result = restore_change_list_state(
        resume_cp=resume_cp,
        storage=storage,
        changed_ids_key=changed_ids_key,
        remaining_ids_key=remaining_ids_key,
        default_batch_size=default_batch_size,
        entity=entity,
        log=log,
    )
    if completed_result is not None:
        return completed_result

    start_chunk = int(resume_cp.get("chunk_index", 0)) if resume_cp is not None else 0
    resume_page = int(resume_cp.get("last_successful_page", 0)) + 1 if resume_cp is not None else 1

    include_adult = bool(incremental_cfg.get("include_adult", False))
    max_pages = incremental_cfg.get("max_pages")
    pages_fetched = 0
    max_ids_per_run = incremental_cfg.get("max_ids_per_run")
    flush_interval = int(checkpoint_cfg.get("page_flush_interval", 5))

    for chunk_idx in range(start_chunk, len(date_chunks)):
        chunk_start, chunk_end = date_chunks[chunk_idx]
        page = resume_page if chunk_idx == start_chunk else 1

        while True:
            params = {
                "start_date": chunk_start.strftime("%Y-%m-%d"),
                "end_date": chunk_end.strftime("%Y-%m-%d"),
                "page": page,
            }
            resp = api_client.get_json(changes_endpoint, params=params, allow_404_soft_delete=False)
            data = validate_changes_page(resp["data"], changes_endpoint)
            seen_ids.update(extract_page_ids(data, include_adult))

            total_pages = int(data.get("total_pages") or 1)
            reached_end = page >= total_pages
            pages_fetched += 1
            limit_reached = max_pages is not None and pages_fetched >= max_pages

            if page % flush_interval == 0 or reached_end or limit_reached:
                save_changed_ids_object(storage, changed_ids_key, seen_ids, locked_batch_size)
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

            if limit_reached and (not reached_end or chunk_idx + 1 < len(date_chunks)):
                raise ExtractValidationError(
                    f"Đã đạt max_pages={max_pages} khi còn dữ liệu. Chạy tiếp với --run-id {run_id}."
                )
            if reached_end:
                break
            page += 1

    sorted_ids, remaining_ids = split_ids_by_limit(sorted(seen_ids), max_ids_per_run)

    if remaining_ids:
        save_remaining_ids_object(
            storage, remaining_ids_key, remaining_ids, locked_batch_size, window_start_date, window_end_date, run_id
        )
    save_changed_ids_object(storage, changed_ids_key, sorted_ids, locked_batch_size, len(remaining_ids))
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


def fetch_one_detail(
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


def extract_full_refresh(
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
        count = upload_verified_part(storage, object_key, records, compression)
        manifest_parts = [
            {
                "batch_index": 1,
                "object_key": object_key,
                "record_count": count,
                "soft_deleted_count": 0,
            }
        ]
        write_success_manifest(storage, run_prefix, run_id, entity, manifest_parts)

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
        mark_extract_batch_failed(state_store, run_id, entity, 1, object_key)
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


def prepare_pending_ids(
    pending_cp, storage, run_prefix, default_batch_size, max_ids_per_run,
    state_store, entity, run_id, run_date_utc, logger,
):
    remaining_ids_key = f"{run_prefix}remaining_ids.json"
    pending_bucket, pending_key = parse_s3_uri(pending_cp["parquet_path"])
    if pending_bucket != storage.bucket or not storage.exists(pending_key):
        raise ExtractValidationError(f"Không đọc được danh sách ID còn lại tại {pending_key}")
    pending_ids, locked_batch_size, orig_start, orig_end, _ = load_remaining_ids_object(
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
    if not pending_ids:
        raise ExtractValidationError(f"Danh sách ID còn lại rỗng tại {pending_key}")
    changed_ids, remaining_ids = split_ids_by_limit(pending_ids, max_ids_per_run)

    changed_ids_key = f"{run_prefix}changed_ids.json"
    if remaining_ids:
        save_remaining_ids_object(
            storage, remaining_ids_key, remaining_ids, locked_batch_size, start_date, end_date, run_id
        )
    save_changed_ids_object(storage, changed_ids_key, changed_ids, locked_batch_size, len(remaining_ids))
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
    logger.info(
        "Extract %s | drain remaining_ids từ run_id=%s | window=%s..%s | selected=%d | remaining=%d",
        entity,
        pending_cp.get("run_id"),
        start_date,
        end_date,
        len(changed_ids),
        len(remaining_ids),
    )
    return changed_ids, remaining_ids, locked_batch_size, start_date, end_date


def resolve_change_window(change_list_cp, mode, watermark_date, incremental_cfg,
                           start_date_override, end_date_override, run_date_utc):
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
    return start_date, end_date


def finish_incremental_checkpoints(
    state_store, previous_remaining_cp, resume_cps, entity, run_id, start_date,
    end_date, changed_ids, remaining_ids, remaining_uri, run_uri,
):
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
            parquet_path=remaining_uri,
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


def find_drainable_pending_cp(
    state_store,
    entity,
    run_id,
    change_list_cp,
    mode,
    start_date_override,
    end_date_override,
):
    if (
        change_list_cp is not None
        or mode == "full"
        or start_date_override is not None
        or end_date_override is not None
        or state_store is None
        or not hasattr(state_store, "get_pending_remaining_ids_checkpoint")
    ):
        return None
    pending_cp = state_store.get_pending_remaining_ids_checkpoint(entity)
    if (
        pending_cp is not None
        and pending_cp.get("run_id") != run_id
        and is_s3_uri(pending_cp.get("parquet_path"))
    ):
        return pending_cp
    return None


def extract_incremental_changes(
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

    remaining_ids_key = f"{run_prefix}remaining_ids.json"
    previous_remaining_cp = find_drainable_pending_cp(
        state_store=state_store,
        entity=entity,
        run_id=run_id,
        change_list_cp=change_list_cp,
        mode=mode,
        start_date_override=start_date_override,
        end_date_override=end_date_override,
    )
    changed_ids = None
    remaining_ids = []
    locked_batch_size = default_batch_size

    if previous_remaining_cp is not None:
        changed_ids, remaining_ids, locked_batch_size, start_date, end_date = prepare_pending_ids(
            previous_remaining_cp, storage, run_prefix, default_batch_size, max_ids_per_run,
            state_store, entity, run_id, run_date_utc, logger,
        )

    if changed_ids is None:
        start_date, end_date = resolve_change_window(
            change_list_cp, mode, watermark_date, incremental_cfg,
            start_date_override, end_date_override, run_date_utc,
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

    detail_endpoint = entity_cfg["detail_endpoint"]
    append_to_response = entity_cfg.get("append_to_response")

    manifest_parts = run_batched_fetch_minio(
        items=changed_ids,
        fetch_fn=lambda item_id: fetch_one_detail(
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

    total_count, soft_deleted_count = write_success_manifest(
        storage, run_prefix, run_id, entity, manifest_parts
    )
    run_uri = storage.build_uri(run_prefix)

    if state_store is not None:
        finish_incremental_checkpoints(
            state_store, previous_remaining_cp, resume_cps, entity, run_id, start_date,
            end_date, changed_ids, remaining_ids, storage.build_uri(remaining_ids_key), run_uri,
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
    prefix = run_prefix(entity, run_id)

    strategy = entity_cfg["strategy"]
    default_end = parse_utc_date(end_date_override) or parse_utc_date(normalized_run_date) or utc_today()

    if strategy == "full":
        return extract_full_refresh(
            entity=entity,
            entity_cfg=entity_cfg,
            run_id=run_id,
            storage=storage,
            run_prefix=prefix,
            compression=compression,
            api_client=api_client,
            state_store=state_store,
            window_end_date=default_end,
            logger=log,
        )
    if strategy == "incremental":
        return extract_incremental_changes(
            entity=entity,
            entity_cfg=entity_cfg,
            extract_cfg=extract_cfg,
            soft_delete_on_404=soft_delete_on_404,
            run_id=run_id,
            run_date_utc=normalized_run_date,
            storage=storage,
            run_prefix=prefix,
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

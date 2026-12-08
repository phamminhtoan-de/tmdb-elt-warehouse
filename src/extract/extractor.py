from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import re

import pyarrow.parquet as pq

from src.config.settings import BASE_DIR
from src.logger import get_extract_logger
from src.parquet_writer import (
    cleanup_batch_work_dir,
    make_record,
    merge_batch_parts,
    next_part_index,
    write_batch_part,
    write_parquet_file,
)
from src.validators import (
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


def extract_metadata_path(parquet_path):
    path = Path(parquet_path)
    return path.with_name(f"{path.stem}_metadata.json")


def write_extract_metadata(parquet_path, run_id, entity, start_date, end_date):
    meta_path = extract_metadata_path(parquet_path)
    meta_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "run_id": str(run_id),
        "entity": str(entity),
        "start_date": parse_utc_date(start_date).isoformat(),
        "end_date": parse_utc_date(end_date).isoformat(),
    }
    tmp_path = meta_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_path.replace(meta_path)
    return meta_path


def read_extract_metadata(parquet_path):
    meta_path = extract_metadata_path(parquet_path)
    if not meta_path.is_file():
        return None
    try:
        data = json.loads(meta_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"File metadata Extract bị lỗi tại {meta_path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError(f"File metadata Extract không hợp lệ tại {meta_path}")
    return data


def _save_changed_ids_file(filepath, ids_set):
    path = Path(filepath)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(sorted(ids_set)), encoding="utf-8")
    tmp_path.replace(path)


def _load_changed_ids_file(filepath):
    path = Path(filepath)
    if not path.is_file():
        return set()
    data = json.loads(path.read_text(encoding="utf-8"))
    return {int(x) for x in data}


def fetch_changed_ids(
    api_client,
    entity,
    changes_endpoint,
    date_chunks,
    incremental_cfg,
    checkpoint_cfg,
    state_store,
    run_id,
    work_dir,
    resume_cp=None,
    logger=None,
):
    log = logger or get_extract_logger()
    changed_ids_path = Path(work_dir) / "changed_ids.json"

    if (
        resume_cp is not None
        and resume_cp.get("status") == "COMPLETED"
        and changed_ids_path.is_file()
    ):
        cached = sorted(_load_changed_ids_file(changed_ids_path))
        log.info(
            "Resume change_list đã hoàn tất cho %s: tải lại %d IDs từ %s",
            entity,
            len(cached),
            changed_ids_path,
        )
        return cached

    seen_ids = _load_changed_ids_file(changed_ids_path) if resume_cp is not None else set()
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
                _save_changed_ids_file(changed_ids_path, seen_ids)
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
                        parquet_path=str(changed_ids_path),
                    )

            if reached_end:
                break
            page += 1

    sorted_ids = sorted(seen_ids)
    if max_ids_per_run is not None:
        sorted_ids = sorted_ids[: int(max_ids_per_run)]

    _save_changed_ids_file(changed_ids_path, set(sorted_ids))
    if state_store is not None:
        state_store.save_checkpoint(
            run_id=run_id,
            entity=entity,
            phase="change_list",
            status="COMPLETED",
            chunk_index=len(date_chunks),
            last_successful_page=0,
            parquet_path=str(changed_ids_path),
        )

    log.info(
        "Hoàn tất change_list cho %s | chunks=%d | unique_ids=%d",
        entity,
        len(date_chunks),
        len(sorted_ids),
    )
    return sorted_ids


def _resolve_storage_dir(extract_cfg):
    storage_cfg = extract_cfg.get("storage") or {}
    base = Path(storage_cfg.get("base_dir", "data"))
    if not base.is_absolute():
        base = BASE_DIR / base
    return base


def _safe_dir_name(run_id):
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", str(run_id)).strip("_") or "run"


def _run_batched_fetch(
    items,
    fetch_fn,
    batch_size,
    max_concurrency,
    work_dir,
    output_path,
    compression,
    state_store,
    run_id,
    entity,
    checkpoint_id_fn,
    soft_delete_on_404,
    logger,
):
    part_index = next_part_index(work_dir)

    for offset in range(0, len(items), batch_size):
        batch = items[offset : offset + batch_size]
        batch_records = []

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
                batch_records.append(make_record(rec_id, data, run_id, is_deleted=is_deleted))

        write_batch_part(batch_records, work_dir, part_index, compression=compression)
        part_index += 1

        if state_store is not None:
            state_store.save_checkpoint(
                run_id=run_id,
                entity=entity,
                phase="detail_fetch",
                status="IN_PROGRESS",
                last_processed_id=max(checkpoint_id_fn(item) for item in batch),
                parquet_path=str(work_dir),
            )

    return merge_batch_parts(
        work_dir,
        output_path,
        compression=compression,
        cleanup_parts=False,
    )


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


def _extract_full_refresh(
    entity,
    entity_cfg,
    run_id,
    output_path,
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

    count = write_parquet_file(records, output_path, compression=compression)
    meta_path = write_extract_metadata(output_path, run_id, entity, window_end_date, window_end_date)
    if state_store is not None:
        state_store.save_checkpoint(
            run_id=run_id,
            entity=entity,
            phase="detail_fetch",
            status="COMPLETED",
            parquet_path=str(output_path),
        )

    logger.info("Hoàn tất full_refresh %s | rows=%d | path=%s", entity, count, output_path)
    return {
        "parquet_path": str(output_path),
        "metadata_path": str(meta_path),
        "record_count": count,
        "soft_deleted_count": 0,
        "window_start_date": window_end_date,
        "window_end_date": window_end_date,
    }


def _extract_incremental_changes(
    entity,
    entity_cfg,
    extract_cfg,
    soft_delete_on_404,
    run_id,
    run_date_utc,
    output_path,
    work_dir,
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

    change_list_cp = (resume_cps or {}).get("change_list")
    detail_cp = (resume_cps or {}).get("detail_fetch")

    changed_ids = fetch_changed_ids(
        api_client=api_client,
        entity=entity,
        changes_endpoint=entity_cfg["changes_endpoint"],
        date_chunks=date_chunks,
        incremental_cfg=incremental_cfg,
        checkpoint_cfg=checkpoint_cfg,
        state_store=state_store,
        run_id=run_id,
        work_dir=work_dir,
        resume_cp=change_list_cp,
        logger=logger,
    )

    last_processed_id = detail_cp.get("last_processed_id") if detail_cp else None
    remaining_ids = [
        item_id
        for item_id in changed_ids
        if last_processed_id is None or item_id > last_processed_id
    ]

    detail_endpoint = entity_cfg["detail_endpoint"]
    append_to_response = entity_cfg.get("append_to_response")

    total_count, soft_deleted_count = _run_batched_fetch(
        items=remaining_ids,
        fetch_fn=lambda item_id: _fetch_one_detail(
            api_client,
            entity,
            detail_endpoint,
            item_id,
            append_to_response,
        ),
        batch_size=int(checkpoint_cfg.get("detail_batch_size", 100)),
        max_concurrency=int(api_cfg.get("max_concurrency", 5)),
        work_dir=work_dir,
        output_path=output_path,
        compression=compression,
        state_store=state_store,
        run_id=run_id,
        entity=entity,
        checkpoint_id_fn=lambda item_id: item_id,
        soft_delete_on_404=soft_delete_on_404,
        logger=logger,
    )

    meta_path = write_extract_metadata(output_path, run_id, entity, start_date, end_date)
    if state_store is not None:
        state_store.save_checkpoint(
            run_id=run_id,
            entity=entity,
            phase="detail_fetch",
            status="COMPLETED",
            last_processed_id=max(changed_ids) if changed_ids else last_processed_id,
            parquet_path=str(output_path),
        )
    cleanup_batch_work_dir(work_dir)

    logger.info(
        "Hoàn tất extract %s | rows=%d | soft_deleted=%d | path=%s",
        entity,
        total_count,
        soft_deleted_count,
        output_path,
    )
    return {
        "parquet_path": str(output_path),
        "metadata_path": str(meta_path),
        "record_count": total_count,
        "soft_deleted_count": soft_deleted_count,
        "window_start_date": start_date,
        "window_end_date": end_date,
    }


def _fetch_one_season_detail(
    api_client,
    detail_endpoint,
    tv_id,
    season_number,
    fallback_id,
):
    endpoint = detail_endpoint.format(series_id=tv_id, season_number=season_number)
    resp = api_client.get_json(endpoint, allow_404_soft_delete=True)
    if resp["not_found"]:
        return fallback_id, None, True
    data = validate_detail_record(
        resp["data"],
        entity="tv_seasons",
        endpoint=endpoint,
    )
    rec_id = data.get("id") if isinstance(data.get("id"), int) and not isinstance(data.get("id"), bool) else fallback_id
    return rec_id, data, False


def _extract_cascading_seasons(
    entity,
    entity_cfg,
    extract_cfg,
    soft_delete_on_404,
    run_id,
    output_path,
    work_dir,
    compression,
    api_client,
    state_store,
    parent_parquet_path,
    window_end_date,
    resume_cps,
    logger,
):
    if not parent_parquet_path or not Path(parent_parquet_path).is_file():
        raise FileNotFoundError(
            f"Không tìm thấy file Parquet của entity cha '{entity_cfg.get('parent_entity')}' để cascading {entity}"
        )

    tv_rows = pq.read_table(parent_parquet_path).to_pylist()
    skip_season_zero = bool(entity_cfg.get("skip_season_zero", True))
    fetch_details = bool(entity_cfg.get("fetch_season_details", False))

    if not fetch_details:
        records = []
        for row in tv_rows:
            if row["is_deleted"] or not row["payload"]:
                continue
            tv_data = json.loads(row["payload"])
            for season in tv_data.get("seasons") or []:
                if not isinstance(season, dict):
                    continue
                season_num = season.get("season_number")
                if skip_season_zero and (season_num is None or season_num == 0):
                    continue
                season_id = season.get("id")
                if isinstance(season_id, bool) or not isinstance(season_id, int):
                    season_id = None
                records.append(make_record(season_id, season, run_id, is_deleted=False))

        count = write_parquet_file(records, output_path, compression=compression)
        meta_path = write_extract_metadata(output_path, run_id, entity, window_end_date, window_end_date)
        if state_store is not None:
            state_store.save_checkpoint(
                run_id=run_id,
                entity=entity,
                phase="detail_fetch",
                status="COMPLETED",
                parquet_path=str(output_path),
            )
        logger.info("Hoàn tất cascading %s (summary) | rows=%d | path=%s", entity, count, output_path)
        return {
            "parquet_path": str(output_path),
            "metadata_path": str(meta_path),
            "record_count": count,
            "soft_deleted_count": 0,
            "window_start_date": window_end_date,
            "window_end_date": window_end_date,
        }

    targets = []
    seen_targets = set()
    for row in tv_rows:
        if row["is_deleted"] or not row["payload"]:
            continue
        tv_data = json.loads(row["payload"])
        tv_id = tv_data.get("id")
        for season in tv_data.get("seasons") or []:
            if not isinstance(season, dict):
                continue
            season_num = season.get("season_number")
            if season_num is None or (skip_season_zero and season_num == 0):
                continue
            key = (int(tv_id), int(season_num))
            if key in seen_targets:
                continue
            seen_targets.add(key)
            fallback_id = season.get("id") if isinstance(season.get("id"), int) else None
            targets.append((int(tv_id), int(season_num), fallback_id))

    targets.sort(key=lambda item: (item[0], item[1]))
    detail_cp = (resume_cps or {}).get("detail_fetch")
    last_processed_idx = detail_cp.get("last_processed_id") if detail_cp else None
    remaining = [
        (idx, item)
        for idx, item in enumerate(targets)
        if last_processed_idx is None or idx > last_processed_idx
    ]

    api_cfg = extract_cfg.get("api") or {}
    checkpoint_cfg = extract_cfg.get("checkpoint") or {}
    detail_endpoint = entity_cfg["detail_endpoint"]

    total_count, soft_deleted_count = _run_batched_fetch(
        items=remaining,
        fetch_fn=lambda entry: _fetch_one_season_detail(
            api_client,
            detail_endpoint,
            entry[1][0],
            entry[1][1],
            entry[1][2],
        ),
        batch_size=int(checkpoint_cfg.get("detail_batch_size", 100)),
        max_concurrency=int(api_cfg.get("max_concurrency", 5)),
        work_dir=work_dir,
        output_path=output_path,
        compression=compression,
        state_store=state_store,
        run_id=run_id,
        entity=entity,
        checkpoint_id_fn=lambda entry: entry[0],
        soft_delete_on_404=soft_delete_on_404,
        logger=logger,
    )

    meta_path = write_extract_metadata(output_path, run_id, entity, window_end_date, window_end_date)
    if state_store is not None:
        state_store.save_checkpoint(
            run_id=run_id,
            entity=entity,
            phase="detail_fetch",
            status="COMPLETED",
            last_processed_id=len(targets) - 1 if targets else last_processed_idx,
            parquet_path=str(output_path),
        )
    cleanup_batch_work_dir(work_dir)

    logger.info(
        "Hoàn tất cascading %s (detail) | rows=%d | soft_deleted=%d | path=%s",
        entity,
        total_count,
        soft_deleted_count,
        output_path,
    )
    return {
        "parquet_path": str(output_path),
        "metadata_path": str(meta_path),
        "record_count": total_count,
        "soft_deleted_count": soft_deleted_count,
        "window_start_date": window_end_date,
        "window_end_date": window_end_date,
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
    start_date_override=None,
    end_date_override=None,
    resume_cps=None,
    parent_parquet_path=None,
    logger=None,
):
    log = logger or get_extract_logger()
    extract_cfg = config["extract"]
    load_cfg = config.get("load") or {}
    append_cfg = load_cfg.get("append") or load_cfg.get("upsert") or {}
    soft_delete_on_404 = bool(append_cfg.get("soft_delete_on_404", True))

    entity_cfg = extract_cfg["entities"][entity]
    storage_cfg = extract_cfg.get("storage") or {}
    compression = storage_cfg.get("compression", "snappy")

    base_dir = _resolve_storage_dir(extract_cfg)
    run_dir = base_dir / run_date_utc / _safe_dir_name(run_id)
    output_path = run_dir / f"{entity}.parquet"
    work_dir = run_dir / entity

    strategy = entity_cfg["strategy"]
    default_end = parse_utc_date(end_date_override) or parse_utc_date(run_date_utc) or utc_today()

    if strategy == "full":
        return _extract_full_refresh(
            entity=entity,
            entity_cfg=entity_cfg,
            run_id=run_id,
            output_path=output_path,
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
            run_date_utc=run_date_utc,
            output_path=output_path,
            work_dir=work_dir,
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

    if strategy == "cascading":
        return _extract_cascading_seasons(
            entity=entity,
            entity_cfg=entity_cfg,
            extract_cfg=extract_cfg,
            soft_delete_on_404=soft_delete_on_404,
            run_id=run_id,
            output_path=output_path,
            work_dir=work_dir,
            compression=compression,
            api_client=api_client,
            state_store=state_store,
            parent_parquet_path=parent_parquet_path,
            window_end_date=default_end,
            resume_cps=resume_cps,
            logger=log,
        )

    raise ValueError(f"Chiến lược extract không được hỗ trợ cho {entity}: {strategy!r}")

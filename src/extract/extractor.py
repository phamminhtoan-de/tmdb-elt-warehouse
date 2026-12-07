from concurrent.futures import ThreadPoolExecutor, as_completed
import json
from pathlib import Path

import pyarrow.parquet as pq

from src.config.settings import BASE_DIR
from src.extract.incremental import compute_date_window, split_date_chunks, utc_today
from src.extract.pagination import fetch_changed_ids
from src.monitoring.logger import get_extract_logger
from src.storage.parquet_writer import (
    make_record,
    merge_batch_parts,
    next_part_index,
    write_batch_part,
    write_parquet_file,
)
from src.validation.extract_validation import (
    validate_detail_record,
    validate_genres_response,
)


def _resolve_storage_dir(extract_cfg):
    storage_cfg = extract_cfg.get("storage") or {}
    base = Path(storage_cfg.get("base_dir", "data"))
    if not base.is_absolute():
        base = BASE_DIR / base
    return base


def _run_batched_fetch(
    items,
    fetch_fn,
    batch_size,
    max_concurrency,
    work_dir,
    output_path,
    compression,
    checkpoint_mgr,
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
                if rec_id is None:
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

        if checkpoint_mgr is not None:
            checkpoint_mgr.save_checkpoint(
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
        cleanup_parts=True,
    )


def _fetch_one_detail(
    api_client,
    entity,
    detail_endpoint,
    item_id,
    append_to_response,
    require_non_empty_id,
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
        require_non_empty_id=require_non_empty_id,
    )
    return item_id, data, False


def _extract_full_refresh(
    entity,
    entity_cfg,
    run_id,
    output_path,
    compression,
    api_client,
    checkpoint_mgr,
    window_end_date,
    logger,
):
    endpoint = entity_cfg["endpoint"]
    response_key = entity_cfg.get("response_key", "genres")
    resp = api_client.get_json(endpoint, allow_404_soft_delete=False)
    items = validate_genres_response(resp["data"], response_key, endpoint)
    records = [make_record(item["id"], item, run_id, is_deleted=False) for item in items]

    count = write_parquet_file(records, output_path, compression=compression)
    if checkpoint_mgr is not None:
        checkpoint_mgr.save_checkpoint(
            run_id=run_id,
            entity=entity,
            phase="detail_fetch",
            status="COMPLETED",
            parquet_path=str(output_path),
        )

    logger.info("Hoàn tất full_refresh %s | rows=%d | path=%s", entity, count, output_path)
    return {
        "parquet_path": str(output_path),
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
    output_path,
    work_dir,
    compression,
    api_client,
    checkpoint_mgr,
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
    validation_cfg = extract_cfg.get("validation") or {}

    start_date, end_date = compute_date_window(
        mode=mode,
        last_synced_date=watermark_date,
        incremental_cfg=incremental_cfg,
        start_date_override=start_date_override,
        end_date_override=end_date_override,
    )
    max_chunk_days = int(incremental_cfg.get("max_chunk_days", 14))
    date_chunks = split_date_chunks(start_date, end_date, max_chunk_days=max_chunk_days)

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
        checkpoint_mgr=checkpoint_mgr,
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
    require_non_empty_id = bool(validation_cfg.get("require_non_empty_id", True))

    total_count, soft_deleted_count = _run_batched_fetch(
        items=remaining_ids,
        fetch_fn=lambda item_id: _fetch_one_detail(
            api_client,
            entity,
            detail_endpoint,
            item_id,
            append_to_response,
            require_non_empty_id,
        ),
        batch_size=int(checkpoint_cfg.get("detail_batch_size", 100)),
        max_concurrency=int(api_cfg.get("max_concurrency", 5)),
        work_dir=work_dir,
        output_path=output_path,
        compression=compression,
        checkpoint_mgr=checkpoint_mgr,
        run_id=run_id,
        entity=entity,
        checkpoint_id_fn=lambda item_id: item_id,
        soft_delete_on_404=soft_delete_on_404,
        logger=logger,
    )

    if checkpoint_mgr is not None:
        checkpoint_mgr.save_checkpoint(
            run_id=run_id,
            entity=entity,
            phase="detail_fetch",
            status="COMPLETED",
            last_processed_id=max(changed_ids) if changed_ids else last_processed_id,
            parquet_path=str(output_path),
        )

    logger.info(
        "Hoàn tất extract %s | rows=%d | soft_deleted=%d | path=%s",
        entity,
        total_count,
        soft_deleted_count,
        output_path,
    )
    return {
        "parquet_path": str(output_path),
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
    require_non_empty_id,
):
    endpoint = detail_endpoint.format(series_id=tv_id, season_number=season_number)
    resp = api_client.get_json(endpoint, allow_404_soft_delete=True)
    if resp["not_found"]:
        return fallback_id, None, True
    data = validate_detail_record(
        resp["data"],
        entity="tv_seasons",
        endpoint=endpoint,
        require_non_empty_id=require_non_empty_id,
    )
    data["tv_id"] = tv_id
    return data["id"], data, False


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
    checkpoint_mgr,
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
            tv_id = tv_data.get("id")
            for season in tv_data.get("seasons") or []:
                if not isinstance(season, dict):
                    continue
                season_num = season.get("season_number")
                if skip_season_zero and (season_num is None or season_num == 0):
                    continue
                season_id = season.get("id")
                if isinstance(season_id, bool) or not isinstance(season_id, int):
                    continue
                enriched = dict(season)
                enriched["tv_id"] = tv_id
                records.append(make_record(season_id, enriched, run_id, is_deleted=False))

        count = write_parquet_file(records, output_path, compression=compression)
        if checkpoint_mgr is not None:
            checkpoint_mgr.save_checkpoint(
                run_id=run_id,
                entity=entity,
                phase="detail_fetch",
                status="COMPLETED",
                parquet_path=str(output_path),
            )
        logger.info("Hoàn tất cascading %s (summary) | rows=%d | path=%s", entity, count, output_path)
        return {
            "parquet_path": str(output_path),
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
    validation_cfg = extract_cfg.get("validation") or {}
    require_non_empty_id = bool(validation_cfg.get("require_non_empty_id", True))
    detail_endpoint = entity_cfg["detail_endpoint"]

    total_count, soft_deleted_count = _run_batched_fetch(
        items=remaining,
        fetch_fn=lambda entry: _fetch_one_season_detail(
            api_client,
            detail_endpoint,
            entry[1][0],
            entry[1][1],
            entry[1][2],
            require_non_empty_id,
        ),
        batch_size=int(checkpoint_cfg.get("detail_batch_size", 100)),
        max_concurrency=int(api_cfg.get("max_concurrency", 5)),
        work_dir=work_dir,
        output_path=output_path,
        compression=compression,
        checkpoint_mgr=checkpoint_mgr,
        run_id=run_id,
        entity=entity,
        checkpoint_id_fn=lambda entry: entry[0],
        soft_delete_on_404=soft_delete_on_404,
        logger=logger,
    )

    if checkpoint_mgr is not None:
        checkpoint_mgr.save_checkpoint(
            run_id=run_id,
            entity=entity,
            phase="detail_fetch",
            status="COMPLETED",
            last_processed_id=len(targets) - 1 if targets else last_processed_idx,
            parquet_path=str(output_path),
        )

    logger.info(
        "Hoàn tất cascading %s (detail) | rows=%d | soft_deleted=%d | path=%s",
        entity,
        total_count,
        soft_deleted_count,
        output_path,
    )
    return {
        "parquet_path": str(output_path),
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
    checkpoint_mgr,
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
    load_upsert_cfg = (config.get("load") or {}).get("upsert") or {}
    soft_delete_on_404 = bool(load_upsert_cfg.get("soft_delete_on_404", True))

    entity_cfg = extract_cfg["entities"][entity]
    storage_cfg = extract_cfg.get("storage") or {}
    compression = storage_cfg.get("compression", "snappy")

    base_dir = _resolve_storage_dir(extract_cfg)
    run_dir = base_dir / run_date_utc / run_id
    output_path = run_dir / f"{entity}.parquet"
    work_dir = run_dir / entity

    strategy = entity_cfg["strategy"]
    default_end = end_date_override or utc_today()

    if strategy == "full_refresh":
        return _extract_full_refresh(
            entity=entity,
            entity_cfg=entity_cfg,
            run_id=run_id,
            output_path=output_path,
            compression=compression,
            api_client=api_client,
            checkpoint_mgr=checkpoint_mgr,
            window_end_date=default_end,
            logger=log,
        )

    if strategy == "incremental_changes":
        return _extract_incremental_changes(
            entity=entity,
            entity_cfg=entity_cfg,
            extract_cfg=extract_cfg,
            soft_delete_on_404=soft_delete_on_404,
            run_id=run_id,
            output_path=output_path,
            work_dir=work_dir,
            compression=compression,
            api_client=api_client,
            checkpoint_mgr=checkpoint_mgr,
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
            checkpoint_mgr=checkpoint_mgr,
            parent_parquet_path=parent_parquet_path,
            window_end_date=default_end,
            resume_cps=resume_cps,
            logger=log,
        )

    raise ValueError(f"Chiến lược extract không được hỗ trợ cho {entity}: {strategy!r}")

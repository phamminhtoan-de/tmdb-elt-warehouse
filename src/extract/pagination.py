import json
from pathlib import Path

from src.monitoring.logger import get_extract_logger
from src.validation.extract_validation import validate_changes_page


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
    checkpoint_mgr,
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
                if checkpoint_mgr is not None:
                    next_chunk = chunk_idx + 1 if reached_end else chunk_idx
                    saved_page = 0 if reached_end else page
                    checkpoint_mgr.save_checkpoint(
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
    if checkpoint_mgr is not None:
        checkpoint_mgr.save_checkpoint(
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

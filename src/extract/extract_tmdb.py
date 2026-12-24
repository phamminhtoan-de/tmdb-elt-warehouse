from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import logging
import math
import sqlite3
from time import monotonic
from typing import Any

import requests

from src.common.minio_client import build_run_prefix, parse_s3_uri
from src.common.parquet_io import (
    PartWriteSpec,
    load_changed_ids_object,
    load_validated_manifest,
    make_record,
    mark_file_log_failed,
    reuse_completed_part,
    run_batched_fetch_minio,
    save_changed_ids_object,
    upload_verified_part,
    write_detail_part,
    write_success_manifest,
)
from src.logger import get_ingestion_logger, log_event
from src.extract.api_client import ExtractValidationError, validate_changes_page, validate_genres_response

TMDB_MAX_CHANGES_WINDOW_DAYS = 14
EXPORT_NAMES = {"movies": "movie", "tv": "tv_series", "people": "person"}


@dataclass(frozen=True)
class ExtractContext:
    entity: str
    run_id: str
    prefix: str
    storage: Any
    store: Any
    api_client: Any
    compression: str
    soft_delete_on_404: bool
    logger: Any


def get_utc_today():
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
    last_synced_date,
    incremental_cfg,
    start_date_override=None,
    end_date_override=None,
    today_utc=None,
):
    end_date = parse_utc_date(end_date_override) or parse_utc_date(today_utc) or get_utc_today()
    explicit_start = parse_utc_date(start_date_override)

    if explicit_start is not None:
        if explicit_start > end_date:
            raise ValueError(
                f"start_date ({explicit_start}) không được lớn hơn end_date ({end_date})"
            )
        return explicit_start, end_date

    if last_synced_date is None:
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
    default_batch_size,
    entity,
    log,
):
    if resume_cp is None:
        return set(), default_batch_size, None

    seen_ids, locked_batch_size = load_changed_ids_object(
        storage, changed_ids_key, default_batch_size
    )
    if resume_cp.get("status") != "COMPLETED":
        return seen_ids, locked_batch_size, None

    cached = sorted(seen_ids)
    log_event(log, "RESUMED", entity=entity, run_id=resume_cp.get("run_id"), mode="incremental",
              phase="change_list", cached_ids=len(cached))
    return seen_ids, locked_batch_size, (cached, locked_batch_size)


def flush_change_list_checkpoint(
    storage,
    state_store,
    changed_ids_key,
    seen_ids,
    locked_batch_size,
    run_id,
    entity,
    chunk_idx,
    page,
    reached_end,
    window_start_date,
    window_end_date,
):
    save_changed_ids_object(storage, changed_ids_key, seen_ids, locked_batch_size)
    if state_store is None:
        return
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


def fetch_chunk_pages(
    ctx,
    changes_endpoint,
    chunk_idx,
    chunk_start,
    chunk_end,
    start_page,
    include_adult,
    flush_interval,
    seen_ids,
    locked_batch_size,
    changed_ids_key,
    window_start_date,
    window_end_date,
):
    page = start_page
    while True:
        params = {
            "start_date": chunk_start.strftime("%Y-%m-%d"),
            "end_date": chunk_end.strftime("%Y-%m-%d"),
            "page": page,
        }
        resp = ctx.api_client.get_json(changes_endpoint, params=params, allow_404_soft_delete=False)
        data = validate_changes_page(resp["data"], changes_endpoint)
        seen_ids.update(extract_page_ids(data, include_adult))

        total_pages = int(data.get("total_pages") or 1)
        reached_end = page >= total_pages

        if page % flush_interval == 0 or reached_end:
            flush_change_list_checkpoint(
                storage=ctx.storage,
                state_store=ctx.store,
                changed_ids_key=changed_ids_key,
                seen_ids=seen_ids,
                locked_batch_size=locked_batch_size,
                run_id=ctx.run_id,
                entity=ctx.entity,
                chunk_idx=chunk_idx,
                page=page,
                reached_end=reached_end,
                window_start_date=window_start_date,
                window_end_date=window_end_date,
            )

        if reached_end:
            return
        page += 1


def fetch_changed_ids(
    ctx,
    changes_endpoint,
    date_chunks,
    incremental_cfg,
    checkpoint_cfg,
    resume_cp=None,
    window_start_date=None,
    window_end_date=None,
):
    changed_ids_key = f"{ctx.prefix}changed_ids.json"
    default_batch_size = int(checkpoint_cfg.get("detail_batch_size", 100))

    seen_ids, locked_batch_size, completed_result = restore_change_list_state(
        resume_cp=resume_cp,
        storage=ctx.storage,
        changed_ids_key=changed_ids_key,
        default_batch_size=default_batch_size,
        entity=ctx.entity,
        log=ctx.logger,
    )
    if completed_result is not None:
        return completed_result

    start_chunk = int(resume_cp.get("chunk_index", 0)) if resume_cp is not None else 0
    resume_page = int(resume_cp.get("last_successful_page", 0)) + 1 if resume_cp is not None else 1
    include_adult = bool(incremental_cfg.get("include_adult", False))
    flush_interval = int(checkpoint_cfg.get("page_flush_interval", 5))

    for chunk_idx in range(start_chunk, len(date_chunks)):
        chunk_start, chunk_end = date_chunks[chunk_idx]
        start_page = resume_page if chunk_idx == start_chunk else 1
        fetch_chunk_pages(
            ctx, changes_endpoint, chunk_idx, chunk_start, chunk_end, start_page,
            include_adult, flush_interval, seen_ids, locked_batch_size,
            changed_ids_key, window_start_date, window_end_date,
        )

    sorted_ids = sorted(seen_ids)
    save_changed_ids_object(ctx.storage, changed_ids_key, sorted_ids, locked_batch_size)
    if ctx.store is not None:
        ctx.store.save_checkpoint(
            run_id=ctx.run_id,
            entity=ctx.entity,
            phase="change_list",
            status="COMPLETED",
            chunk_index=len(date_chunks),
            last_successful_page=0,
            parquet_path=ctx.storage.build_uri(changed_ids_key),
            start_date=window_start_date,
            end_date=window_end_date,
        )

    log_event(ctx.logger, "RUNNING", entity=ctx.entity, run_id=ctx.run_id, mode="incremental",
              phase="change_list", chunks=len(date_chunks), unique_ids=len(sorted_ids),
              batch_size=locked_batch_size)
    return sorted_ids, locked_batch_size


def fetch_one_detail(
    api_client,
    detail_endpoint,
    item_id,
    append_to_response,
):
    endpoint = detail_endpoint.format(id=item_id)
    params = {"append_to_response": append_to_response} if append_to_response else None
    resp = api_client.get_json(endpoint, params=params, allow_404_soft_delete=True)
    if resp["not_found"]:
        return item_id, None, True
    return item_id, resp["data"], False


def extract_full_refresh(ctx, entity_cfg, window_end_date, full=False):
    endpoint = entity_cfg["endpoint"]
    response_key = entity_cfg.get("response_key", "genres")
    object_key = f"{ctx.prefix}part-00001.parquet"
    if ctx.store is not None:
        ctx.store.start_batch(
            ctx.run_id,
            ctx.entity,
            extract_mode="full" if full else "incremental",
            source_type="api_full_refresh",
            watermark_start=window_end_date,
            watermark_end=window_end_date,
        )

    try:
        resp = ctx.api_client.get_json(endpoint, allow_404_soft_delete=False)
        items = validate_genres_response(resp["data"], response_key, endpoint)
        records = [make_record(item.get("id"), item, ctx.run_id, is_deleted=False) for item in items]

        if ctx.store is not None:
            ctx.store.init_file_logs(ctx.run_id, ctx.entity, ctx.storage.bucket, [(1, object_key)])

        count, file_size_bytes = upload_verified_part(ctx.storage, object_key, records, ctx.compression)
        manifest_parts = [
            {
                "batch_index": 1,
                "object_key": object_key,
                "record_count": count,
                "soft_deleted_count": 0,
                "file_size_bytes": file_size_bytes,
            }
        ]
        write_success_manifest(ctx.storage, ctx.prefix, ctx.run_id, ctx.entity, manifest_parts, full=full)

        run_uri = ctx.storage.build_uri(ctx.prefix)
        if ctx.store is not None:
            ctx.store.upsert_file_log(
                run_id=ctx.run_id,
                entity=ctx.entity,
                bucket_name=ctx.storage.bucket,
                file_number=1,
                object_path=object_key,
                status="EXTRACTED",
                row_count=count,
                soft_deleted_count=0,
                file_size_bytes=file_size_bytes,
            )
            ctx.store.save_checkpoint(
                run_id=ctx.run_id,
                entity=ctx.entity,
                phase="detail_fetch",
                status="COMPLETED",
                parquet_path=run_uri,
                start_date=window_end_date,
                end_date=window_end_date,
            )
            ctx.store.finish_batch(
                ctx.run_id,
                ctx.entity,
                "SUCCESS",
                total_records=count,
                total_files=1,
                total_bytes=file_size_bytes,
            )
    except Exception as exc:
        log_event(ctx.logger, "FAILED", stage="STORAGE", entity=ctx.entity, run_id=ctx.run_id,
                  batch=1, object=object_key, level=logging.ERROR, exc_info=True)
        mark_file_log_failed(ctx.store, ctx.run_id, ctx.entity, ctx.storage.bucket, 1, object_key)
        if ctx.store is not None:
            ctx.store.finish_batch(ctx.run_id, ctx.entity, "FAILED", error_message=str(exc))
        raise

    log_event(ctx.logger, "COMPLETED", entity=ctx.entity, run_id=ctx.run_id,
              mode="full" if full else "incremental", phase="full_refresh", rows=count, uri=run_uri)
    return {
        "parquet_path": run_uri,
        "record_count": count,
        "soft_deleted_count": 0,
        "window_start_date": window_end_date,
        "window_end_date": window_end_date,
    }


def resolve_change_window(change_list_cp, watermark_date, incremental_cfg,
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
            last_synced_date=watermark_date,
            incremental_cfg=incremental_cfg,
            start_date_override=start_date_override,
            end_date_override=end_date_override,
            today_utc=run_date_utc,
        )
    return start_date, end_date


def extract_incremental_changes(
    ctx,
    entity_cfg,
    extract_cfg,
    run_date_utc,
    watermark_date,
    start_date_override,
    end_date_override,
    resume_cps,
):
    incremental_cfg = extract_cfg.get("incremental") or {}
    checkpoint_cfg = extract_cfg.get("checkpoint") or {}
    api_cfg = extract_cfg.get("api") or {}

    change_list_cp = (resume_cps or {}).get("change_list")
    start_date, end_date = resolve_change_window(
        change_list_cp, watermark_date, incremental_cfg,
        start_date_override, end_date_override, run_date_utc,
    )
    date_chunks = split_date_chunks(
        start_date,
        end_date,
        max_chunk_days=TMDB_MAX_CHANGES_WINDOW_DAYS,
    )

    if ctx.store is not None:
        ctx.store.start_batch(
            ctx.run_id,
            ctx.entity,
            extract_mode="incremental",
            source_type="api_incremental",
            watermark_start=start_date,
            watermark_end=end_date,
        )

    log_event(ctx.logger, "RESUMED" if change_list_cp else "STARTED", entity=ctx.entity,
              run_id=ctx.run_id, mode="incremental", window=f"{start_date}..{end_date}", chunks=len(date_chunks))

    try:
        changed_ids, locked_batch_size = fetch_changed_ids(
            ctx=ctx,
            changes_endpoint=entity_cfg["changes_endpoint"],
            date_chunks=date_chunks,
            incremental_cfg=incremental_cfg,
            checkpoint_cfg=checkpoint_cfg,
            resume_cp=change_list_cp,
            window_start_date=start_date,
            window_end_date=end_date,
        )

        detail_endpoint = entity_cfg["detail_endpoint"]
        append_to_response = entity_cfg.get("append_to_response")

        manifest_parts = run_batched_fetch_minio(
            items=changed_ids,
            fetch_fn=lambda item_id: fetch_one_detail(
                ctx.api_client,
                detail_endpoint,
                item_id,
                append_to_response,
            ),
            batch_size=locked_batch_size,
            max_concurrency=int(api_cfg.get("max_concurrency", 5)),
            storage=ctx.storage,
            run_prefix=ctx.prefix,
            compression=ctx.compression,
            state_store=ctx.store,
            run_id=ctx.run_id,
            entity=ctx.entity,
            soft_delete_on_404=ctx.soft_delete_on_404,
            logger=ctx.logger,
        )

        total_count, soft_deleted_count = write_success_manifest(
            ctx.storage, ctx.prefix, ctx.run_id, ctx.entity, manifest_parts
        )
        total_bytes = sum(int(part.get("file_size_bytes", 0) or 0) for part in manifest_parts)
        run_uri = ctx.storage.build_uri(ctx.prefix)

        if ctx.store is not None:
            ctx.store.save_checkpoint(
                run_id=ctx.run_id,
                entity=ctx.entity,
                phase="detail_fetch",
                status="COMPLETED",
                last_processed_id=max(changed_ids) if changed_ids else None,
                parquet_path=run_uri,
                start_date=start_date,
                end_date=end_date,
            )
            ctx.store.finish_batch(
                ctx.run_id,
                ctx.entity,
                "SUCCESS",
                total_records=total_count,
                total_files=len(manifest_parts),
                total_bytes=total_bytes,
                watermark_start=start_date,
                watermark_end=end_date,
            )
    except Exception as exc:
        if ctx.store is not None:
            ctx.store.finish_batch(ctx.run_id, ctx.entity, "FAILED", error_message=str(exc))
        raise

    log_event(ctx.logger, "COMPLETED",
              entity=ctx.entity, run_id=ctx.run_id, mode="incremental", rows=total_count,
              soft_deleted=soft_deleted_count, uri=run_uri)
    return {
        "parquet_path": run_uri,
        "record_count": total_count,
        "soft_deleted_count": soft_deleted_count,
        "window_start_date": start_date,
        "window_end_date": end_date,
    }


def fetch_export_rows(entity, day, timeout):
    name = EXPORT_NAMES[entity]
    url = f"https://files.tmdb.org/p/exports/{name}_ids_{day:%m_%d_%Y}.json.gz"
    with requests.get(url, stream=True, timeout=timeout) as response:
        response.raise_for_status()
        with gzip.GzipFile(fileobj=response.raw) as stream:
            for line in stream:
                row = json.loads(line)
                if row.get("adult") is True:
                    continue
                item_id = int(row["id"])
                score = float(row.get("popularity") or 0)
                if item_id <= 0 or not math.isfinite(score):
                    raise ExtractValidationError(f"Invalid export row for {entity}")
                yield item_id, score


def freeze_ids(storage, prefix, entity, day, cfg, should_stop):
    size = int(cfg.get("checkpoint", {}).get("detail_batch_size", 100))
    page_size = size * 100
    requested_day = day
    with closing(sqlite3.connect("")) as db:
        db.execute("PRAGMA temp_store=FILE")
        db.execute("CREATE TABLE ids (id INTEGER PRIMARY KEY, score REAL)")
        for attempt in range(2):
            try:
                for i, row in enumerate(fetch_export_rows(entity, day, cfg.get("api", {}).get("timeout_seconds", 15))):
                    if i % 10000 == 0 and should_stop():
                        return None
                    db.execute("INSERT INTO ids VALUES (?,?) ON CONFLICT(id) DO UPDATE "
                               "SET score=max(score,excluded.score)", row)
                break
            except requests.HTTPError as exc:
                if attempt or exc.response is None or exc.response.status_code != 404:
                    raise
                day -= timedelta(days=1)
        rows = db.execute("SELECT id FROM ids ORDER BY score DESC, id")
        total = 0
        while page := rows.fetchmany(page_size):
            if should_stop():
                return None
            storage.put_json(f"{prefix}ids-{total // page_size:06d}.json", [r[0] for r in page])
            total += len(page)
        if not total:
            raise ExtractValidationError(f"Empty ID export for {entity}")
        index = {"entity": entity, "date": day.isoformat(), "requested_date": requested_day.isoformat(),
                 "total": total,
                 "batch_size": size, "page_size": page_size}
        storage.put_json(prefix + "full_ids.json", index)
        return index


def read_full_ids_index(storage, uri, entity):
    bucket, key = parse_s3_uri(uri)
    if bucket != storage.bucket or not key.startswith(entity + "/run_id=") or not key.endswith("/full_ids.json"):
        raise ExtractValidationError(f"Invalid full checkpoint: {uri}")
    index = storage.get_json(key)
    if (index["entity"] != entity or index["total"] <= 0 or index["batch_size"] <= 0
            or index["page_size"] <= 0 or index["page_size"] % index["batch_size"]):
        raise ExtractValidationError(f"Invalid full index: {uri}")
    return index, key.rsplit("/", 1)[0] + "/"


def log_full_progress(logger, started, entity, run_id, status, done=None, total=None, **details):
    elapsed = monotonic() - started
    if total and done is not None:
        details.update(processed=done, total=total, remaining=total - done, percent=round(100 * done / total, 2))
    if status == "RUNNING":
        rate = details["processed_in_run"] / elapsed if elapsed > 0 else 0
        details.update(event="batch_processed", rate_ids_per_s=round(rate, 2))
    log_event(logger, status, entity=entity, run_id=run_id, mode="full", elapsed_s=round(elapsed, 3), **details)


@dataclass(frozen=True)
class FullSession:
    entity: str
    run_id: str
    prefix: str
    uri: str
    page_prefix: str
    index_uri: str
    index: dict
    start: int
    current: Any
    day: date
    started: float
    store: Any
    storage: Any
    logger: Any

    def log(self, status, done=None, total=None, **details):
        log_full_progress(
            self.logger, self.started, self.entity, self.run_id, status,
            done=done, total=total, **details,
        )

    def save_checkpoint(self, status, offset):
        total = self.index["total"]
        self.store.save_checkpoint(
            self.run_id,
            self.entity,
            "full_ids",
            status,
            chunk_index=offset,
            parquet_path=self.index_uri,
            start_date=self.day,
            end_date=self.day,
            extract_mode="full",
            source_type="api_full_export",
            extra={
                "index_uri": self.index_uri,
                "offset": offset,
                "total_ids": total,
                "has_remaining_ids": offset < total,
                "index_completed": offset >= total,
                "run_uri": self.uri,
            },
        )

    def build_result(self, done, *, processed=0, reason=None, **extra):
        total = self.index["total"]
        data = dict(
            run_id=self.run_id,
            parquet_path=self.uri,
            window_start_date=self.day.isoformat(),
            window_end_date=self.day.isoformat(),
            remaining_ids_count=total - done,
            processed_in_run=processed,
            has_remaining_ids=done < total,
            record_count=0,
            soft_deleted_count=0,
            load_ids=self.store.get_pending_full_runs(self.entity, self.index_uri),
        ) | extra
        status = "STOPPED" if done < total else "COMPLETED"
        last_batch = None
        if reason in {"stop_requested", "max_duration_minutes"} and processed:
            last_batch = math.ceil((done - self.start) / self.index["batch_size"])
        self.log(status, done, total, reason=reason, processed_in_run=processed, batch=last_batch)
        return data


def resolve_completed_full_state(entity, run_id, store, storage, resume_cps=None, *, force=False, strategy="incremental"):
    if force or store is None:
        return None
    if strategy == "full":
        latest_date = store.get_latest_bronze_load_date(entity)
        if latest_date is None:
            return None
        return {
            "index_date": latest_date,
            "index_uri": None,
            "total": None,
            "pending_full_ids": [],
        }
    if storage is None:
        return None
    if resume_cps and "full_ids" in resume_cps:
        return None
    if store.get_checkpoint(run_id, entity, "full_ids"):
        return None
    latest = store.get_latest_full_checkpoint(entity)
    if not latest or latest.get("status") == "IN_PROGRESS":
        return None
    index_uri = latest["parquet_path"]
    index, _ = read_full_ids_index(storage, index_uri, entity)
    if int(latest.get("chunk_index", 0) or 0) < int(index["total"]):
        return None
    return {
        "index_date": date.fromisoformat(index["date"]),
        "index_uri": index_uri,
        "total": int(index["total"]),
        "pending_full_ids": store.get_pending_full_runs(entity, index_uri),
    }


def resolve_full_session(entity, run_id, run_date, cfg, store, storage, force, should_stop, logger, started):
    latest = store.get_latest_full_checkpoint(entity)
    current = store.get_checkpoint(run_id, entity, "full_ids")
    if current and latest["run_id"] != run_id:
        raise ValueError("Run ID cũ, hãy dùng run_id mới để tiếp tục full")
    if not force and latest and latest["status"] == "IN_PROGRESS":
        current = latest
        run_id = current["run_id"]

    prefix = build_run_prefix(entity, run_id)
    uri = storage.build_uri(prefix)
    if not current and storage.exists(prefix + "_SUCCESS"):
        raise ValueError(f"Run ID đã tồn tại trên MinIO: {run_id}. Hãy chọn run_id mới.")

    previous = current or (latest if not force else None)
    if previous:
        index_uri = previous["parquet_path"]
        index, page_prefix = read_full_ids_index(storage, index_uri, entity)
        start = previous["chunk_index"]
    if not previous:
        if should_stop():
            log_full_progress(logger, started, entity, run_id, "STOPPED", reason="stop_requested")
            return None, {"run_id": run_id, "load_ids": [], "stopped": True}
        page_prefix = prefix
        log_full_progress(logger, started, entity, run_id, "STARTED", phase="index")
        index = freeze_ids(storage, prefix, entity, run_date, cfg, should_stop)
        if index is None:
            log_full_progress(logger, started, entity, run_id, "STOPPED", phase="index", reason="stop_requested")
            return None, {"run_id": run_id, "load_ids": [], "stopped": True}
        index_uri = storage.build_uri(prefix + "full_ids.json")
        start = 0

    session = FullSession(
        entity=entity,
        run_id=run_id,
        prefix=prefix,
        uri=uri,
        page_prefix=page_prefix,
        index_uri=index_uri,
        index=index,
        start=start,
        current=current,
        day=date.fromisoformat(index["date"]),
        started=started,
        store=store,
        storage=storage,
        logger=logger,
    )
    return session, None


def fetch_full_batches(
    session, existing, part_spec, should_stop, *, max_batches=None, max_duration_seconds=None
):
    total = session.index["total"]
    size = session.index["batch_size"]
    page_size = session.index["page_size"]

    parts = []
    pos = session.start
    fetched_this_session = 0
    processed = 0
    reason = None
    page_number, page = None, None
    resuming = bool(session.current or session.start or existing)
    while pos < total:
        number = len(parts) + 1
        key = f"{session.prefix}part-{number:05d}.parquet"
        reused = reuse_completed_part(existing.get(number), number, key, strict_key=True)
        if reused is not None:
            parts.append(reused)
            pos = min(total, pos + size)
            continue
        if resuming:
            session.log("RESUMED", pos, total)
            resuming = False
        if should_stop():
            reason = "stop_requested"
            break
        if max_batches is not None and fetched_this_session >= max_batches:
            reason = "max_batches_per_run"
            break
        if (
            parts
            and max_duration_seconds is not None
            and (monotonic() - session.started) >= max_duration_seconds
        ):
            reason = "max_duration_minutes"
            break
        if page_number != pos // page_size:
            page_number = pos // page_size
            page = session.storage.get_json(f"{session.page_prefix}ids-{page_number:06d}.json")
            if len(page) != min(page_size, total - page_number * page_size):
                raise ExtractValidationError(f"Incomplete ID page {page_number}")
        offset = pos % page_size
        ids = page[offset:offset + size]
        parts.append(write_detail_part(part_spec, ids, number, key))
        pos += len(ids)
        fetched_this_session += 1
        processed += len(ids)
        session.log("RUNNING", pos, total, batch=number, processed_in_run=processed, batch_size=len(ids),
                    first_batch=fetched_this_session == 1, last_batch=pos == total or fetched_this_session == max_batches)
    return pos, parts, processed, reason


def extract_full_ids(entity, run_id, run_date, config, store, storage, fetch_fn, logger,
                     *, pool, force=False, should_stop=lambda: False):
    started = monotonic()
    cfg = config["extract"]
    session, stopped_result = resolve_full_session(
        entity, run_id, run_date, cfg, store, storage, force, should_stop, logger, started
    )
    if stopped_result is not None:
        return stopped_result

    total, size = session.index["total"], session.index["batch_size"]
    if session.start == total or (session.current and session.current["status"] == "COMPLETED"):
        return session.build_result(session.start)

    store.start_batch(
        session.run_id,
        entity,
        extract_mode="full",
        source_type="api_full_export",
        watermark_start=session.day,
        watermark_end=session.day,
    )
    if not session.current:
        session.save_checkpoint("IN_PROGRESS", session.start)

    processed, reason = 0, None
    try:
        existing = store.get_file_logs(session.run_id, entity)
        if storage.exists(session.prefix + "_SUCCESS"):
            session.log("RESUMED", phase="manifest")
            manifest = load_validated_manifest(
                storage, session.uri, entity=entity, run_id=session.run_id
            )
            if manifest.get("mode") != "full":
                raise ExtractValidationError(f"Run ID already in use: {session.run_id}")
            parts = manifest["parts"]
            pos = min(total, session.start + size * len(parts))
            count, deleted = manifest["total_records"], manifest["soft_deleted_count"]
            total_bytes = int(
                manifest.get("total_bytes")
                or sum(int(part.get("file_size_bytes", 0) or 0) for part in parts)
            )
        else:
            part_spec = PartWriteSpec(
                fetch_fn=fetch_fn,
                max_concurrency=int(cfg.get("api", {}).get("max_concurrency", 5)),
                storage=storage,
                run_prefix=session.prefix,
                compression=cfg.get("storage", {}).get("compression", "snappy"),
                state_store=store,
                run_id=session.run_id,
                entity=entity,
                soft_delete_on_404=(config["load"].get("append") or {}).get("soft_delete_on_404", True),
                logger=logger,
                pool=pool,
            )
            full_cfg = cfg.get("full") or {}
            max_batches = full_cfg.get("max_batches_per_run")
            max_minutes = full_cfg.get("max_duration_minutes")
            max_duration_seconds = None if max_minutes is None else float(max_minutes) * 60.0
            pos, parts, processed, reason = fetch_full_batches(
                session,
                existing,
                part_spec,
                should_stop,
                max_batches=max_batches,
                max_duration_seconds=max_duration_seconds,
            )
            if not parts:
                store.finish_batch(
                    session.run_id,
                    entity,
                    "STOPPED",
                    total_records=0,
                    total_files=0,
                    total_bytes=0,
                )
                return session.build_result(pos, stopped=True, reason=reason)
            if existing:
                present = set(storage.list_keys(session.prefix)) if hasattr(storage, "list_keys") else None
                for part in parts:
                    key = part["object_key"]
                    if not (key in present if present is not None else storage.exists(key)):
                        raise ExtractValidationError(f"Missing part: {key}")
            count, deleted = write_success_manifest(
                storage, session.prefix, session.run_id, entity, parts, full=True
            )
            total_bytes = sum(int(part.get("file_size_bytes", 0) or 0) for part in parts)

        store.save_checkpoint(
            session.run_id, entity, "detail_fetch", "COMPLETED", chunk_index=pos,
            parquet_path=session.uri, start_date=session.day, end_date=session.day,
            extract_mode="full", source_type="api_full_export",
        )
        session.save_checkpoint("COMPLETED", pos)
        store.finish_batch(
            session.run_id,
            entity,
            "SUCCESS",
            total_records=count,
            total_files=len(parts),
            total_bytes=total_bytes,
            watermark_start=session.day,
            watermark_end=session.day,
        )
    except Exception as exc:
        store.finish_batch(session.run_id, entity, "FAILED", error_message=str(exc))
        raise

    return session.build_result(
        pos, stopped=pos < total, record_count=count, soft_deleted_count=deleted,
        processed=processed, reason=reason,
    )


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
    force=False,
    should_stop=lambda: False,
):
    log = logger or get_ingestion_logger("extract")
    extract_cfg = config["extract"]
    load_cfg = config.get("load") or {}
    append_cfg = load_cfg.get("append") or {}
    soft_delete_on_404 = bool(append_cfg.get("soft_delete_on_404", True))

    entity_cfg = extract_cfg["entities"][entity]
    storage_cfg = extract_cfg.get("storage") or {}
    compression = storage_cfg.get("compression", "snappy")

    normalized_run_date = (parse_utc_date(run_date_utc) or get_utc_today()).isoformat()
    prefix = build_run_prefix(entity, run_id)

    strategy = entity_cfg["strategy"]
    default_end = parse_utc_date(end_date_override) or parse_utc_date(normalized_run_date) or get_utc_today()
    ctx = ExtractContext(
        entity=entity,
        run_id=run_id,
        prefix=prefix,
        storage=storage,
        store=state_store,
        api_client=api_client,
        compression=compression,
        soft_delete_on_404=soft_delete_on_404,
        logger=log,
    )

    if strategy == "full":
        is_full = mode == "full"
        switched = None
        if is_full:
            switched = resolve_completed_full_state(
                entity, run_id, state_store, storage, resume_cps, force=force, strategy="full"
            )
            if switched is not None:
                is_full = False
                stored_wm = parse_utc_date(watermark_date)
                if stored_wm is None and state_store is not None:
                    stored_wm = state_store.get_watermark(entity)
                effective_wm = (
                    max(stored_wm, switched["index_date"])
                    if stored_wm is not None
                    else switched["index_date"]
                )
                log_event(
                    log,
                    "SWITCHED",
                    event="mode_switched",
                    entity=entity,
                    run_id=run_id,
                    mode="incremental",
                    reason="full_completed",
                    from_date=effective_wm.isoformat(),
                )
        result = extract_full_refresh(
            ctx, entity_cfg, window_end_date=default_end, full=is_full
        )
        if switched is not None:
            result["effective_mode"] = "incremental"
        return result
    if strategy == "incremental" and mode == "full":
        completed_full = resolve_completed_full_state(
            entity, run_id, state_store, storage, resume_cps, force=force
        )
        if completed_full is not None:
            stored_wm = parse_utc_date(watermark_date)
            if stored_wm is None and state_store is not None:
                stored_wm = state_store.get_watermark(entity)
            effective_wm = (
                max(stored_wm, completed_full["index_date"])
                if stored_wm is not None
                else completed_full["index_date"]
            )
            log_event(
                log,
                "SWITCHED",
                event="mode_switched",
                entity=entity,
                run_id=run_id,
                mode="incremental",
                reason="full_completed",
                from_date=effective_wm.isoformat(),
            )
            result = extract_incremental_changes(
                ctx=ctx,
                entity_cfg=entity_cfg,
                extract_cfg=extract_cfg,
                run_date_utc=normalized_run_date,
                watermark_date=effective_wm,
                start_date_override=start_date_override,
                end_date_override=end_date_override,
                resume_cps=resume_cps,
            )
            result["effective_mode"] = "incremental"
            pending_ids = completed_full["pending_full_ids"]
            if pending_ids:
                result["load_ids"] = list(dict.fromkeys([*pending_ids, run_id]))
            return result

        def fetch(item_id):
            return fetch_one_detail(api_client, entity_cfg["detail_endpoint"],
                                    item_id, entity_cfg.get("append_to_response"))

        workers = int(extract_cfg.get("api", {}).get("max_concurrency", 5))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            return extract_full_ids(
                entity, run_id, parse_utc_date(normalized_run_date), config, state_store,
                storage, fetch, log, pool=pool, force=force,
                should_stop=should_stop,
            )
    if strategy == "incremental":
        return extract_incremental_changes(
            ctx=ctx,
            entity_cfg=entity_cfg,
            extract_cfg=extract_cfg,
            run_date_utc=normalized_run_date,
            watermark_date=watermark_date,
            start_date_override=start_date_override,
            end_date_override=end_date_override,
            resume_cps=resume_cps,
        )
    raise ValueError(f"Chiến lược extract không được hỗ trợ cho {entity}: {strategy!r}")

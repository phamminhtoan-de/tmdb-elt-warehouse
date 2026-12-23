import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import io
import json
import logging
from time import monotonic

from psycopg2 import sql

from src.logger import get_ingestion_logger, log_event
from src.load.state_store import StateStore
from src.common.validators import (
    ParquetValidationError,
    load_validated_manifest,
    load_validated_parquet_table,
    validate_manifest_structure,
    validate_post_load_count,
)


def format_copy_cell_payload(value):
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


def format_copy_cell_timestamp(value):
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def append_to_target(cur, target_schema, target_table, rows, batch_size=500):
    copy_sql = sql.SQL(
        "COPY {schema}.{table} (id, payload, is_deleted, batch_id, extracted_at) "
        "FROM STDIN WITH (FORMAT CSV, NULL '')"
    ).format(
        schema=sql.Identifier(target_schema),
        table=sql.Identifier(target_table),
    )

    chunk_size = max(1, int(batch_size))
    inserted_total = 0
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    buffered_count = 0

    def flush():
        nonlocal inserted_total, buffered_count
        buf.seek(0)
        cur.copy_expert(copy_sql, buf)
        inserted_total += max(0, cur.rowcount)
        buf.seek(0)
        buf.truncate(0)
        buffered_count = 0

    for row in rows:
        row_id, payload, is_deleted, batch_id, extracted_at = row
        writer.writerow(
            [
                "" if row_id is None else int(row_id),
                format_copy_cell_payload(payload),
                "true" if bool(is_deleted) else "false",
                "" if batch_id is None else str(batch_id),
                format_copy_cell_timestamp(extracted_at),
            ]
        )
        buffered_count += 1
        if buffered_count >= chunk_size:
            flush()

    if buffered_count > 0:
        flush()

    return inserted_total


def count_loaded_batch_rows(cur, target_schema, target_table, batch_id):
    query = sql.SQL(
        "SELECT COUNT(*) FROM {schema}.{table} WHERE batch_id = %s"
    ).format(
        schema=sql.Identifier(target_schema),
        table=sql.Identifier(target_table),
    )
    cur.execute(query, (str(batch_id),))
    row = cur.fetchone()
    return int(row[0]) if row else 0


def parse_utc_timestamp(value):
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iterate_validated_part_chunks(table, batch_size=500, soft_delete_on_404=True):
    chunk_size = max(1, int(batch_size))
    for record_batch in table.to_batches(max_chunksize=chunk_size):
        chunk_rows = []
        for row in record_batch.to_pylist():
            is_deleted = bool(row["is_deleted"]) if row["is_deleted"] is not None else False
            if not soft_delete_on_404 and is_deleted:
                continue
            chunk_rows.append(
                (
                    int(row["id"]) if row["id"] is not None else None,
                    row["payload"],
                    is_deleted,
                    str(row["batch_id"]) if row["batch_id"] is not None else None,
                    parse_utc_timestamp(row["extracted_at"]) if row["extracted_at"] is not None else None,
                )
            )
        if chunk_rows:
            yield chunk_rows


def prepare_load_input(
    storage,
    parquet_path,
    manifest,
    allow_zero_records,
    entity,
    run_id,
):
    if manifest is None:
        return load_validated_manifest(
            storage,
            parquet_path,
            allow_zero_records=allow_zero_records,
            entity=entity,
            run_id=run_id,
        )
    return validate_manifest_structure(
        manifest,
        allow_zero_records=allow_zero_records,
        entity=entity,
        run_id=run_id,
        label=parquet_path,
    )


@dataclass(frozen=True)
class LoadSpec:
    entity: str
    run_id: str
    batch_id: str
    mode: str
    target_schema: str
    target_table: str
    parquet_path: str
    batch_size: int
    soft_delete_on_404: bool
    verify_post: bool
    allow_zero_records: bool
    replace: bool


def copy_manifest_parts(cur, storage, manifest, spec):
    if storage is None:
        raise ValueError("Thiếu MinioStorage để đọc dữ liệu từ MinIO")

    raw_rows_read = 0
    eligible_rows_loaded = 0

    for part in manifest["parts"]:
        object_key = part["object_key"]
        try:
            data = storage.get_bytes(object_key)
        except FileNotFoundError as exc:
            raise ParquetValidationError(f"Thiếu file part trên MinIO: {object_key}") from exc
        table, part_rows = load_validated_parquet_table(
            data,
            expected_count=part.get("record_count"),
            allow_zero_records=True,
            label=object_key,
        )
        del data
        raw_rows_read += part_rows

        if part_rows > 0:
            for chunk_rows in iterate_validated_part_chunks(
                table,
                batch_size=spec.batch_size,
                soft_delete_on_404=spec.soft_delete_on_404,
            ):
                eligible_rows_loaded += len(chunk_rows)
                append_to_target(
                    cur,
                    spec.target_schema,
                    spec.target_table,
                    chunk_rows,
                    batch_size=spec.batch_size,
                )
        del table

    manifest_total = int(manifest["total_records"])
    if raw_rows_read != manifest_total:
        raise ParquetValidationError(
            f"Tổng số dòng trong các part ({raw_rows_read}) không khớp manifest ({manifest_total}) tại {spec.parquet_path}"
        )
    if not spec.allow_zero_records and raw_rows_read == 0:
        raise ParquetValidationError(f"Dataset Parquet rỗng (0 dòng) tại {spec.parquet_path}")

    return eligible_rows_loaded


def delete_batch_rows(cur, target_schema, target_table, batch_id):
    query = sql.SQL("DELETE FROM {schema}.{table} WHERE batch_id = %s").format(
        schema=sql.Identifier(target_schema),
        table=sql.Identifier(target_table),
    )
    cur.execute(query, (str(batch_id),))
    return max(0, cur.rowcount)


def handle_load_failure(
    conn, store, target_schema, target_table, entity, batch_id, log, mark_failed=True
):
    log_event(log, "FAILED", entity=entity, run_id=batch_id, target=f"{target_schema}.{target_table}",
              phase="rollback", level=logging.ERROR, exc_info=True)
    try:
        conn.rollback()
    except Exception:
        log_event(log, "FAILED", event="rollback_failed", entity=entity, run_id=batch_id,
                  reason="rollback_failed", level=logging.ERROR, exc_info=True)
        return

    if not mark_failed:
        log_event(log, "RESTORED", entity=entity, run_id=batch_id, reason="replace_rolled_back",
                  level=logging.WARNING)
        return

    try:
        store.upsert_batch_status(batch_id, entity, "FAILED", records_loaded=0)
        conn.commit()
    except Exception:
        conn.rollback()
        log_event(log, "FAILED", entity=entity, run_id=batch_id, reason="status_update_failed",
                  level=logging.ERROR, exc_info=True)


def run_load_in_cursor(cur, store, storage, manifest, spec, synced_date, log):
    store.upsert_batch_status(spec.batch_id, spec.entity, "RUNNING", records_loaded=0, cur=cur)

    if spec.replace:
        deleted = delete_batch_rows(cur, spec.target_schema, spec.target_table, spec.batch_id)
        log_event(log, "RUNNING", entity=spec.entity, run_id=spec.run_id, mode=spec.mode,
                  phase="replace", batch_id=spec.batch_id, deleted=deleted,
                  target=f"{spec.target_schema}.{spec.target_table}")

    eligible_rows_loaded = copy_manifest_parts(cur, storage, manifest, spec)

    if spec.verify_post:
        actual_count = count_loaded_batch_rows(
            cur, spec.target_schema, spec.target_table, spec.batch_id
        )
        validate_post_load_count(
            actual_count=actual_count,
            expected_count=eligible_rows_loaded,
            target_schema=spec.target_schema,
            target_table=spec.target_table,
            batch_id=spec.batch_id,
        )

    store.upsert_batch_status(
        spec.batch_id,
        spec.entity,
        "SUCCESS",
        records_loaded=eligible_rows_loaded,
        cur=cur,
    )

    watermark_updated = synced_date is not None and store.update_watermark(
        spec.entity, synced_date, spec.batch_id, cur=cur
    )
    return eligible_rows_loaded, watermark_updated


def load_parquet_to_target(
    conn,
    entity,
    parquet_path,
    run_id,
    load_config,
    state_store=None,
    synced_date=None,
    logger=None,
    storage=None,
    manifest=None,
    allow_zero_records=True,
    replace=False,
):
    started = monotonic()
    log = logger or get_ingestion_logger("load")
    target_schema = load_config["target_schema"]
    metadata_schema = load_config["metadata_schema"]
    target_table = load_config["entities"][entity]["table"]

    append_cfg = load_config.get("append") or {}
    val_cfg = load_config.get("validation") or {}

    batch_size = int(append_cfg.get("batch_size", 500))
    soft_delete_on_404 = bool(append_cfg.get("soft_delete_on_404", True))
    verify_post = bool(val_cfg.get("verify_post_load_counts", True))

    batch_id = str(run_id)
    manifest = prepare_load_input(
        storage=storage,
        parquet_path=parquet_path,
        manifest=manifest,
        allow_zero_records=allow_zero_records,
        entity=entity,
        run_id=run_id,
    )

    store = state_store or StateStore(conn, metadata_schema=metadata_schema)
    mode = manifest.get("mode", "incremental")
    spec = LoadSpec(
        entity=entity,
        run_id=run_id,
        batch_id=batch_id,
        mode=mode,
        target_schema=target_schema,
        target_table=target_table,
        parquet_path=parquet_path,
        batch_size=batch_size,
        soft_delete_on_404=soft_delete_on_404,
        verify_post=verify_post,
        allow_zero_records=allow_zero_records,
        replace=replace,
    )
    log_event(log, "STARTED", entity=entity, run_id=run_id, mode=mode, target=f"{target_schema}.{target_table}")
    prior_success = False

    try:
        with conn.cursor() as cur:
            existing = store.lock_batch_for_load(batch_id, entity, cur=cur)
            prior_success = existing["status"] == "SUCCESS"
            if prior_success and not replace:
                conn.commit()
                log_event(log, "SKIPPED", entity=entity, run_id=run_id, mode=mode,
                          batch_id=batch_id, reason="already_loaded")
                return {
                    "records_loaded": 0,
                    "skipped": True,
                    "watermark_updated": False,
                    "batch_id": batch_id,
                }

            eligible_rows_loaded, watermark_updated = run_load_in_cursor(
                cur, store, storage, manifest, spec, synced_date, log
            )

        conn.commit()
        log_event(log, "COMPLETED", entity=entity, run_id=run_id, mode=mode,
                  target=f"{target_schema}.{target_table}", batch_id=batch_id,
                  rows_loaded=eligible_rows_loaded, duration_s=round(monotonic() - started, 3),
                  synced_date=synced_date, watermark_updated=watermark_updated)
        return {
            "records_loaded": eligible_rows_loaded,
            "watermark_updated": watermark_updated,
            "skipped": False,
            "batch_id": batch_id,
        }
    except Exception:
        handle_load_failure(
            conn,
            store,
            target_schema,
            target_table,
            entity,
            batch_id,
            log,
            mark_failed=not (replace and prior_success),
        )
        raise

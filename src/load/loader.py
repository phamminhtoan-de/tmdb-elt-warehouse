import csv
from datetime import datetime, timezone
import io
import json

from psycopg2 import sql

from src.logger import get_ingestion_logger
from src.load.state_store import StateStore
from src.common.validators import (
    ParquetValidationError,
    read_and_validate_manifest,
    read_and_validate_parquet_bytes,
    validate_manifest_structure,
    validate_post_load_count,
)


def format_copy_cell_payload(value):
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


def format_copy_cell_ts(value):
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
                format_copy_cell_ts(extracted_at),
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


def parse_utc_ts(value):
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iter_validated_part_chunks(table, batch_size=500, soft_delete_on_404=True):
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
                    parse_utc_ts(row["extracted_at"]) if row["extracted_at"] is not None else None,
                )
            )
        if chunk_rows:
            yield chunk_rows


def prepare_load_input(
    rows_override,
    soft_delete_on_404,
    storage,
    parquet_path,
    manifest,
    allow_zero_records,
    entity,
    run_id,
):
    if rows_override is not None:
        filtered_override = (
            list(rows_override)
            if soft_delete_on_404
            else [row for row in rows_override if not row[2]]
        )
        batch_id = str(filtered_override[0][3] if filtered_override and filtered_override[0][3] else run_id)
        return batch_id, None, filtered_override

    if manifest is None:
        validated_manifest = read_and_validate_manifest(
            storage,
            parquet_path,
            allow_zero_records=allow_zero_records,
            entity=entity,
            run_id=run_id,
        )
    else:
        validated_manifest = validate_manifest_structure(
            manifest,
            allow_zero_records=allow_zero_records,
            entity=entity,
            run_id=run_id,
            label=parquet_path,
        )
    return str(run_id), validated_manifest, None


def copy_manifest_parts(
    cur,
    storage,
    manifest,
    parquet_path,
    target_schema,
    target_table,
    batch_size,
    soft_delete_on_404,
    allow_zero_records,
):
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
        table, part_rows = read_and_validate_parquet_bytes(
            data,
            expected_count=part.get("record_count"),
            allow_zero_records=True,
            label=object_key,
        )
        del data
        raw_rows_read += part_rows

        if part_rows > 0:
            for chunk_rows in iter_validated_part_chunks(
                table,
                batch_size=batch_size,
                soft_delete_on_404=soft_delete_on_404,
            ):
                eligible_rows_loaded += len(chunk_rows)
                append_to_target(
                    cur,
                    target_schema,
                    target_table,
                    chunk_rows,
                    batch_size=batch_size,
                )
        del table

    manifest_total = int(manifest["total_records"])
    if raw_rows_read != manifest_total:
        raise ParquetValidationError(
            f"Tổng số dòng trong các part ({raw_rows_read}) không khớp manifest ({manifest_total}) tại {parquet_path}"
        )
    if not allow_zero_records and raw_rows_read == 0:
        raise ParquetValidationError(f"Dataset Parquet rỗng (0 dòng) tại {parquet_path}")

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
    log.exception(
        "Lỗi trong transaction load %s.%s (batch_id=%s), tiến hành rollback và giữ nguyên Watermark",
        target_schema,
        target_table,
        batch_id,
    )
    try:
        conn.rollback()
    except Exception:
        log.exception(
            "Không thể rollback transaction load %s.%s (batch_id=%s)",
            target_schema,
            target_table,
            batch_id,
        )
        return

    if not mark_failed:
        log.warning(
            "Replace %s (batch_id=%s) thất bại, rollback đã khôi phục dữ liệu cũ nên giữ trạng thái SUCCESS",
            entity,
            batch_id,
        )
        return

    try:
        store.upsert_batch_status(batch_id, entity, "FAILED", records_loaded=0)
        conn.commit()
    except Exception:
        conn.rollback()
        log.exception(
            "Không ghi được trạng thái FAILED cho %s (batch_id=%s)",
            entity,
            batch_id,
        )


def load_parquet_to_target(
    conn,
    entity,
    parquet_path,
    run_id,
    load_config,
    state_store=None,
    synced_date=None,
    logger=None,
    rows_override=None,
    storage=None,
    manifest=None,
    allow_zero_records=True,
    replace=False,
):
    log = logger or get_ingestion_logger("load")
    target_schema = load_config["target_schema"]
    metadata_schema = load_config["metadata_schema"]
    target_table = load_config["entities"][entity]["table"]

    append_cfg = load_config.get("append") or load_config.get("upsert") or {}
    val_cfg = load_config.get("validation") or {}

    batch_size = int(append_cfg.get("batch_size", 500))
    soft_delete_on_404 = bool(append_cfg.get("soft_delete_on_404", True))
    verify_post = bool(val_cfg.get("verify_post_load_counts", True))

    batch_id, manifest, filtered_override = prepare_load_input(
        rows_override=rows_override,
        soft_delete_on_404=soft_delete_on_404,
        storage=storage,
        parquet_path=parquet_path,
        manifest=manifest,
        allow_zero_records=allow_zero_records,
        entity=entity,
        run_id=run_id,
    )

    store = state_store or StateStore(conn, metadata_schema=metadata_schema)
    prior_success = False

    try:
        with conn.cursor() as cur:
            existing = store.lock_batch_for_load(batch_id, entity, cur=cur)
            prior_success = existing["status"] == "SUCCESS"
            if prior_success and not replace:
                conn.commit()
                log.info(
                    "Batch %s cho %s đã SUCCESS trước đó, bỏ qua không nạp trùng",
                    batch_id,
                    entity,
                )
                return {
                    "records_loaded": 0,
                    "skipped": True,
                    "watermark_updated": False,
                    "batch_id": batch_id,
                }

            store.upsert_batch_status(batch_id, entity, "RUNNING", records_loaded=0, cur=cur)

            if replace:
                deleted = delete_batch_rows(cur, target_schema, target_table, batch_id)
                log.info(
                    "Replace batch %s cho %s: đã xoá %d dòng cũ trong %s.%s trước khi nạp lại",
                    batch_id,
                    entity,
                    deleted,
                    target_schema,
                    target_table,
                )

            if rows_override is not None:
                eligible_rows_loaded = len(filtered_override)
                if filtered_override:
                    append_to_target(
                        cur,
                        target_schema,
                        target_table,
                        filtered_override,
                        batch_size=batch_size,
                    )
            else:
                eligible_rows_loaded = copy_manifest_parts(
                    cur=cur,
                    storage=storage,
                    manifest=manifest,
                    parquet_path=parquet_path,
                    target_schema=target_schema,
                    target_table=target_table,
                    batch_size=batch_size,
                    soft_delete_on_404=soft_delete_on_404,
                    allow_zero_records=allow_zero_records,
                )

            if verify_post:
                actual_count = count_loaded_batch_rows(
                    cur, target_schema, target_table, batch_id
                )
                validate_post_load_count(
                    actual_count=actual_count,
                    expected_count=eligible_rows_loaded,
                    target_schema=target_schema,
                    target_table=target_table,
                    batch_id=batch_id,
                )

            store.upsert_batch_status(
                batch_id,
                entity,
                "SUCCESS",
                records_loaded=eligible_rows_loaded,
                cur=cur,
            )

            watermark_updated = synced_date is not None and store.update_watermark(
                entity, synced_date, batch_id, cur=cur
            )

        conn.commit()
        log.info(
            "Đã nạp %d dòng vào %s.%s (batch_id=%s, watermark_updated=%s)",
            eligible_rows_loaded,
            target_schema,
            target_table,
            batch_id,
            watermark_updated,
        )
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

import csv
from datetime import datetime, timezone
import io
import json

from psycopg2 import sql

from src.logger import get_ingestion_logger
from src.parquet_writer import read_parquet_bytes
from src.storage import parse_s3_uri
from src.store import StateStore
from src.validators import validate_post_load_count


def _format_copy_cell_payload(value):
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


def _format_copy_cell_ts(value):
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

    for row in rows:
        row_id, payload, is_deleted, batch_id, extracted_at = row
        writer.writerow(
            [
                "" if row_id is None else int(row_id),
                _format_copy_cell_payload(payload),
                "true" if bool(is_deleted) else "false",
                "" if batch_id is None else str(batch_id),
                _format_copy_cell_ts(extracted_at),
            ]
        )
        buffered_count += 1
        if buffered_count >= chunk_size:
            buf.seek(0)
            cur.copy_expert(copy_sql, buf)
            inserted_total += max(0, cur.rowcount)
            buf.seek(0)
            buf.truncate(0)
            buffered_count = 0

    if buffered_count > 0:
        buf.seek(0)
        cur.copy_expert(copy_sql, buf)
        inserted_total += max(0, cur.rowcount)

    return inserted_total


def _count_loaded_batch_rows(cur, target_schema, target_table, batch_id):
    query = sql.SQL(
        "SELECT COUNT(*) FROM {schema}.{table} WHERE batch_id = %s"
    ).format(
        schema=sql.Identifier(target_schema),
        table=sql.Identifier(target_table),
    )
    cur.execute(query, (str(batch_id),))
    row = cur.fetchone()
    return int(row[0]) if row else 0


def _parse_utc_ts(value):
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _read_manifest(storage, run_uri):
    if storage is None:
        raise ValueError("Thiếu MinioStorage để đọc dữ liệu từ MinIO")
    bucket, prefix = parse_s3_uri(run_uri)
    if bucket != storage.bucket:
        raise ValueError(f"Bucket không khớp tại {run_uri}: nhận {bucket}, cần {storage.bucket}")
    normalized_prefix = prefix if not prefix or prefix.endswith("/") else f"{prefix}/"
    return storage.get_json(f"{normalized_prefix}_SUCCESS")


def _iter_manifest_parts(storage, manifest, soft_delete_on_404=True):
    parts = manifest.get("parts") or []
    for part in parts:
        data = storage.get_bytes(part["object_key"])
        table = read_parquet_bytes(data)
        if table.num_rows == 0:
            continue
        part_rows = []
        for row in table.to_pylist():
            is_deleted = bool(row["is_deleted"]) if row["is_deleted"] is not None else False
            if not soft_delete_on_404 and is_deleted:
                continue
            part_rows.append(
                (
                    int(row["id"]) if row["id"] is not None else None,
                    row["payload"],
                    is_deleted,
                    str(row["batch_id"]) if row["batch_id"] is not None else None,
                    _parse_utc_ts(row["extracted_at"]) if row["extracted_at"] is not None else None,
                )
            )
        if part_rows:
            yield part_rows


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

    if rows_override is not None:
        filtered_override = (
            list(rows_override)
            if soft_delete_on_404
            else [row for row in rows_override if not row[2]]
        )
        batch_id = str(filtered_override[0][3] if filtered_override and filtered_override[0][3] else run_id)
        manifest = None
    else:
        manifest = _read_manifest(storage, parquet_path)
        batch_id = str(manifest.get("run_id") or run_id)
        filtered_override = None

    store = state_store or StateStore(conn, metadata_schema=metadata_schema)

    try:
        with conn.cursor() as cur:
            existing = store.lock_batch_for_load(batch_id, entity, cur=cur)
            if existing["status"] == "SUCCESS":
                conn.commit()
                log.info(
                    "Batch %s cho %s đã SUCCESS trước đó, bỏ qua không nạp trùng",
                    batch_id,
                    entity,
                )
                return {
                    "records_loaded": 0,
                    "skipped": True,
                    "batch_id": batch_id,
                }

            store.upsert_batch_status(batch_id, entity, "RUNNING", records_loaded=0, cur=cur)

            part_iter = (
                ([filtered_override] if filtered_override else [])
                if rows_override is not None
                else _iter_manifest_parts(storage, manifest, soft_delete_on_404=soft_delete_on_404)
            )

            total_rows = 0
            for part_rows in part_iter:
                if not part_rows:
                    continue
                total_rows += len(part_rows)
                append_to_target(
                    cur,
                    target_schema,
                    target_table,
                    part_rows,
                    batch_size=batch_size,
                )

            if verify_post:
                actual_count = _count_loaded_batch_rows(
                    cur, target_schema, target_table, batch_id
                )
                validate_post_load_count(
                    actual_count=actual_count,
                    expected_count=total_rows,
                    target_schema=target_schema,
                    target_table=target_table,
                    batch_id=batch_id,
                )

            store.upsert_batch_status(
                batch_id,
                entity,
                "SUCCESS",
                records_loaded=total_rows,
                cur=cur,
            )

            if synced_date is not None:
                store.update_watermark(entity, synced_date, batch_id, cur=cur)

        conn.commit()
        log.info(
            "Đã Blind Append %d dòng vào %s.%s và chốt SUCCESS + Watermark (batch_id=%s)",
            total_rows,
            target_schema,
            target_table,
            batch_id,
        )
        return {
            "records_loaded": total_rows,
            "skipped": False,
            "batch_id": batch_id,
        }
    except Exception:
        log.exception(
            "Lỗi trong transaction load %s.%s (batch_id=%s), tiến hành rollback và giữ nguyên Watermark",
            target_schema,
            target_table,
            batch_id,
        )
        rollback_ok = False
        try:
            conn.rollback()
            rollback_ok = True
        except Exception:
            log.exception(
                "Không thể rollback transaction load %s.%s (batch_id=%s)",
                target_schema,
                target_table,
                batch_id,
            )
        if rollback_ok:
            try:
                store.upsert_batch_status(batch_id, entity, "FAILED", records_loaded=0)
                conn.commit()
            except Exception:
                conn.rollbak()
                log.exception(
                    "Không ghi được trạng thái FAILED cho %s (batch_id=%s)",
                    entity,
                    batch_id,
                )
        raise

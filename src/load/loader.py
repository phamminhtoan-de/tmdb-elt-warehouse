from datetime import datetime, timezone

from psycopg2 import sql
from psycopg2.extras import execute_values

from src.logger import get_ingestion_logger
from src.parquet_writer import read_parquet_bytes
from src.storage import parse_s3_uri
from src.store import StateStore
from src.validators import validate_post_load_count


def append_to_target(cur, target_schema, target_table, rows, batch_size=500):
    query = sql.SQL(
        """
        INSERT INTO {schema}.{table} (
            id,
            payload,
            is_deleted,
            batch_id,
            extracted_at,
            loaded_at
        )
        VALUES %s
        """
    ).format(
        schema=sql.Identifier(target_schema),
        table=sql.Identifier(target_table),
    )

    chunk_size = max(1, int(batch_size))
    inserted_total = 0
    for offset in range(0, len(rows), chunk_size):
        chunk = rows[offset : offset + chunk_size]
        execute_values(
            cur,
            query,
            chunk,
            template="(%s, %s::jsonb, %s, %s, %s, NOW())",
            page_size=len(chunk),
        )
        inserted_total += max(0, cur.rowcount)
    return inserted_total


def _parse_utc_ts(value):
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _read_manifest_rows(storage, run_uri):
    if storage is None:
        raise ValueError("Thiếu MinioStorage để đọc dữ liệu từ MinIO")
    bucket, prefix = parse_s3_uri(run_uri)
    if bucket != storage.bucket:
        raise ValueError(f"Bucket không khớp tại {run_uri}: nhận {bucket}, cần {storage.bucket}")
    normalized_prefix = prefix if not prefix or prefix.endswith("/") else f"{prefix}/"
    manifest = storage.get_json(f"{normalized_prefix}_SUCCESS")
    parts = manifest.get("parts") or []
    if not parts:
        return []

    rows = []
    for part in parts:
        data = storage.get_bytes(part["object_key"])
        table = read_parquet_bytes(data)
        if table.num_rows == 0:
            continue
        for row in table.to_pylist():
            rows.append(
                (
                    int(row["id"]) if row["id"] is not None else None,
                    row["payload"],
                    bool(row["is_deleted"]) if row["is_deleted"] is not None else False,
                    str(row["batch_id"]) if row["batch_id"] is not None else None,
                    _parse_utc_ts(row["extracted_at"]) if row["extracted_at"] is not None else None,
                )
            )
    return rows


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

    rows = rows_override if rows_override is not None else _read_manifest_rows(storage, parquet_path)
    if not soft_delete_on_404:
        rows = [row for row in rows if not row[2]]

    batch_id = str(rows[0][3] if rows and rows[0][3] else run_id)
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

            inserted_count = 0
            if rows:
                inserted_count = append_to_target(
                    cur,
                    target_schema,
                    target_table,
                    rows,
                    batch_size=batch_size,
                )

            if verify_post:
                validate_post_load_count(
                    actual_count=inserted_count,
                    expected_count=len(rows),
                    target_schema=target_schema,
                    target_table=target_table,
                    batch_id=batch_id,
                )

            store.upsert_batch_status(
                batch_id,
                entity,
                "SUCCESS",
                records_loaded=len(rows),
                cur=cur,
            )

            if synced_date is not None:
                store.update_watermark(entity, synced_date, batch_id, cur=cur)

        conn.commit()
        log.info(
            "Đã Blind Append %d dòng vào %s.%s và chốt SUCCESS + Watermark (batch_id=%s)",
            len(rows),
            target_schema,
            target_table,
            batch_id,
        )
        return {
            "records_loaded": len(rows),
            "skipped": False,
            "batch_id": batch_id,
        }
    except Exception:
        conn.rollback()
        try:
            store.upsert_batch_status(batch_id, entity, "FAILED", records_loaded=0)
        except Exception:
            pass
        log.exception(
            "Lỗi trong transaction load %s.%s (batch_id=%s), đã rollback và giữ nguyên Watermark",
            target_schema,
            target_table,
            batch_id,
        )
        raise

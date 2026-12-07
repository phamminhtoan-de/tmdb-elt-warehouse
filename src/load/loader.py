from datetime import datetime, timezone

from psycopg2 import sql
from psycopg2.extras import execute_values
import pyarrow.parquet as pq

from src.monitoring.logger import get_load_logger
from src.validation.validators import (
    validate_post_load,
    validate_pre_load,
)


def create_staging_table(cur, staging_table):
    query = sql.SQL(
        """
        CREATE TEMP TABLE {stg} (
            id BIGINT,
            payload JSONB,
            is_deleted BOOLEAN,
            batch_id TEXT,
            extracted_at TIMESTAMPTZ
        ) ON COMMIT DROP
        """
    ).format(stg=sql.Identifier(staging_table))
    cur.execute(query)


def insert_into_staging(cur, staging_table, rows, batch_size=500):
    query = sql.SQL(
        """
        INSERT INTO {stg} (
            id,
            payload,
            is_deleted,
            batch_id,
            extracted_at
        )
        VALUES %s
        """
    ).format(stg=sql.Identifier(staging_table))

    execute_values(
        cur,
        query,
        rows,
        template="(%s, %s::jsonb, %s, %s, %s)",
        page_size=int(batch_size),
    )


def merge_staging_to_target(
    cur,
    staging_table,
    target_schema,
    target_table,
    preserve_payload_on_soft_delete=True,
):
    stg = sql.Identifier(staging_table)
    schema_id = sql.Identifier(target_schema)
    table_id = sql.Identifier(target_table)

    if preserve_payload_on_soft_delete:
        payload_expr = sql.SQL(
            """
            CASE
                WHEN EXCLUDED.is_deleted THEN COALESCE({schema}.{table}.payload, EXCLUDED.payload)
                ELSE EXCLUDED.payload
            END
            """
        ).format(schema=schema_id, table=table_id)
    else:
        payload_expr = sql.SQL("EXCLUDED.payload")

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
        SELECT
            id,
            payload,
            is_deleted,
            batch_id,
            extracted_at,
            NOW()
        FROM {stg}
        ON CONFLICT (id) DO UPDATE SET
            payload = {payload_expr},
            is_deleted = EXCLUDED.is_deleted,
            batch_id = EXCLUDED.batch_id,
            extracted_at = EXCLUDED.extracted_at,
            loaded_at = NOW()
        """
    ).format(
        schema=schema_id,
        table=table_id,
        stg=stg,
        payload_expr=payload_expr,
    )
    cur.execute(query)


def _parse_utc_ts(value):
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _read_parquet_rows(parquet_path):
    table = pq.read_table(parquet_path)
    if table.num_rows == 0:
        return []
    rows = []
    for row in table.to_pylist():
        rows.append(
            (
                int(row["id"]) if row["id"] is not None else None,
                row["payload"],
                bool(row["is_deleted"]) if row["is_deleted"] is not None else None,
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
    logger=None,
    rows_override=None,
):
    log = logger or get_load_logger()
    target_schema = load_config["target_schema"]
    entity_cfg = load_config["entities"][entity]
    target_table = entity_cfg["table"]

    staging_cfg = load_config.get("staging") or {}
    upsert_cfg = load_config.get("upsert") or {}
    val_cfg = load_config.get("validation") or {}

    temp_prefix = staging_cfg.get("temp_prefix", "tmp_stg_")
    staging_table = f"{temp_prefix}{target_table}"
    batch_size = int(upsert_cfg.get("batch_size", 500))
    soft_delete_on_404 = bool(upsert_cfg.get("soft_delete_on_404", True))
    preserve_payload = bool(upsert_cfg.get("preserve_payload_on_soft_delete", True))

    check_dup = bool(val_cfg.get("check_duplicate_pk", True))
    check_null = bool(val_cfg.get("check_required_not_null", True))
    verify_post = bool(val_cfg.get("verify_post_load_counts", True))

    rows = rows_override if rows_override is not None else _read_parquet_rows(parquet_path)
    if not soft_delete_on_404:
        rows = [row for row in rows if not row[2]]
    if not rows:
        log.info("Entity %s: 0 dòng cần nạp, bỏ qua upsert", entity)
        return 0

    batch_id = rows[0][3] or run_id

    try:
        with conn.cursor() as cur:
            create_staging_table(cur, staging_table)
            insert_into_staging(cur, staging_table, rows, batch_size=batch_size)

            if check_dup or check_null:
                validate_pre_load(
                    cur,
                    staging_table,
                    check_duplicate_pk=check_dup,
                    check_required_not_null=check_null,
                )

            merge_staging_to_target(
                cur,
                staging_table,
                target_schema,
                target_table,
                preserve_payload_on_soft_delete=preserve_payload,
            )

            if verify_post:
                validate_post_load(
                    cur,
                    staging_table,
                    target_schema,
                    target_table,
                    batch_id=batch_id,
                )

        conn.commit()
        log.info(
            "Đã nạp idempotent %d dòng vào %s.%s (batch_id=%s)",
            len(rows),
            target_schema,
            target_table,
            batch_id,
        )
        return len(rows)
    except Exception:
        conn.rollback()
        log.exception("Lỗi trong transaction load %s.%s, đã rollback", target_schema, target_table)
        raise

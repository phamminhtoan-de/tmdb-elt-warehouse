import logging
import hashlib
from pathlib import Path
import random
import re
import time

import psycopg2
from psycopg2 import extensions as pg_extensions
from psycopg2 import sql

from src.config.settings import (
    DB_HOST,
    DB_NAME,
    DB_PASSWORD,
    DB_PORT,
    DB_USER,
    SQL_INIT_PATH,
)
from src.logger import get_ingestion_logger, log_event

RETRYABLE_DB_ERRORS = (
    psycopg2.OperationalError,
    psycopg2.InterfaceError,
    TimeoutError,
)


def compute_backoff_delay(attempt, base_delay=1.0, max_delay=15.0, jitter=True):
    delay = min(float(max_delay), float(base_delay) * (2 ** attempt))
    if jitter:
        return random.uniform(delay * 0.5, delay)
    return delay


def parse_retry_config(retry_config):
    cfg = retry_config or {}
    return (
        int(cfg.get("max_retries", 3)),
        float(cfg.get("base_delay_seconds", 1.0)),
        float(cfg.get("max_delay_seconds", 15.0)),
        bool(cfg.get("jitter", True)),
    )


def run_with_database_retry(fn, retry_config, logger):
    max_retries, base_delay, max_delay, jitter = parse_retry_config(retry_config)
    log = logger or get_ingestion_logger("load")

    for attempt in range(max_retries + 1):
        try:
            result = fn()
        except RETRYABLE_DB_ERRORS as exc:
            if attempt >= max_retries:
                log_event(log, "FAILED", stage="DATABASE", phase="connect", reason="retry_exhausted",
                          level=logging.ERROR, exc_info=True)
                raise
            sleep_sec = compute_backoff_delay(attempt, base_delay, max_delay, jitter)
            log_event(log, "RETRYING", stage="DATABASE", phase="connect", attempt=attempt + 1,
                      event="retry_scheduled", level=logging.WARNING, max_retries=max_retries,
                      wait_s=sleep_sec, error_type=type(exc).__name__, error_message=str(exc))
            time.sleep(sleep_sec)
        else:
            if attempt:
                log_event(log, "RECOVERED", stage="DATABASE", phase="connect", retries=attempt)
            return result


def get_connection(retry_config=None, logger=None):
    required = {
        "DB_HOST": DB_HOST,
        "DB_PORT": DB_PORT,
        "DB_NAME": DB_NAME,
        "DB_USER": DB_USER,
        "DB_PASSWORD": DB_PASSWORD,
    }
    missing = [key for key, value in required.items() if not value]
    if missing:
        raise ValueError(f"Thiếu cấu hình database trong .env: {', '.join(missing)}")

    port = int(DB_PORT)

    def connect():
        return psycopg2.connect(
            host=DB_HOST,
            port=port,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            options="-c timezone=UTC",
        )

    return run_with_database_retry(connect, retry_config=retry_config, logger=logger)


def validate_identifier(name):
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Tên schema không hợp lệ: {name!r}")
    return name


def seed_legacy_bronze_batches(
    conn,
    target_schema="bronze",
    metadata_schema="metadata",
    entities=("movie_genres", "movies", "tv", "people"),
):
    target_schema = validate_identifier(target_schema)
    metadata_schema = validate_identifier(metadata_schema)
    with conn.cursor() as cur:
        for entity in entities:
            entity_name = validate_identifier(entity)
            cur.execute(
                "SELECT to_regclass(%s)",
                (f'"{target_schema}"."{entity_name}"',),
            )
            if cur.fetchone()[0] is None:
                continue

            model_name = f"bronze_{entity_name}"
            cur.execute(
                sql.SQL(
                    """
                    INSERT INTO {metadata}.batch_log (
                        batch_id,
                        run_id,
                        source_name,
                        entity_name,
                        source_type,
                        extract_mode,
                        status,
                        total_records,
                        started_at,
                        finished_at
                    )
                    SELECT
                        %s || ':' || b.batch_id,
                        b.batch_id,
                        'tmdb',
                        %s,
                        'legacy_bronze',
                        'incremental',
                        'SUCCESS',
                        COUNT(*),
                        COALESCE(MIN(b.extracted_at), NOW()),
                        COALESCE(MAX(b.loaded_at), NOW())
                    FROM {bronze}.{table} AS b
                    WHERE b.batch_id IS NOT NULL
                    GROUP BY b.batch_id
                    ON CONFLICT (batch_id) DO NOTHING
                    """
                ).format(
                    metadata=sql.Identifier(metadata_schema),
                    bronze=sql.Identifier(target_schema),
                    table=sql.Identifier(entity_name),
                ),
                (entity_name, entity_name),
            )
            cur.execute(
                sql.SQL(
                    """
                    INSERT INTO {metadata}.transform_log (
                        batch_id,
                        model_name,
                        source_layer,
                        target_layer,
                        source_loaded_at,
                        input_records,
                        output_records,
                        inserted_records,
                        updated_records,
                        rejected_records,
                        status,
                        started_at,
                        finished_at
                    )
                    SELECT
                        %s || ':' || b.batch_id,
                        %s,
                        'raw',
                        'bronze',
                        MAX(b.loaded_at),
                        COUNT(*),
                        COUNT(*),
                        COUNT(*),
                        0,
                        0,
                        'SUCCESS',
                        COALESCE(MIN(b.loaded_at), NOW()),
                        COALESCE(MAX(b.loaded_at), NOW())
                    FROM {bronze}.{table} AS b
                    WHERE b.batch_id IS NOT NULL
                    GROUP BY b.batch_id
                    ON CONFLICT (batch_id, model_name, target_layer) DO NOTHING
                    """
                ).format(
                    metadata=sql.Identifier(metadata_schema),
                    bronze=sql.Identifier(target_schema),
                    table=sql.Identifier(entity_name),
                ),
                (entity_name, model_name),
            )


def migrate_silver_ledgers(cur, metadata, archive):
    for entity in ("movies", "tv"):
        for suffix in ("latest", "daily_dedup"):
            model = f"int_{entity}_{suffix}"
            ledger = f"{model}_batches"
            cur.execute("SELECT to_regclass(%s)", (f"silver_int.{ledger}",))
            if cur.fetchone()[0] is None:
                continue
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(archive))
            cur.execute(sql.SQL("ALTER TABLE silver_int.{} SET SCHEMA {}").format(
                sql.Identifier(ledger), archive
            ))
            cur.execute(sql.SQL("""
                INSERT INTO {metadata}.transform_log (
                    batch_id, model_name, source_layer, target_layer, source_loaded_at,
                    status, started_at, finished_at
                )
                SELECT %s || ':' || batch_id, %s, 'silver_stg', 'silver_int', loaded_at,
                       'SUCCESS', loaded_at, loaded_at
                FROM {archive}.{ledger}
            """).format(metadata=metadata, archive=archive, ledger=sql.Identifier(ledger)),
                        (entity, model))


def initialize_warehouse_schemas(
    conn,
    sql_path=SQL_INIT_PATH,
    target_schema="bronze",
    metadata_schema="metadata",
    bucket_name="tmdb-raw",
):
    target_schema = validate_identifier(target_schema)
    metadata_schema = validate_identifier(metadata_schema)
    ddl_sql = Path(sql_path).read_text(encoding="utf-8")

    metadata = sql.Identifier(metadata_schema)
    archive = sql.Identifier(f"{metadata_schema}_legacy")
    query = sql.SQL(ddl_sql).format(metadata=metadata, bronze=sql.Identifier(target_schema))

    with conn:
        with conn.cursor() as cur:
            # Serialize concurrent init tasks before checking which schema exists.
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"init:{metadata_schema}",))
            cur.execute("""
                SELECT relname FROM pg_class
                WHERE relnamespace = to_regnamespace(quote_ident(%s))
                  AND relname IN ('batch_log', 'pipeline_watermarks', 'pipeline_checkpoints',
                                  'extract_batches', 'ingestion_batches')
            """, (metadata_schema,))
            tables = {row[0] for row in cur.fetchall()}
            legacy = tables - {"batch_log"}
            if legacy and len(legacy) != 4:
                raise RuntimeError(f"Thiếu bảng metadata cũ, dừng migration: {sorted(legacy)}")
            cur.execute(query)
            if legacy:
                cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(archive))
                migration = Path(sql_path).with_name("002_migrate_legacy_metadata.sql")
                cur.execute(sql.SQL(migration.read_text(encoding="utf-8")).format(
                    metadata=metadata, archive=archive, bucket=sql.Literal(bucket_name)
                ))
            if legacy or "batch_log" not in tables:
                seed_legacy_bronze_batches(conn, target_schema, metadata_schema)
            if metadata_schema == "metadata" and target_schema == "bronze":
                migrate_silver_ledgers(cur, metadata, archive)


def compute_entity_lock_key(pipeline_name, entity):
    raw = f"{str(pipeline_name).strip()}:{str(entity).strip()}".encode("utf-8")
    digest = hashlib.sha256(raw).digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


def is_connection_closed(conn):
    return conn is None or getattr(conn, "closed", 0) != 0


def reset_failed_transaction(conn):
    if conn.info.transaction_status == pg_extensions.TRANSACTION_STATUS_INERROR:
        conn.rollback()


def is_connection_alive(conn):
    if is_connection_closed(conn):
        return False
    try:
        reset_failed_transaction(conn)
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
        conn.commit()
        return True
    except RETRYABLE_DB_ERRORS:
        return False


def execute_advisory_lock(conn, fn_name, pipeline_name, entity):
    lock_key = compute_entity_lock_key(pipeline_name, entity)
    query = sql.SQL("SELECT {fn}(%s)").format(fn=sql.Identifier(fn_name))
    reset_failed_transaction(conn)
    with conn.cursor() as cur:
        cur.execute(query, (lock_key,))
        row = cur.fetchone()
    conn.commit()
    return bool(row and row[0])


def try_acquire_entity_lock(conn, pipeline_name, entity):
    return execute_advisory_lock(conn, "pg_try_advisory_lock", pipeline_name, entity)


def wait_for_entity_lock(conn, pipeline_name, entity, timeout_seconds):
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")
    key = compute_entity_lock_key(pipeline_name, entity)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SET LOCAL lock_timeout = %s", (max(1, int(timeout_seconds * 1000)),))
                cur.execute("SELECT pg_advisory_lock(%s)", (key,))
    except psycopg2.errors.LockNotAvailable:
        return False
    return True


def release_entity_lock(conn, pipeline_name, entity):
    if is_connection_closed(conn):
        return False
    try:
        return execute_advisory_lock(conn, "pg_advisory_unlock", pipeline_name, entity)
    except RETRYABLE_DB_ERRORS:
        return False

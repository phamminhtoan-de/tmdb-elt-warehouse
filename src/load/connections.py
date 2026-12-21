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
from src.logger import get_ingestion_logger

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


def run_with_db_retry(fn, retry_config=None, logger=None):
    max_retries, base_delay, max_delay, jitter = parse_retry_config(retry_config)
    log = logger or get_ingestion_logger("load")

    for attempt in range(max_retries + 1):
        try:
            return fn()
        except RETRYABLE_DB_ERRORS as exc:
            if attempt >= max_retries:
                log.error("Hết số lần retry database (%d/%d): %s", attempt, max_retries, exc)
                raise
            sleep_sec = compute_backoff_delay(attempt, base_delay, max_delay, jitter)
            log.warning(
                "Lỗi kết nối database tạm thời (lần %d/%d), thử lại sau %.2fs: %s",
                attempt + 1,
                max_retries,
                sleep_sec,
                exc,
            )
            time.sleep(sleep_sec)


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

    return run_with_db_retry(connect, retry_config=retry_config, logger=logger)


def run_transaction_with_retry(fn, retry_config=None, logger=None):
    max_retries, base_delay, max_delay, jitter = parse_retry_config(retry_config)
    log = logger or get_ingestion_logger("load")

    for attempt in range(max_retries + 1):
        conn = None
        try:
            conn = get_connection(retry_config=retry_config, logger=log)
            return fn(conn)
        except RETRYABLE_DB_ERRORS as exc:
            if attempt >= max_retries:
                log.error(
                    "Hết số lần retry transaction database (%d/%d): %s",
                    attempt,
                    max_retries,
                    exc,
                )
                raise
            sleep_sec = compute_backoff_delay(attempt, base_delay, max_delay, jitter)
            log.warning(
                "Mất kết nối database giữa transaction (lần %d/%d), mở connection mới sau %.2fs: %s",
                attempt + 1,
                max_retries,
                sleep_sec,
                exc,
            )
            time.sleep(sleep_sec)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


def validate_identifier(name):
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Tên schema không hợp lệ: {name!r}")
    return name


def init_metadata_and_targets(
    conn,
    sql_path=SQL_INIT_PATH,
    target_schema="bronze",
    metadata_schema="metadata",
):
    target_schema = validate_identifier(target_schema)
    metadata_schema = validate_identifier(metadata_schema)
    ddl_sql = Path(sql_path).read_text(encoding="utf-8")

    query = sql.SQL(ddl_sql).format(
        metadata=sql.Identifier(metadata_schema),
        bronze=sql.Identifier(target_schema),
    )

    with conn:
        with conn.cursor() as cur:
            cur.execute(query)
        run_migration_sql(
            conn,
            Path(SQL_INIT_PATH).parent / "migrations" / "001_rename_watermark_columns.sql",
            target_schema=target_schema,
            metadata_schema=metadata_schema,
        )


def run_migration_sql(
    conn,
    sql_path,
    target_schema="bronze",
    metadata_schema="metadata",
):
    target_schema = validate_identifier(target_schema)
    metadata_schema = validate_identifier(metadata_schema)
    migration_sql = Path(sql_path).read_text(encoding="utf-8")

    query = sql.SQL(migration_sql).format(
        metadata=sql.Identifier(metadata_schema),
        metadata_literal=sql.Literal(metadata_schema),
        bronze=sql.Identifier(target_schema),
        bronze_literal=sql.Literal(target_schema),
    )

    with conn.cursor() as cur:
        cur.execute(query)


def compute_entity_lock_key(pipeline_name, entity):
    raw = f"{str(pipeline_name).strip()}:{str(entity).strip()}".encode("utf-8")
    digest = hashlib.sha256(raw).digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


def is_conn_closed(conn):
    return conn is None or getattr(conn, "closed", 0) != 0


def reset_failed_transaction(conn):
    if conn.info.transaction_status == pg_extensions.TRANSACTION_STATUS_INERROR:
        conn.rollback()


def is_connection_alive(conn):
    if is_conn_closed(conn):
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


def try_acquire_entity_lock(conn, pipeline_name, entity):
    lock_key = compute_entity_lock_key(pipeline_name, entity)
    reset_failed_transaction(conn)
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,))
        row = cur.fetchone()
    conn.commit()
    return bool(row and row[0])


def release_entity_lock(conn, pipeline_name, entity):
    if is_conn_closed(conn):
        return False
    lock_key = compute_entity_lock_key(pipeline_name, entity)
    try:
        reset_failed_transaction(conn)
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
            row = cur.fetchone()
        conn.commit()
        return bool(row and row[0])
    except RETRYABLE_DB_ERRORS:
        return False

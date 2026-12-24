"""Run dbt and archive failure snapshots, including when dbt exits with a failed test."""

import argparse
from contextlib import closing
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import quote
from uuid import UUID

from psycopg2 import sql

from src.logger import get_ingestion_logger, log_event

SAMPLE_LIMIT = 5


def print_failure_summary(conn, invocation_id, sample_limit=SAMPLE_LIMIT):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT result_id, model_name, test_name, dimension, column_names,
                   severity, status, failure_count, failure_path
            FROM metadata.data_quality_results
            WHERE invocation_id = %s AND failure_count > 0
            ORDER BY result_id
        """, (invocation_id,))
        results = cur.fetchall()
        if not results:
            return
        dq_log = get_ingestion_logger("dq")
        for (
            result_id, model_name, test_name, dimension, column_names,
            severity, status, failure_count, failure_path,
        ) in results:
            columns = ", ".join(column_names) if column_names else "(none)"
            level = logging.WARNING if status == "WARN" else logging.ERROR
            log_event(
                dq_log,
                status,
                event="dq_failure",
                model=model_name or "singular",
                test=test_name,
                dimension=dimension or "(none)",
                columns=columns,
                severity=severity,
                failures=failure_count,
                quarantine=failure_path,
                invocation_id=invocation_id,
                result_id=result_id,
                level=level,
            )
            cur.execute("""
                SELECT failure_id, column_name, jsonb_typeof(invalid_value)
                FROM metadata.data_quality_failures
                WHERE result_id = %s
                ORDER BY failure_id
                LIMIT %s
            """, (result_id, sample_limit))
            for failure_id, col, value_type in cur.fetchall():
                log_event(
                    dq_log,
                    "SAMPLE",
                    event="dq_sample",
                    model=model_name or "singular",
                    test=test_name,
                    col=col or "(none)",
                    failure_id=failure_id,
                    result_id=result_id,
                    value_type=value_type or "NULL",
                    level=logging.INFO,
                )


def failure_key(model, day, invocation, rule):
    return (
        f"quarantine/{quote(model or 'singular', safe='')}/dt={day}/"
        f"invocation_id={invocation}/rule_id={quote(rule, safe='')}/failures.parquet"
    )


def write_parquet(conn, relation, path):
    """Keep PostgreSQL JSON values lossless across heterogeneous test schemas."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema([("raw_data", pa.string())])
    count = 0
    with conn.cursor(name="dq_export") as cur, pq.ParquetWriter(path, schema, compression="snappy") as writer:
        cur.execute(sql.SQL("SELECT payload::text FROM {}").format(relation))
        while rows := cur.fetchmany(1000):
            writer.write_table(pa.Table.from_arrays([[row[0] for row in rows]], schema=schema))
            count += len(rows)
    return count


def archive_result(conn, storage, result_id):
    relation = sql.Identifier("dq_work", f"failed_{result_id}")
    with conn, conn.cursor() as cur:
        cur.execute("""
            SELECT model_name, (executed_at AT TIME ZONE 'UTC')::date, invocation_id,
                   rule_id, failure_count
            FROM metadata.data_quality_results
            WHERE result_id = %s AND failure_path IS NULL FOR UPDATE
        """, (result_id,))
        row = cur.fetchone()
        if not row:
            return
        model, day, invocation, rule, expected = row
        key = failure_key(model, day, invocation, rule)
        with TemporaryDirectory() as folder:
            path = Path(folder) / "failures.parquet"
            actual = write_parquet(conn, relation, path)
            if actual != expected:
                raise RuntimeError(f"Result {result_id}: expected {expected} violations, captured {actual}")
            storage.client.fput_object(storage.bucket, key, str(path), content_type="application/vnd.apache.parquet")
            if storage.client.stat_object(storage.bucket, key).size != path.stat().st_size:
                raise RuntimeError(f"Quarantine size mismatch for {key}")
        uri = storage.build_uri(key)
        cur.execute("UPDATE metadata.data_quality_results SET failure_path = %s WHERE result_id = %s",
                    (uri, result_id))
        cur.execute(sql.SQL("DROP TABLE {}").format(relation))
    log_event(
        get_ingestion_logger("dq"),
        "QUARANTINE",
        event="dq_quarantined",
        model=model or "singular",
        rule=rule,
        failures=actual,
        object=uri,
        invocation_id=str(invocation),
        result_id=result_id,
    )


def archive_invocation(invocation):
    from src.common.db_client import get_connection
    from src.config.settings import load_ingestion_config
    from src.tasks import build_storage

    invocation_uuid = str(UUID(invocation))
    with closing(get_connection()) as conn:
        with conn, conn.cursor() as cur:
            cur.execute("""
                SELECT result_id FROM metadata.data_quality_results
                WHERE invocation_id = %s AND failure_count > 0 AND failure_path IS NULL
                ORDER BY result_id
            """, (invocation_uuid,))
            pending = cur.fetchall()
        if pending:
            storage = build_storage(load_ingestion_config())
            for (result_id,) in pending:
                archive_result(conn, storage, result_id)
        print_failure_summary(conn, invocation_uuid)


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["build", "test", "archive"])
    parser.add_argument("--target-path", type=Path)
    parser.add_argument("--invocation-id")
    args, flags = parser.parse_known_args(argv)
    if args.command == "archive":
        if not args.invocation_id:
            parser.error("archive requires --invocation-id")
        archive_invocation(args.invocation_id)
        return 0
    if not args.target_path:
        parser.error("build/test requires --target-path")
    target = args.target_path.resolve()
    artifact = target / "run_results.json"
    previous = artifact.stat().st_mtime_ns if artifact.exists() else None
    dbt = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    result = subprocess.run(
        [str(dbt), args.command, "--target-path", str(target), *flags],
        env={**os.environ, "TMDB_DQ_EXPORT": "1"},
    )
    if artifact.exists() and artifact.stat().st_mtime_ns != previous:
        data = json.loads(artifact.read_text(encoding="utf-8"))
        if any((r.get("failures") or 0) > 0 for r in data["results"]):
            archive_invocation(data["metadata"]["invocation_id"])
    elif result.returncode == 0:
        raise RuntimeError(f"Missing fresh dbt artifact at {artifact}")
    return result.returncode


if __name__ == "__main__":
    sys.exit(main())

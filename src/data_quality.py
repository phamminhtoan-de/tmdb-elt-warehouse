"""Run dbt and archive failure snapshots, including when dbt exits with a failed test."""

import argparse
from contextlib import closing, nullcontext
import json
import logging
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Timer
import time
from urllib.parse import quote
from uuid import UUID

from minio.error import S3Error
from psycopg2 import InterfaceError, OperationalError, sql
from urllib3.exceptions import MaxRetryError, ProtocolError

from src.logger import airflow_context, current_context, get_ingestion_logger, log_event

SAMPLE_LIMIT = 5
DBT_TIMEOUT_S = 25 * 60
ARCHIVE_TIMEOUT_S = 4 * 60
ARCHIVE_RETRIES = 2
ROWS_AFFECTED_RE = re.compile(r"\b(?:SELECT|INSERT \d+|UPDATE|DELETE|COPY)\s+(\d+)\b")
ERROR_EVENTS = {"RunResultError", "CatchableExceptionOnRun", "DatabaseError", "CompilationError"}
TEST_OUTCOMES = {
    "PASS": ("passed", logging.INFO),
    "WARN": ("warned", logging.WARNING),
    "FAIL": ("failed", logging.ERROR),
    "ERROR": ("failed", logging.ERROR),
}


class DataQualityFailure(RuntimeError):
    """A confirmed test failure that rebuilding the same input cannot resolve."""


class ArchiveFailure(RuntimeError):
    """Resume the existing invocation instead of rebuilding its model."""


def resolve_dbt_stage(schema=None, model_name=None, explicit_stage=None):
    if explicit_stage:
        return str(explicit_stage).upper()
    if schema:
        lowered = str(schema).lower()
        if lowered.startswith("silver"):
            return "SILVER"
        if lowered.startswith("gold"):
            return "GOLD"
    if model_name:
        lowered = str(model_name).lower()
        if lowered.startswith(("stg_", "int_")):
            return "SILVER"
        if lowered.startswith(("dim_", "fct_", "bridge_", "mart_")):
            return "GOLD"
    return "DBT"


def resolve_dbt_layer(schema=None, model_name=None, explicit_layer=None):
    if explicit_layer:
        return explicit_layer
    if schema:
        return schema
    if model_name:
        lowered = str(model_name).lower()
        if lowered.startswith("stg_"):
            return "silver_stg"
        if lowered.startswith("int_"):
            return "silver_int"
        if lowered.startswith(("dim_", "fct_", "bridge_")):
            return "gold_core"
        if lowered.startswith("mart_"):
            return "gold_analytics"
    return None


def _extract_rows_affected(data):
    rows_affected = data.get("rows_affected")
    if isinstance(rows_affected, int) and not isinstance(rows_affected, bool) and rows_affected >= 0:
        return rows_affected
    match = ROWS_AFFECTED_RE.search(str(data.get("status") or ""))
    return int(match.group(1)) if match else None


def _log_model_started(model, stage, layer, stats):
    if model in stats["started_models"]:
        return
    stats["started_models"].add(model)
    log_event(
        get_ingestion_logger(stage.lower()),
        "STARTED",
        event="model_started",
        model=model,
        layer=layer,
    )


def _log_test_result(data, node_info, model, layer, stats):
    raw_status = data.get("status") or node_info.get("node_status") or ""
    tokens = str(raw_status).upper().split()
    status = tokens[0] if tokens else "INFO"
    failures = data.get("num_failures")
    if failures is None and len(tokens) > 1 and tokens[1].isdigit():
        failures = int(tokens[1])
    duration_s = round(float(data.get("execution_time") or 0), 3)

    # Unknown statuses count as failures but keep the informational log level.
    counter, level = TEST_OUTCOMES.get(status, ("failed", logging.INFO))
    stats["tests"] += 1
    stats[counter] += 1
    log_event(
        get_ingestion_logger("dq"),
        status,
        event="test_result",
        model=model or "singular",
        layer=layer,
        test=node_info.get("node_name"),
        failures=None if status == "PASS" else failures,
        duration_s=duration_s,
        level=level,
    )


def _dict_or_empty(value):
    return value if isinstance(value, dict) else {}


def handle_dbt_json_line(raw_line, *, default_stage, default_layer, default_model, stats):
    line = raw_line.strip()
    if not line:
        return
    try:
        payload = json.loads(line)
    except json.JSONDecodeError:
        payload = None
    if not isinstance(payload, dict) or not isinstance(payload.get("info"), dict):
        # Raw stdout/stderr may contain SQL, credentials or data values.
        stats["raw_lines"] += 1
        return

    info = payload["info"]
    data = _dict_or_empty(payload.get("data"))
    name = info.get("name") or ""
    dbt_level = str(info.get("level") or "info").lower()

    node_info = _dict_or_empty(data.get("node_info"))
    resource_type = node_info.get("resource_type")
    target_model = node_info.get("node_name") or data.get("node_name") or default_model
    schema = _dict_or_empty(node_info.get("node_relation")).get("schema")
    stage = resolve_dbt_stage(schema, target_model, default_stage)
    layer = resolve_dbt_layer(schema, target_model, default_layer)

    if name == "LogStartLine" and resource_type == "model":
        _log_model_started(target_model, stage, layer, stats)
        return

    if name == "LogModelResult":
        node_status = str(node_info.get("node_status") or "").lower()
        duration_s = round(float(data.get("execution_time") or 0), 3)
        if node_status in ("error", "fail") or dbt_level == "error":
            stats["model_failed"] += 1
            log_event(
                get_ingestion_logger(stage.lower()),
                "FAILED",
                event="model_failed",
                model=target_model,
                layer=layer,
                duration_s=duration_s,
                level=logging.ERROR,
            )
        else:
            rows = _extract_rows_affected(data)
            stats["model_completed"] += 1
            if rows is not None:
                stats["rows"] = (stats["rows"] or 0) + rows
            log_event(
                get_ingestion_logger(stage.lower()),
                "COMPLETED",
                event="model_completed",
                model=target_model,
                layer=layer,
                rows=rows,
                duration_s=duration_s,
            )
        return

    if name == "LogTestResult":
        _log_test_result(data, node_info, default_model, layer, stats)
        return

    if name in ("LogSkipBecauseError", "SkippingDetails"):
        stats["skipped"] += 1
        resource_type = resource_type or data.get("resource_type")
        log_event(
            get_ingestion_logger("dq" if resource_type == "test" else stage.lower()),
            "SKIPPED",
            event="node_skipped",
            model=node_info.get("node_name") or data.get("relation") or target_model,
            layer=layer,
            reason="upstream_error" if name == "LogSkipBecauseError" else "dbt_skipped",
            level=logging.WARNING,
        )
        return

    if name in ("EndOfRunSummary", "FinishedRunningStats"):
        return
    if name in ERROR_EVENTS or dbt_level in ("error", "warn", "warning"):
        is_error = dbt_level == "error" or "Error" in name or "Exception" in name
        log_event(
            get_ingestion_logger(stage.lower()),
            "ERROR" if is_error else "WARNING",
            event=name or "dbt_message",
            model=target_model,
            layer=layer,
            reason=name or "dbt_message",
            level=logging.ERROR if is_error else logging.WARNING,
        )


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


def archive_invocation(invocation, *, include_summary=True):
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
        if include_summary:
            print_failure_summary(conn, invocation_uuid)


def _archive_with_retry(invocation_id, *, include_summary=True):
    # Each attempt re-queries only uncommitted results for the same invocation.
    for attempt in range(ARCHIVE_RETRIES + 1):
        try:
            return archive_invocation(invocation_id, include_summary=include_summary)
        except (OperationalError, InterfaceError, TimeoutError, MaxRetryError, ProtocolError, S3Error) as exc:
            if isinstance(exc, S3Error) and exc.code not in (
                "RequestTimeout", "InternalError", "ServiceUnavailable", "SlowDown"
            ):
                raise
            if attempt == ARCHIVE_RETRIES:
                raise
            delay = 2 ** attempt
            log_event(get_ingestion_logger("dq"), "RETRYING", event="retry_scheduled",
                      phase="archive", invocation_id=invocation_id, error_type=type(exc).__name__,
                      level=logging.WARNING, attempt=attempt + 1, max_retries=ARCHIVE_RETRIES, wait_s=delay)
            time.sleep(delay)


def _archive_failures(invocation_id, archive_python, env):
    if not archive_python:
        return _archive_with_retry(invocation_id)
    # Airflow uses the pipeline interpreter and bounds the entire export, including retries.
    subprocess.run(
        [str(archive_python), "-m", "src.data_quality", "archive", "--invocation-id", invocation_id],
        env=env, check=True, timeout=ARCHIVE_TIMEOUT_S,
    )


def _only_test_failures(results):
    statuses = {result.get("status") for result in results}
    return "fail" in statuses and statuses <= {"success", "pass", "warn", "fail", "skipped"}


def _stop_process(proc):
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def _stream_dbt(cmd, env, timeout_s, **context):
    proc = subprocess.Popen(
        cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, encoding="utf-8", errors="replace", bufsize=1,
    )
    timed_out = False

    def expire():
        nonlocal timed_out
        timed_out = True
        _stop_process(proc)

    # A timeout on wait() alone cannot interrupt a blocked stdout read.
    timer = Timer(timeout_s, expire)
    timer.start()
    try:
        for line in proc.stdout:
            handle_dbt_json_line(line, **context)
        code = proc.wait()
    finally:
        timer.cancel()
        timer.join()
        try:
            _stop_process(proc)
        finally:
            proc.stdout.close()
    if timed_out:
        raise TimeoutError(f"dbt exceeded {timeout_s}s")
    return code


def run_dbt_command(
    command,
    *,
    target_path,
    flags=(),
    dbt_bin=None,
    model_name=None,
    stage=None,
    layer=None,
    extra_env=None,
    archive_python=None,
    timeout_s=DBT_TIMEOUT_S,
    raise_on_test_failure=False,
):
    started = time.monotonic()
    target = Path(target_path).resolve()
    artifact = target / "run_results.json"
    dbt = Path(dbt_bin) if dbt_bin else Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    resolved_stage = resolve_dbt_stage(model_name=model_name, explicit_stage=stage)
    resolved_layer = resolve_dbt_layer(model_name=model_name, explicit_layer=layer)
    stats = {
        "started_models": set(),
        "model_completed": 0,
        "model_failed": 0,
        "skipped": 0,
        "tests": 0,
        "passed": 0,
        "warned": 0,
        "failed": 0,
        "rows": None,
        "raw_lines": 0,
    }
    if model_name:
        _log_model_started(model_name, resolved_stage, resolved_layer, stats)

    flag_list = list(flags)
    cmd = [str(dbt), command]
    if not any(flag == "--log-format" or flag.startswith("--log-format=") for flag in flag_list):
        cmd.extend(["--log-format", "json"])
    if "--no-use-colors" not in flag_list:
        cmd.append("--no-use-colors")
    cmd.extend(["--target-path", str(target), *flag_list])

    env = {**os.environ, "TMDB_DQ_EXPORT": "1", **(extra_env or {})}
    phase = "artifact"
    returncode = invocation_id = error_type = None
    success = False
    try:
        previous = artifact.stat().st_mtime_ns if artifact.exists() else None
        phase = "dbt"
        returncode = _stream_dbt(cmd, env, timeout_s, default_stage=resolved_stage,
                                 default_layer=resolved_layer, default_model=model_name, stats=stats)
        if artifact.exists() and artifact.stat().st_mtime_ns != previous:
            phase = "artifact"
            data = json.loads(artifact.read_text(encoding="utf-8"))
            invocation_id = str(UUID(data["metadata"]["invocation_id"]))
            results = data["results"]
            test_failure = returncode == 1 and _only_test_failures(results)
            if any((r.get("failures") or 0) > 0 for r in results):
                phase = "archive"
                _archive_failures(invocation_id, archive_python, env)
            phase = "test" if test_failure else "dbt"
            if test_failure and raise_on_test_failure:
                raise DataQualityFailure(f"dbt tests failed for {model_name} ({invocation_id})")
        elif returncode == 0:
            phase = "artifact"
            raise RuntimeError(f"Missing fresh dbt artifact at {artifact}")
        success = returncode == 0
    except Exception as exc:
        error_type = type(exc).__name__
        if phase == "archive":
            raise ArchiveFailure(f"Archive failed for invocation {invocation_id} ({error_type})") from None
        raise
    finally:
        log_event(
            get_ingestion_logger("summary"),
            "SUCCESS" if success else "FAILED",
            event="summary", command=resolved_stage.lower(), model=model_name, layer=resolved_layer,
            phase=None if success else phase, exit_code=returncode, error_type=error_type,
            invocation_id=invocation_id, raw_lines=stats["raw_lines"],
            completed=stats["model_completed"], skipped=stats["skipped"],
            failed=stats["model_failed"] + stats["failed"], tests=stats["tests"],
            passed=stats["passed"], warned=stats["warned"], rows=stats["rows"],
            duration_s=round(time.monotonic() - started, 3),
            level=logging.INFO if success else logging.ERROR,
        )
    return returncode


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["build", "test", "archive"])
    parser.add_argument("--target-path", type=Path)
    parser.add_argument("--invocation-id")
    parser.add_argument("--no-summary", action="store_true")
    parser.add_argument("--dbt-bin")
    parser.add_argument("--model")
    parser.add_argument("--stage")
    parser.add_argument("--layer")
    args, flags = parser.parse_known_args(argv)

    context = nullcontext()
    if "AIRFLOW_CTX_DAG_RUN_ID" in os.environ and not current_context().get("dag_run_id"):
        context = airflow_context({
            "dag_id": os.getenv("AIRFLOW_CTX_DAG_ID"),
            "dag_run_id": os.getenv("AIRFLOW_CTX_DAG_RUN_ID"),
            "task_id": os.getenv("AIRFLOW_CTX_TASK_ID"),
            "try_number": os.getenv("AIRFLOW_CTX_TRY_NUMBER"),
        })
    with context:
        if args.command == "archive":
            if not args.invocation_id:
                parser.error("archive requires --invocation-id")
            invocation_id = str(UUID(args.invocation_id))
            try:
                _archive_with_retry(invocation_id, include_summary=not args.no_summary)
            except Exception as exc:
                log_event(get_ingestion_logger("dq"), "FAILED", event="archive_failed",
                          phase="archive", invocation_id=invocation_id, error_type=type(exc).__name__,
                          level=logging.ERROR)
                return 1
            return 0
        if not args.target_path:
            parser.error("build/test requires --target-path")
        return run_dbt_command(
            args.command,
            target_path=args.target_path,
            flags=flags,
            dbt_bin=args.dbt_bin,
            model_name=args.model,
            stage=args.stage,
            layer=args.layer,
        )


if __name__ == "__main__":
    sys.exit(main())

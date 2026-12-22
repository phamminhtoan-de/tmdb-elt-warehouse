from collections import Counter
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import os
import re
import signal
import threading
from typing import Any, Callable
import time
from urllib.parse import unquote

from src.extract.minio_writer import build_run_prefix

from src.config.settings import (
    TMDB_ACCESS_TOKEN,
    TMDB_BASE_URL,
    load_ingestion_config,
    validate_config,
)
from src.extract.api_client import TMDBApiClient
from src.load.connections import (
    RETRYABLE_DB_ERRORS,
    compute_backoff_delay,
    get_connection,
    is_connection_alive,
    parse_retry_config,
    release_entity_lock,
    try_acquire_entity_lock,
    wait_for_entity_lock,
)
from src.logger import get_ingestion_logger, log_event
from src.load.state_store import StateStore
from src.pipeline.tasks import build_storage, initialize_database_task, reset_extract, run_extract_task, run_load_task
from src.extract.extractor import parse_utc_date
from src.common.validators import load_validated_manifest

RUN_KEY_RE = re.compile(r"^(?P<entity>[^/]+)/run_id=(?P<run_id>[^/]+)/_SUCCESS$")


def split_csv(values):
    items = []
    for raw in values or []:
        for part in str(raw).split(","):
            name = part.strip()
            if name and name not in items:
                items.append(name)
    return items


def discover_runs(storage, entity, run_ids=None, from_date=None, to_date=None):
    wanted = set(run_ids or [])
    items = []
    for key, last_modified in storage.list_success_markers(f"{entity}/"):
        match = RUN_KEY_RE.match(key)
        if match is None or match.group("entity") != entity:
            continue
        run_id = unquote(match.group("run_id"))
        if wanted and run_id not in wanted:
            continue
        modified_date = last_modified.date() if last_modified is not None else None
        if from_date is not None and (modified_date is None or modified_date < from_date):
            continue
        if to_date is not None and (modified_date is None or modified_date > to_date):
            continue
        items.append(
            {
                "entity": entity,
                "run_id": run_id,
                "parquet_path": storage.build_uri(build_run_prefix(entity, run_id)),
                "end_date": None,
                "last_modified": last_modified,
            }
        )
    items.sort(key=lambda item: (item["last_modified"] is None, item["last_modified"], item["run_id"]))
    return items


def resolve_load_parquet_path(conn, metadata_schema, run_id, entity):
    store = StateStore(conn, metadata_schema=metadata_schema)
    cp = store.get_checkpoint(run_id, entity, "detail_fetch")
    if cp and cp.get("parquet_path"):
        return cp["parquet_path"]
    raise ValueError(
        f"Không tìm thấy checkpoint detail_fetch cho entity={entity!r}, run_id={run_id!r}. "
        "Hãy chạy extract trước."
    )


def close_connection_safely(conn):
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass


def ensure_live_connection(conn, retry_config, logger):
    if is_connection_alive(conn):
        return conn
    close_connection_safely(conn)
    return get_connection(retry_config=retry_config, logger=logger)


def run_load_on_state(
    state,
    pipeline_name,
    entity,
    run_id,
    parquet_path,
    synced_date,
    config,
    storage,
    load_logger,
    *,
    resolve_parquet_from_checkpoint=False,
    replace=False,
    update_watermark=True,
):
    load_cfg = config["load"]
    retry_cfg = load_cfg.get("retry") or {}
    max_retries, base_delay, max_delay, jitter = parse_retry_config(retry_cfg)

    original_conn = state.conn
    current_parquet = parquet_path

    for attempt in range(max_retries + 1):
        try:
            if not state.lock_held:
                if not state.acquire_lock(pipeline_name, entity, load_logger):
                    load_logger.warning(
                        "entity=%s | run_id=%s | status=BUSY | reason=lock_not_reacquired",
                        entity,
                        run_id,
                    )
                    return None, "BUSY"
            if resolve_parquet_from_checkpoint or not current_parquet:
                current_parquet = resolve_load_parquet_path(
                    conn=state.conn,
                    metadata_schema=load_cfg["metadata_schema"],
                    run_id=run_id,
                    entity=entity,
                )
            load_res = run_load_task(
                entity=entity,
                run_id=run_id,
                parquet_path=current_parquet,
                synced_date=synced_date,
                conn=state.conn,
                config_override=config,
                storage=storage,
                replace=replace,
                update_watermark=update_watermark,
            )
            return load_res, "SUCCESS"
        except RETRYABLE_DB_ERRORS as exc:
            close_connection_safely(state.conn)
            state.conn = None
            state.lock_held = False
            if attempt >= max_retries:
                load_logger.error(
                    "entity=%s | run_id=%s | status=FAILED | reason=retry_exhausted | error=%s",
                    entity,
                    run_id,
                    exc,
                )
                raise
            sleep_sec = compute_backoff_delay(attempt, base_delay, max_delay, jitter)
            load_logger.warning(
                "entity=%s | run_id=%s | status=RETRYING | attempt=%d/%d | delay_s=%.2f | error=%s",
                entity,
                run_id,
                attempt + 1,
                max_retries,
                sleep_sec,
                exc,
            )
            time.sleep(sleep_sec)
            state.conn = get_connection(retry_config=retry_cfg, logger=load_logger)
        except BaseException:
            if state.conn is not original_conn:
                close_connection_safely(state.conn)
                state.conn = None
                state.lock_held = False
            raise


def run_load_with_session_lock(
    conn,
    pipeline_name,
    entity,
    run_id,
    parquet_path,
    synced_date,
    config,
    storage,
    load_logger,
    resolve_parquet_from_checkpoint=False,
    replace=False,
    update_watermark=True,
):
    state = SessionState(conn=conn, lock_held=True)
    load_res, status = run_load_on_state(
        state,
        pipeline_name,
        entity,
        run_id,
        parquet_path,
        synced_date,
        config,
        storage,
        load_logger,
        resolve_parquet_from_checkpoint=resolve_parquet_from_checkpoint,
        replace=replace,
        update_watermark=update_watermark,
    )
    return load_res, status, state.conn, state.lock_held


@dataclass(frozen=True)
class Options:
    run_id: str | None = None
    run_date: str | None = None
    mode: str | None = None
    start_date: str | None = None
    end_date: str | None = None
    synced_date: str | None = None
    force: bool = False
    replace: bool = False
    no_watermark: bool = False
    should_stop: Callable[[], bool] | None = None


@dataclass
class SessionState:
    conn: object = None
    lock_held: bool = False
    lock_wait_seconds: int = 0

    def acquire_lock(self, pipeline_name, entity, logger):
        self.lock_held = try_acquire_entity_lock(self.conn, pipeline_name, entity)
        if not self.lock_held and self.lock_wait_seconds > 0:
            logger.info("entity=%s | status=WAITING | reason=lock_held | timeout_s=%d",
                        entity, self.lock_wait_seconds)
            self.lock_held = wait_for_entity_lock(self.conn, pipeline_name, entity, self.lock_wait_seconds)
        return self.lock_held


@dataclass(frozen=True)
class RunContext:
    command: str
    pipeline_name: str
    config: dict
    storage: Any
    api_client: Any
    args: Options
    mode: str
    full: bool
    run_id: str
    run_date_utc: str
    update_watermark: bool
    command_logger: Any
    load_logger: Any


@contextmanager
def acquire_entity_session_lock(state, ctx, entity, busy_logger, results):
    retry_cfg = ctx.config["load"].get("retry")
    state.conn = ensure_live_connection(state.conn, retry_cfg, ctx.load_logger)
    if not state.acquire_lock(ctx.pipeline_name, entity, busy_logger):
        results[entity] = {"status": "BUSY", "entity": entity, "run_id": ctx.run_id}
        busy_logger.warning(
            "entity=%s | run_id=%s | status=BUSY | reason=lock_held",
            entity,
            ctx.run_id,
        )
        yield False
        return
    try:
        yield True
    finally:
        if state.lock_held:
            release_entity_lock(state.conn, ctx.pipeline_name, entity)
            state.lock_held = False


@contextmanager
def graceful_stop_signals(existing_should_stop=None, logger=None):
    stop_event = threading.Event()
    if threading.current_thread() is not threading.main_thread():
        yield existing_should_stop or stop_event.is_set
        return

    previous_handlers = {}

    def handle_signal(signum, frame):
        if stop_event.is_set():
            prev = previous_handlers.get(signum)
            if callable(prev):
                prev(signum, frame)
            elif prev == signal.SIG_DFL:
                signal.signal(signum, signal.SIG_DFL)
                os.kill(os.getpid(), signum)
            return
        stop_event.set()
        if logger is not None:
            logger.warning(
                "status=STOPPING | reason=signal_%s | action=finish_current_batch_and_write_success",
                signum,
            )

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is None:
            continue
        try:
            previous_handlers[sig] = signal.getsignal(sig)
            signal.signal(sig, handle_signal)
        except (ValueError, OSError):
            pass

    def combined_should_stop():
        return stop_event.is_set() or bool(existing_should_stop and existing_should_stop())

    try:
        yield combined_should_stop
    finally:
        for sig, prev in previous_handlers.items():
            try:
                signal.signal(sig, prev)
            except (ValueError, OSError):
                pass


def execute_full_pipeline(entities, args, config, initialize):
    extracted = execute_pipeline("extract", entities, args, config=config, initialize=initialize)
    if any(result["status"] != "SUCCESS" for result in extracted.values()):
        return extracted
    for entity, result in extracted.items():
        ext = result["extract"]
        ids = ext.get("load_ids", [ext["run_id"]])
        if not ids:
            continue
        loaded = execute_pipeline("load", [entity], Options(no_watermark=True),
                         config=config, initialize=False, planned_ids=ids)
        result["loads"] = loaded
        if any(item["status"] != "SUCCESS" for item in loaded.values()):
            result["status"] = "FAILED"
    return extracted


def load_one_pending_batch(state, ctx, item, results):
    item_key = f"{item['entity']}:{item['run_id']}"
    try:
        load_res, status = run_load_on_state(
            state=state,
            pipeline_name=ctx.pipeline_name,
            entity=item["entity"],
            run_id=item["run_id"],
            parquet_path=item["parquet_path"],
            synced_date=ctx.args.synced_date,
            config=ctx.config,
            storage=ctx.storage,
            load_logger=ctx.load_logger,
            replace=ctx.args.replace,
            update_watermark=ctx.update_watermark,
        )
    except Exception as exc:
        results[item_key] = {"status": "FAILED", "error": str(exc)}
        ctx.load_logger.exception(
            "entity=%s | run_id=%s | status=FAILED | phase=load_pending",
            item["entity"],
            item["run_id"],
        )
        if not is_connection_alive(state.conn):
            state.lock_held = False
            return True
        return False

    if status == "BUSY":
        results[item_key] = {
            "status": "BUSY",
            "entity": item["entity"],
            "run_id": item["run_id"],
        }
        ctx.load_logger.warning(
            "entity=%s | run_id=%s | status=BUSY | reason=lost_lock",
            item["entity"],
            item["run_id"],
        )
        return True

    results[item_key] = {"status": "SUCCESS", "load": load_res}
    return False


def execute_batch_loads(state, ctx, entities, planned_ids, results):
    for entity in entities:
        with acquire_entity_session_lock(state, ctx, entity, ctx.load_logger, results) as acquired:
            if not acquired:
                continue
            if planned_ids is not None:
                pending_items = [
                    {
                        "entity": entity,
                        "run_id": rid,
                        "parquet_path": ctx.storage.build_uri(build_run_prefix(entity, rid)),
                    }
                    for rid in planned_ids
                ]
                source_label = "planned_ids"
            else:
                discovered = discover_runs(ctx.storage, entity)
                store = StateStore(state.conn, ctx.config["load"]["metadata_schema"])
                done = store.get_successful_runs(entity, [item["run_id"] for item in discovered])
                pending_items = [item for item in discovered if item["run_id"] not in done]
                source_label = "minio_pending"
            if not pending_items:
                ctx.load_logger.info("entity=%s | status=SKIPPED | reason=no_pending_batches", entity)
                continue

            ctx.load_logger.info(
                "entity=%s | status=PLANNED | source=%s | batches=%d",
                entity, source_label, len(pending_items),
            )
            for item in pending_items:
                if load_one_pending_batch(state, ctx, item, results):
                    break


def execute_entity_step(state, ctx, entity, results):
    load_cfg = ctx.config["load"]
    try:
        with acquire_entity_session_lock(state, ctx, entity, ctx.command_logger, results) as acquired:
            if not acquired:
                return False

            if ctx.command == "reset":
                reset_extract(
                    StateStore(state.conn, load_cfg["metadata_schema"]), ctx.storage, entity, ctx.run_id
                )
                results[entity] = {"status": "SUCCESS"}
                return False

            ext_res = None
            if ctx.command in {"extract", "all"}:
                ext_res = run_extract_task(
                    entity=entity,
                    run_id=ctx.run_id,
                    run_date_utc=ctx.run_date_utc,
                    mode=ctx.args.mode,
                    start_date=ctx.args.start_date,
                    end_date=ctx.args.end_date,
                    api_client=ctx.api_client,
                    conn=state.conn,
                    config_override=ctx.config,
                    storage=ctx.storage,
                    force=ctx.args.force,
                    should_stop=ctx.args.should_stop or (lambda: False),
                )
                results[entity] = {"status": "SUCCESS", "extract": ext_res}
                if ctx.full or ctx.command == "extract":
                    return False
                if not is_connection_alive(state.conn):
                    state.lock_held = False
                    raise RuntimeError(f"Mất session giữ khóa sau extract {entity} ({ctx.run_id})")

            path = ext_res["parquet_path"] if ext_res else resolve_load_parquet_path(
                state.conn, load_cfg["metadata_schema"], ctx.run_id, entity
            )
            load_res, status = run_load_on_state(
                state=state,
                pipeline_name=ctx.pipeline_name,
                entity=entity,
                run_id=ctx.run_id,
                parquet_path=path,
                synced_date=ctx.args.synced_date or (ext_res and ext_res["window_end_date"]),
                config=ctx.config,
                storage=ctx.storage,
                load_logger=ctx.load_logger,
                resolve_parquet_from_checkpoint=ext_res is None,
                replace=ctx.args.replace or ctx.args.force,
                update_watermark=ctx.update_watermark,
            )
            if status == "BUSY":
                results[entity] = {"status": "BUSY", "entity": entity, "run_id": ctx.run_id}
                return False
            results[entity] = {"status": "SUCCESS", "load": load_res}
            if ext_res:
                results[entity]["extract"] = ext_res
    except Exception as exc:
        results[entity] = {"status": "FAILED", "error": str(exc)}
        ctx.command_logger.exception(
            "entity=%s | run_id=%s | mode=%s | status=FAILED | command=%s",
            entity, ctx.run_id,
            ctx.mode if ctx.command in {"all", "extract"} else ctx.command,
            ctx.command,
        )
        return bool(ctx.full)
    return False


def execute_pipeline(command, entities, args, *, config=None, initialize=True, planned_ids=None, lock_wait_seconds=0):
    if command not in {"init", "reset", "extract", "load", "all"}:
        raise ValueError(f"Unknown operation: {command}")
    config = config or load_ingestion_config()
    validate_config(config, require_api=command in {"extract", "all"})
    mode = args.mode or config["extract"]["default_mode"]
    full = command in {"extract", "all"} and mode == "full"
    if full and command == "all":
        return execute_full_pipeline(entities, args, config, initialize)

    pipeline_name = (config.get("pipeline") or {}).get("name") or "tmdb_elt_pipeline"
    extract_cfg = config["extract"]
    load_cfg = config["load"]

    now_utc = datetime.now(timezone.utc)
    run_date_utc = args.run_date or now_utc.strftime("%Y-%m-%d")
    run_id = args.run_id or now_utc.strftime("run_%Y-%m-%dT%H%M%S%fZ" if full else "run_%Y-%m-%dT%H%M%SZ")

    extract_logger = get_ingestion_logger("extract")
    load_logger = get_ingestion_logger("load")
    command_logger = load_logger if command == "load" else extract_logger
    started = time.monotonic()

    state = SessionState(lock_wait_seconds=lock_wait_seconds)
    api_client = None
    results = {}

    try:
        state.conn = get_connection(retry_config=load_cfg.get("retry"), logger=load_logger)
        storage = build_storage(config)

        if command == "init" or initialize:
            init_info = initialize_database_task(conn=state.conn, config_override=config, storage=storage)
        if command == "init":
            load_logger.info(
                "command=init | status=COMPLETED | target_schema=%s | metadata_schema=%s | bucket=%s",
                init_info["target_schema"],
                init_info["metadata_schema"],
                init_info["bucket"],
            )
            return init_info

        if command in {"extract", "all"}:
            api_client = TMDBApiClient(
                base_url=TMDB_BASE_URL,
                access_token=TMDB_ACCESS_TOKEN,
                api_config=extract_cfg.get("api") or {},
                logger=extract_logger,
            )

        stop_cm = (
            graceful_stop_signals(args.should_stop, logger=extract_logger)
            if full
            else nullcontext(args.should_stop)
        )
        with stop_cm as effective_should_stop:
            effective_args = replace(args, should_stop=effective_should_stop) if full else args
            ctx = RunContext(
                command=command,
                pipeline_name=pipeline_name,
                config=config,
                storage=storage,
                api_client=api_client,
                args=effective_args,
                mode=mode,
                full=full,
                run_id=run_id,
                run_date_utc=run_date_utc,
                update_watermark=not args.no_watermark,
                command_logger=command_logger,
                load_logger=load_logger,
            )

            if not full:
                command_logger.info(
                    "command=%s | run_id=%s | entities=%s | status=STARTED",
                    command, run_id, ",".join(entities),
                )

            if command == "load" and (planned_ids is not None or not args.run_id):
                execute_batch_loads(state, ctx, entities, planned_ids, results)
                log_summary(load_logger, command, run_id, results, started)
                return results

            for entity in entities:
                if full and results and effective_should_stop and effective_should_stop():
                    break
                if execute_entity_step(state, ctx, entity, results):
                    break

            log_summary(command_logger, command, run_id, results, started, len(entities))
            return results
    finally:
        if api_client is not None:
            api_client.close()
        close_connection_safely(state.conn)


def log_summary(logger, command, run_id, results, started, expected=None):
    counts = Counter()
    for result in results.values():
        extract = result.get("extract") or {}
        status = result["status"]
        if status == "SUCCESS":
            if extract.get("stopped"):
                status = "STOPPED"
            elif extract.get("has_remaining_ids"):
                status = "PARTIAL"
            elif (result.get("load") or {}).get("skipped"):
                status = "SKIPPED"
            else:
                status = "COMPLETED"
        counts[status] += 1
    if len(results) == 1:
        result = next(iter(results.values()))
        batch = result.get("extract") or result.get("load") or result
        run_id = batch.get("run_id", run_id)
    entities = ",".join(dict.fromkeys(key.split(":", 1)[0] for key in results))
    logger.info(
        "command=%s | entities=%s | run_id=%s | event=SUMMARY | completed=%d | stopped=%d | "
        "partial=%d | skipped=%d | busy=%d | failed=%d | dry_run=%d | unstarted=%d | elapsed_s=%.2f",
        command, entities, run_id, counts["COMPLETED"], counts["STOPPED"],
        counts["PARTIAL"], counts["SKIPPED"], counts["BUSY"], counts["FAILED"],
        counts["DRY_RUN"], (expected or len(results)) - len(results), time.monotonic() - started,
    )


def execute_step(command, entity=None, *, planned_ids=None, **options):
    result = execute_pipeline(command, [entity] if entity else [], Options(**options),
                     initialize=False, planned_ids=planned_ids, lock_wait_seconds=300 if command == "load" else 0)
    if command == "init":
        return
    failures = {k: v for k, v in result.items() if v["status"] != "SUCCESS"}
    if failures:
        raise RuntimeError(f"{command} failed: {failures}")
    return result


def scan_entity(entity, plan):
    config = load_ingestion_config()
    validate_config(config, require_api=False)
    storage = build_storage(config)
    items = discover_runs(storage, entity, plan["run_ids"],
                          parse_utc_date(plan["from_date"]), parse_utc_date(plan["to_date"]))
    matched = [item["run_id"] for item in items]
    log = get_ingestion_logger("load")
    conn = get_connection(retry_config=config["load"].get("retry"), logger=log)
    try:
        store = StateStore(conn, config["load"]["metadata_schema"])
        done = store.get_successful_runs(entity, matched)
        ids = []
        for item in items:
            rid = item["run_id"]
            if rid in done and not plan["replace"]:
                log_event(log, "SKIPPED", entity=entity, run_id=rid, mode="scan", reason="already_loaded")
                continue
            manifest = load_validated_manifest(storage, item["parquet_path"], entity=entity, run_id=rid)
            if manifest.get("mode") != "full" and plan["update_watermark"] and not plan["synced_date"]:
                checkpoint = store.get_checkpoint(rid, entity, "detail_fetch") or {}
                if not checkpoint.get("end_date"):
                    raise ValueError(f"Thiếu synced_date hoặc checkpoint cho {entity}/{rid}")
            log_event(log, "PLANNED", entity=entity, run_id=rid, mode=manifest.get("mode", "incremental"),
                      rows=manifest["total_records"], replace=plan["replace"])
            ids.append(rid)
        log.info("entity=%s | event=SUMMARY | matched=%d | planned=%d", entity, len(matched), len(ids))
        return {"entity": entity, "matched": matched if plan["run_ids"] else [], "ids": ids}
    finally:
        close_connection_safely(conn)

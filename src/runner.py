from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
import logging
import re
import time
from typing import Any, Callable
from urllib.parse import unquote

from src.config.settings import (
    TMDB_ACCESS_TOKEN,
    TMDB_BASE_URL,
    load_ingestion_config,
    validate_config,
)
from src.logger import current_context, get_ingestion_logger, log_context, log_event, redact

VALID_MODES = ("incremental", "full")
VALID_RELOAD_SCOPES = ("pending_only", "specific_runs", "date_range", "all")
RUN_ID_RE = re.compile(r"^[A-Za-z0-9_.:=-]+$")
RUN_KEY_RE = re.compile(r"^(?P<entity>[^/]+)/run_id=(?P<run_id>[^/]+)/_SUCCESS$")


class PlanError(ValueError):
    pass


def parse_entities(raw, valid_entities):
    selected = []
    for item in raw or []:
        name = str(item).strip()
        if name and name not in selected:
            selected.append(name)
    if not selected:
        raise PlanError("Param 'entities' không được rỗng")
    invalid = [name for name in selected if name not in valid_entities]
    if invalid:
        raise PlanError(f"Entity không hợp lệ: {', '.join(invalid)}")
    return selected


def parse_date(value, name):
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise PlanError(f"Param '{name}' phải có dạng YYYY-MM-DD, nhận: {text!r}") from exc


def parse_run_id(value, name="run_id"):
    text = str(value or "").strip()
    if not RUN_ID_RE.match(text):
        raise PlanError(f"Param '{name}' chứa ký tự không hợp lệ: {text!r}")
    return text


def build_api_plan(params, plan, policy, stamp, run_date):
    mode = params.get("mode")
    if mode not in VALID_MODES:
        raise PlanError("mode bắt buộc là 'incremental' hoặc 'full'")
    start = parse_date(params.get("start_date"), "start_date")
    end = parse_date(params.get("end_date"), "end_date")
    if start and start > (end or date.fromisoformat(run_date)):
        raise PlanError("start_date phải <= end_date")
    if mode == "full":
        if start or end:
            raise PlanError("Full dùng Daily ID Exports. Chọn incremental để backfill theo ngày.")
        plan["update_watermark"] = False
    elif policy == "auto":
        plan["update_watermark"] = not (start or end)
    run_id = parse_run_id(params.get("run_id") or f"tmdb_{stamp}")
    if mode == "full" and params.get("force") and params.get("run_id"):
        run_id = f"{run_id}_{stamp}"
    plan.update(
        mode=mode, start_date=start and start.isoformat(), end_date=end and end.isoformat(),
        run_date=run_date, force=bool(params.get("force")),
        run_id=run_id,
    )
    return plan


def build_parquet_plan(params, plan, policy, stop):
    if stop == "extract":
        raise PlanError("Parquet không hỗ trợ stop_after=extract")
    scope = params.get("scope", "pending_only")
    if scope not in VALID_RELOAD_SCOPES:
        raise PlanError("scope không hợp lệ")
    replace = bool(params.get("replace"))
    if scope == "pending_only" and replace:
        raise PlanError("Chọn scope khác pending_only để replace")
    ids = []
    start = end = None
    if scope == "specific_runs":
        ids = list(dict.fromkeys(parse_run_id(r, "run_ids") for r in params.get("run_ids") or []))
        if not ids:
            raise PlanError("Thiếu run_ids")
    if scope == "date_range":
        start = parse_date(params.get("from_date"), "from_date")
        end = parse_date(params.get("to_date"), "to_date")
        if not (start or end) or (start and end and start > end):
            raise PlanError("Khoảng ngày quét không hợp lệ")
    synced = parse_date(params.get("synced_date"), "synced_date") if policy == "yes" else None
    plan.update(scope=scope, run_ids=ids, replace=replace, dry_run=bool(params.get("dry_run")),
                from_date=start and start.isoformat(), to_date=end and end.isoformat(),
                synced_date=synced and synced.isoformat())
    return plan


def build_plan(params, valid_entities, stamp, run_date):
    source = params.get("source", "api")
    stop = params.get("stop_after", "gold")
    policy = params.get("update_watermark", "auto")
    if source not in ("api", "parquet") or stop not in ("extract", "bronze", "silver", "gold"):
        raise PlanError("source hoặc stop_after không hợp lệ")
    if policy not in ("auto", "yes", "no"):
        raise PlanError("update_watermark phải là auto, yes hoặc no")
    plan = {
        "source": source, "stop_after": stop,
        "entities": parse_entities(params.get("entities", valid_entities), valid_entities),
        "update_watermark": policy == "yes", "dry_run": False,
    }
    if source == "api":
        return build_api_plan(params, plan, policy, stamp, run_date)
    return build_parquet_plan(params, plan, policy, stop)


def build_bronze_inputs(plan, outputs):
    items = list(outputs)
    expected = set(plan["entities"])
    received = {item["entity"] for item in items}
    if missing := expected - received:
        step = "extract_api" if plan["source"] == "api" else "scan_minio"
        tasks = ", ".join(f"raw_layer.{entity}.{step}" for entity in sorted(missing))
        raise PlanError(f"Thiếu XCom từ {tasks}. Kiểm tra và chạy lại các task này trước plan_bronze. "
                        "Mark Success thủ công không tạo kết quả XCom.")
    if unexpected := received - expected:
        raise PlanError(f"Nhận kết quả ngoài danh sách entity đã chọn: {sorted(unexpected)}")
    if plan["source"] == "parquet":
        found = {rid for item in items for rid in item["matched"]}
        missing = set(plan["run_ids"]) - found
        if missing:
            raise PlanError(f"Không tìm thấy run_id: {sorted(missing)}")
    if plan["dry_run"] or plan["stop_after"] == "extract":
        return []
    return [
        {
            "entity": i["entity"],
            "ids": i["ids"],
            **({"effective_mode": i["effective_mode"]} if i.get("effective_mode") else {}),
        }
        for i in items
        if i["ids"]
    ]


def split_csv(values):
    items = []
    for raw in values or []:
        for part in str(raw).split(","):
            name = part.strip()
            if name and name not in items:
                items.append(name)
    return items


def discover_runs(storage, entity, run_ids=None, from_date=None, to_date=None):
    from src.common.minio_client import build_run_prefix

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
                "last_modified": last_modified,
            }
        )
    items.sort(key=lambda item: (item["last_modified"] is None, item["last_modified"], item["run_id"]))
    return items


def close_connection_safely(conn):
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass


def ensure_live_connection(conn, retry_config, logger):
    from src.common.db_client import get_connection, is_connection_alive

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
    replace=False,
    update_watermark=True,
):
    from src.common.db_client import (
        RETRYABLE_DB_ERRORS,
        compute_backoff_delay,
        get_connection,
        parse_retry_config,
    )
    from src.tasks import run_load_task

    load_cfg = config["load"]
    retry_cfg = load_cfg.get("retry") or {}
    max_retries, base_delay, max_delay, jitter = parse_retry_config(retry_cfg)

    original_conn = state.conn

    for attempt in range(max_retries + 1):
        try:
            if not state.lock_held:
                if not state.acquire_lock(pipeline_name, entity, load_logger):
                    log_event(load_logger, "BUSY", entity=entity, run_id=run_id,
                              level=logging.WARNING, reason="lock_not_reacquired")
                    return None, "BUSY"
            load_res = run_load_task(
                entity=entity,
                run_id=run_id,
                parquet_path=parquet_path,
                synced_date=synced_date,
                conn=state.conn,
                config=config,
                storage=storage,
                replace=replace,
                update_watermark=update_watermark,
            )
            if attempt:
                log_event(load_logger, "RECOVERED", entity=entity, run_id=run_id,
                          stage="DATABASE", retries=attempt)
            return load_res, "SUCCESS"
        except RETRYABLE_DB_ERRORS as exc:
            close_connection_safely(state.conn)
            state.conn = None
            state.lock_held = False
            if attempt >= max_retries:
                log_event(load_logger, "FAILED", entity=entity, run_id=run_id, stage="DATABASE",
                          level=logging.ERROR, reason="retry_exhausted", exc_info=True)
                raise
            sleep_sec = compute_backoff_delay(attempt, base_delay, max_delay, jitter)
            log_event(load_logger, "RETRYING", entity=entity, run_id=run_id, stage="DATABASE",
                      level=logging.WARNING, event="retry_scheduled", attempt=attempt + 1,
                      max_retries=max_retries, wait_s=sleep_sec,
                      error_message=str(exc), error_type=type(exc).__name__)
            time.sleep(sleep_sec)
            state.conn = get_connection(retry_config=retry_cfg, logger=load_logger)
        except BaseException:
            if state.conn is not original_conn:
                close_connection_safely(state.conn)
                state.conn = None
                state.lock_held = False
            raise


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
        from src.common.db_client import try_acquire_entity_lock, wait_for_entity_lock

        self.lock_held = try_acquire_entity_lock(self.conn, pipeline_name, entity)
        if not self.lock_held and self.lock_wait_seconds > 0:
            log_event(logger, "WAITING", entity=entity, reason="lock_held", timeout_s=self.lock_wait_seconds)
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
    full: bool
    run_id: str
    run_date_utc: str
    update_watermark: bool
    command_logger: Any
    load_logger: Any


@contextmanager
def acquire_entity_session_lock(state, ctx, entity, busy_logger, results):
    from src.common.db_client import release_entity_lock

    retry_cfg = ctx.config["load"].get("retry")
    state.conn = ensure_live_connection(state.conn, retry_cfg, ctx.load_logger)
    if not state.acquire_lock(ctx.pipeline_name, entity, busy_logger):
        results[entity] = {"status": "BUSY", "entity": entity, "run_id": ctx.run_id}
        log_event(busy_logger, "BUSY", entity=entity, run_id=ctx.run_id,
                  level=logging.WARNING, reason="lock_held")
        yield False
        return
    try:
        yield True
    finally:
        if state.lock_held:
            release_entity_lock(state.conn, ctx.pipeline_name, entity)
            state.lock_held = False


def execute_full_pipeline(entities, args, config, initialize):
    extracted = execute_pipeline("extract", entities, args, config=config, initialize=initialize)
    if any(result["status"] != "SUCCESS" for result in extracted.values()):
        return extracted
    for entity, result in extracted.items():
        ext = result["extract"]
        ids = ext.get("load_ids", [ext["run_id"]])
        if not ids:
            continue
        no_watermark = ext.get("effective_mode") != "incremental"
        loaded = execute_pipeline("load", [entity], Options(no_watermark=no_watermark),
                         config=config, initialize=False, planned_ids=ids)
        result["loads"] = loaded
        if any(item["status"] != "SUCCESS" for item in loaded.values()):
            result["status"] = "FAILED"
    return extracted


def load_one_pending_batch(state, ctx, item, results):
    from src.common.db_client import is_connection_alive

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
        log_event(ctx.load_logger, "FAILED", entity=item["entity"], run_id=item["run_id"],
                  level=logging.ERROR, exc_info=True, phase="load_pending")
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
        log_event(ctx.load_logger, "BUSY", entity=item["entity"], run_id=item["run_id"],
                  level=logging.WARNING, reason="lost_lock")
        return True

    results[item_key] = {"status": "SUCCESS", "load": load_res}
    return False


def execute_batch_loads(state, ctx, entities, planned_ids, results):
    from src.common.minio_client import build_run_prefix
    from src.load.state_store import StateStore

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
                log_event(ctx.load_logger, "SKIPPED", entity=entity, reason="no_pending_batches")
                continue

            total_batches = len(pending_items)
            log_event(ctx.load_logger, "PLANNED", entity=entity, source=source_label, batches=total_batches)
            for batch, item in enumerate(pending_items, start=1):
                with log_context(entity=entity, batch_id=item["run_id"], batch=batch, total_batches=total_batches):
                    if load_one_pending_batch(state, ctx, item, results):
                        break


def execute_entity_step(state, ctx, entity, results):
    from src.common.db_client import is_connection_alive
    from src.load.state_store import StateStore
    from src.tasks import reset_extract, run_extract_task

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
                    config=ctx.config,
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

            load_res, status = run_load_on_state(
                state=state,
                pipeline_name=ctx.pipeline_name,
                entity=entity,
                run_id=ctx.run_id,
                parquet_path=ext_res["parquet_path"] if ext_res else None,
                synced_date=ctx.args.synced_date or (ext_res and ext_res["window_end_date"]),
                config=ctx.config,
                storage=ctx.storage,
                load_logger=ctx.load_logger,
                replace=ctx.args.replace,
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
        log_event(ctx.command_logger, "FAILED", entity=entity, run_id=ctx.run_id, command=ctx.command,
                  level=logging.ERROR, exc_info=True)
        return bool(ctx.full)
    return False


def execute_pipeline(command, entities, args, *, config=None, initialize=True, planned_ids=None, lock_wait_seconds=0):
    if command not in {"init", "reset", "extract", "load", "all"}:
        raise ValueError(f"Unknown operation: {command}")
    config = config or load_ingestion_config()
    mode = args.mode or config["extract"]["default_mode"]
    full = command in {"extract", "all"} and mode == "full"
    pipeline_name = (config.get("pipeline") or {}).get("name") or "tmdb_elt_pipeline"
    now_utc = datetime.now(timezone.utc)
    run_date_utc = args.run_date or now_utc.strftime("%Y-%m-%d")
    run_id = args.run_id or now_utc.strftime("run_%Y-%m-%dT%H%M%S%fZ" if full else "run_%Y-%m-%dT%H%M%SZ")
    parent = current_context()
    nested = parent.get("command") == "all"
    if nested and command == "extract":
        run_id = parent["run_id"]
    standalone = not nested and not parent.get("dag_run_id")
    execution_id = parent.get("run_id") or run_id
    with log_context(pipeline=pipeline_name, run_id=execution_id, command=command,
                     entity=entities[0] if len(entities) == 1 else None,
                     mode=mode if command in {"extract", "all"} else None):
        logger = get_ingestion_logger("pipeline")
        started = time.monotonic()
        if standalone:
            log_event(logger, "STARTED", event="pipeline_started")
        try:
            if not nested:
                log_event(logger, "CONFIGURED", stage="CONFIG", entities=",".join(entities))
                validate_config(config, require_api=command in {"extract", "all"})
            if full and command == "all":
                results = execute_full_pipeline(entities, args, config, initialize)
            else:
                results = execute(command, entities, args, config, initialize, planned_ids, lock_wait_seconds,
                                  pipeline_name, full, run_date_utc, run_id)
        except Exception:
            log_event(logger, "FAILED", stage=command.upper(), level=logging.ERROR, exc_info=True)
            log_summary(logger, command, {"pipeline": {"status": "FAILED"}}, started, end=standalone)
            raise
        expected = None if command == "load" else len(entities)
        summary = {"init": {"status": "SUCCESS"}} if command == "init" else results
        log_summary(logger, command, summary, started, expected, end=standalone)
        return results


def execute(command, entities, args, config, initialize, planned_ids, lock_wait_seconds,
            pipeline_name, full, run_date_utc, run_id):
    from src.common.db_client import get_connection
    from src.extract.api_client import TMDBApiClient
    from src.tasks import build_storage, initialize_database_task

    extract_cfg = config["extract"]
    load_cfg = config["load"]
    extract_logger = get_ingestion_logger("extract")
    load_logger = get_ingestion_logger("load")
    command_logger = load_logger if command == "load" else extract_logger
    state = SessionState(lock_wait_seconds=lock_wait_seconds)
    api_client = None
    results = {}

    try:
        state.conn = get_connection(retry_config=load_cfg.get("retry"), logger=load_logger)
        storage = build_storage(config)

        if command == "init" or initialize:
            init_info = initialize_database_task(conn=state.conn, config=config, storage=storage)
        if command == "init":
            log_event(load_logger, "COMPLETED", stage="INIT", target_schema=init_info["target_schema"],
                      metadata_schema=init_info["metadata_schema"], bucket=init_info["bucket"])
            return init_info

        if command in {"extract", "all"}:
            api_client = TMDBApiClient(
                base_url=TMDB_BASE_URL,
                access_token=TMDB_ACCESS_TOKEN,
                api_config=extract_cfg.get("api") or {},
                logger=extract_logger,
            )

        ctx = RunContext(
            command=command,
            pipeline_name=pipeline_name,
            config=config,
            storage=storage,
            api_client=api_client,
            args=args,
            full=full,
            run_id=run_id,
            run_date_utc=run_date_utc,
            update_watermark=not args.no_watermark,
            command_logger=command_logger,
            load_logger=load_logger,
        )

        if command == "load" and (planned_ids is not None or not args.run_id):
            execute_batch_loads(state, ctx, entities, planned_ids, results)
            return results

        for entity in entities:
            if full and results and args.should_stop and args.should_stop():
                break
            with log_context(entity=entity):
                if execute_entity_step(state, ctx, entity, results):
                    break

        return results
    finally:
        if api_client is not None:
            api_client.close()
        close_connection_safely(state.conn)


def log_summary(logger, command, results, started, expected=None, *, end=True):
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
    duration_s = round(time.monotonic() - started, 3)
    unstarted = max(0, (expected or 0) - len(results))
    status = next((s for s in ("FAILED", "BUSY", "STOPPED", "PARTIAL") if counts[s]), "SUCCESS")
    if status == "SUCCESS" and unstarted:
        status = "STOPPED"
    level = {"FAILED": logging.ERROR, "BUSY": logging.WARNING}.get(status, logging.INFO)
    details = {key.lower(): counts[key] for key in ("COMPLETED", "STOPPED", "PARTIAL", "SKIPPED", "BUSY", "FAILED")}
    details.update(command=command, unstarted=unstarted, duration_s=duration_s,
                   entities=list(dict.fromkeys(key.split(":", 1)[0] for key in results)))
    if command in {"load", "all"}:
        loads = [item for result in results.values() for item in [result, *result.get("loads", {}).values()]]
        details["rows_loaded"] = sum(item.get("load", {}).get("records_loaded", 0) for item in loads)
    extracts = [item["extract"] for item in results.values() if "extract" in item]
    if any("processed_in_run" in ext for ext in extracts):
        details["processed_in_run"] = sum(ext.get("processed_in_run", 0) for ext in extracts)
        details["remaining"] = sum(ext.get("remaining_ids_count", 0) for ext in extracts)
    log_event(logger, status, stage="SUMMARY", event="summary", level=level, **details)
    if end:
        log_event(logger, status, stage="PIPELINE", event="pipeline_ended", level=level, duration_s=duration_s)


def execute_step(command, entity=None, *, planned_ids=None, **options):
    result = execute_pipeline(command, [entity] if entity else [], Options(**options),
                     initialize=False, planned_ids=planned_ids, lock_wait_seconds=300 if command == "load" else 0)
    if command == "init":
        return
    failures = {k: v for k, v in result.items() if v["status"] != "SUCCESS"}
    if failures:
        raise RuntimeError(f"{command} failed: {redact(failures)}")
    return result


def scan_entity(entity, plan):
    from src.common.db_client import get_connection
    from src.common.parquet_io import load_validated_manifest
    from src.extract.extract_tmdb import parse_utc_date
    from src.load.state_store import StateStore
    from src.tasks import build_storage

    started = time.monotonic()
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
        done = set() if plan["replace"] else store.get_successful_runs(entity, matched)
        pending_only = plan["scope"] == "pending_only"
        ids = []
        for item in items:
            rid = item["run_id"]
            if rid in done:
                if not pending_only:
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
        log_event(log, "COMPLETED", stage="SUMMARY", command="scan", entity=entity, event="summary",
                  matched=len(ids) if pending_only else len(matched), planned=len(ids),
                  duration_s=round(time.monotonic() - started, 3))
        return {"entity": entity, "matched": matched if plan["run_ids"] else [], "ids": ids}
    finally:
        close_connection_safely(conn)

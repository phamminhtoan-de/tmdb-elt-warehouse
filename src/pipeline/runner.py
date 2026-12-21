from datetime import datetime, timezone
from dataclasses import dataclass
import time

from src.extract.minio_writer import run_prefix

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
    release_entity_lock,
    try_acquire_entity_lock,
)
from src.logger import get_ingestion_logger
from src.load.state_store import StateStore
from src.pipeline.tasks import build_storage, init_db_task, reset_extract, run_extract_task, run_load_task
from src.pipeline.discovery import discover_runs, split_csv
from src.extract.extractor import parse_utc_date
from src.common.validators import read_and_validate_manifest


def _resolve_load_parquet_path(conn, metadata_schema, run_id, entity, parquet_path_override):
    if parquet_path_override:
        return parquet_path_override
    store = StateStore(conn, metadata_schema=metadata_schema)
    cp = store.get_checkpoint(run_id, entity, "detail_fetch")
    if cp and cp.get("parquet_path"):
        return cp["parquet_path"]
    raise ValueError(
        f"Không tìm thấy checkpoint detail_fetch cho entity={entity!r}, run_id={run_id!r}. "
        "Hãy truyền --parquet-path s3://... hoặc chạy extract trước."
    )


def _safe_close_conn(conn):
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass


def _ensure_live_conn(conn, retry_config, logger):
    if is_connection_alive(conn):
        return conn
    _safe_close_conn(conn)
    return get_connection(retry_config=retry_config, logger=logger)


def _run_load_with_session_lock(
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
    load_cfg = config["load"]
    retry_cfg = load_cfg.get("retry") or {}
    max_retries = int(retry_cfg.get("max_retries", 3))
    base_delay = float(retry_cfg.get("base_delay_seconds", 1.0))
    max_delay = float(retry_cfg.get("max_delay_seconds", 15.0))
    jitter = bool(retry_cfg.get("jitter", True))

    active_conn = conn
    lock_held = True
    current_parquet = parquet_path

    for attempt in range(max_retries + 1):
        try:
            if not lock_held:
                if not try_acquire_entity_lock(active_conn, pipeline_name, entity):
                    load_logger.warning(
                        "BUSY | entity=%s | run_id=%s | không lấy lại được khóa sau khi mất session",
                        entity,
                        run_id,
                    )
                    return None, "BUSY", active_conn, False
                lock_held = True
            if resolve_parquet_from_checkpoint or not current_parquet:
                current_parquet = _resolve_load_parquet_path(
                    conn=active_conn,
                    metadata_schema=load_cfg["metadata_schema"],
                    run_id=run_id,
                    entity=entity,
                    parquet_path_override=parquet_path if not resolve_parquet_from_checkpoint else None,
                )
            load_res = run_load_task(
                entity=entity,
                run_id=run_id,
                parquet_path=current_parquet,
                synced_date=synced_date,
                conn=active_conn,
                config_override=config,
                storage=storage,
                replace=replace,
                update_watermark=update_watermark,
            )
            return load_res, "SUCCESS", active_conn, lock_held
        except RETRYABLE_DB_ERRORS as exc:
            _safe_close_conn(active_conn)
            active_conn = None
            lock_held = False
            if attempt >= max_retries:
                load_logger.error(
                    "Hết số lần retry load giữ khóa cho %s (run_id=%s): %s",
                    entity,
                    run_id,
                    exc,
                )
                raise
            sleep_sec = compute_backoff_delay(attempt, base_delay, max_delay, jitter)
            load_logger.warning(
                "Mất session giữ khóa khi load %s (lần %d/%d), mở kết nối mới sau %.2fs: %s",
                entity,
                attempt + 1,
                max_retries,
                sleep_sec,
                exc,
            )
            time.sleep(sleep_sec)
            active_conn = get_connection(retry_config=retry_cfg, logger=load_logger)
        except BaseException:
            if active_conn is not conn:
                _safe_close_conn(active_conn)
            raise


@dataclass(frozen=True)
class Options:
    run_id: str | None = None
    run_date: str | None = None
    mode: str | None = None
    start_date: str | None = None
    end_date: str | None = None
    parquet_path: str | None = None
    synced_date: str | None = None
    all_pending: bool = False
    force: bool = False
    replace: bool = False
    dry_run: bool = False
    discover_from_minio: bool = False
    from_date: str | None = None
    to_date: str | None = None
    no_watermark: bool = False


def execute(command, entities, args, *, config=None, initialize=True, planned_ids=None):
    """Execute under per-entity session locks, independently of CLI and Airflow."""
    if command not in {"init", "reset", "extract", "load", "all"}:
        raise ValueError(f"Unknown operation: {command}")
    config = config or load_ingestion_config()
    validate_config(config, require_api=command in {"extract", "all"})
    pipeline_name = (config.get("pipeline") or {}).get("name") or "tmdb_elt_pipeline"
    extract_cfg = config["extract"]
    load_cfg = config["load"]
    discover_run_ids = split_csv([args.run_id]) if args.discover_from_minio and args.run_id else []
    discover_from = parse_utc_date(args.from_date)
    discover_to = parse_utc_date(args.to_date)
    # Replay theo MinIO chỉ dịch watermark khi người dùng chỉ định rõ --synced-date.
    update_watermark = not args.no_watermark and not (
        args.discover_from_minio and args.synced_date is None
    )

    now_utc = datetime.now(timezone.utc)
    run_date_utc = args.run_date or now_utc.strftime("%Y-%m-%d")
    run_id = args.run_id or now_utc.strftime("run_%Y-%m-%dT%H%M%SZ")

    extract_logger = get_ingestion_logger("extract")
    load_logger = get_ingestion_logger("load")

    conn = None
    api_client = None
    results = {}

    try:
        conn = get_connection(retry_config=load_cfg.get("retry"), logger=load_logger)
        storage = build_storage(config)

        if command == "init" or (initialize and not args.dry_run):
            init_info = init_db_task(conn=conn, config_override=config, storage=storage)
        if command == "init":
            load_logger.info(
                "Hoàn tất init | target_schema=%s | metadata_schema=%s | bucket=%s",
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

        extract_logger.info(
            "Bắt đầu pipeline | command=%s | run_id=%s | entities=%s",
            command,
            run_id,
            entities,
        )

        if command == "load" and (planned_ids is not None or args.all_pending or args.discover_from_minio):
            pending_label = "discover" if planned_ids is not None or args.discover_from_minio else "all-pending"
            for entity in entities:
                lock_held = False
                try:
                    conn = _ensure_live_conn(conn, load_cfg.get("retry"), load_logger)
                    if not try_acquire_entity_lock(conn, pipeline_name, entity):
                        results[entity] = {"status": "BUSY", "entity": entity, "run_id": run_id}
                        load_logger.warning(
                            "BUSY | entity=%s | run_id=%s | khóa entity đang được tiến trình khác giữ",
                            entity,
                            run_id,
                        )
                        continue
                    lock_held = True

                    if planned_ids is not None:
                        pending_items = [
                            {"entity": entity, "run_id": rid, "end_date": None,
                             "parquet_path": storage.build_uri(run_prefix(entity, rid))}
                            for rid in planned_ids
                        ]
                    elif args.discover_from_minio:
                        pending_items = discover_runs(
                            storage,
                            entity,
                            run_ids=discover_run_ids,
                            from_date=discover_from,
                            to_date=discover_to,
                        )
                    else:
                        pending_items = StateStore(
                            conn, metadata_schema=load_cfg["metadata_schema"]
                        ).get_pending_load_checkpoints(entities=[entity])
                    if args.dry_run and args.discover_from_minio and not args.replace:
                        store = StateStore(conn, load_cfg["metadata_schema"])
                        done = store.successful_runs(entity, [i["run_id"] for i in pending_items])
                        for rid in done:
                            load_logger.info("DRY-RUN skip %s %s (SUCCESS)", entity, rid)
                        pending_items = [i for i in pending_items if i["run_id"] not in done]
                    if not pending_items:
                        load_logger.info("Không có batch extract nào đang chờ load cho %s.", entity)
                        continue

                    load_logger.info(
                        "Tìm thấy %d batch extract (%s) cho %s.",
                        len(pending_items),
                        pending_label,
                        entity,
                    )
                    for item in pending_items:
                        item_key = f"{item['entity']}:{item['run_id']}"
                        if args.dry_run:
                            try:
                                manifest = read_and_validate_manifest(
                                    storage,
                                    item["parquet_path"],
                                    entity=item["entity"],
                                    run_id=item["run_id"],
                                )
                                results[item_key] = {
                                    "status": "DRY_RUN",
                                    "entity": item["entity"],
                                    "run_id": item["run_id"],
                                    "parquet_path": item["parquet_path"],
                                    "total_records": int(manifest["total_records"]),
                                    "parts": len(manifest["parts"]),
                                }
                                load_logger.info(
                                    "DRY-RUN sẽ nạp %s | run_id=%s | rows=%d | parts=%d | %s",
                                    item["entity"],
                                    item["run_id"],
                                    int(manifest["total_records"]),
                                    len(manifest["parts"]),
                                    item["parquet_path"],
                                )
                            except Exception as exc:
                                results[item_key] = {"status": "FAILED", "error": str(exc)}
                                load_logger.exception("DRY-RUN lỗi manifest %s", item_key)
                            continue
                        try:
                            load_res, status, conn, lock_held = _run_load_with_session_lock(
                                conn=conn,
                                pipeline_name=pipeline_name,
                                entity=item["entity"],
                                run_id=item["run_id"],
                                parquet_path=item["parquet_path"],
                                synced_date=args.synced_date or item["end_date"],
                                config=config,
                                storage=storage,
                                load_logger=load_logger,
                                replace=args.replace,
                                update_watermark=update_watermark,
                            )
                            if status == "BUSY":
                                results[item_key] = {
                                    "status": "BUSY",
                                    "entity": item["entity"],
                                    "run_id": item["run_id"],
                                }
                                load_logger.warning(
                                    "BUSY | entity=%s | run_id=%s | dừng load pending do mất khóa",
                                    item["entity"],
                                    item["run_id"],
                                )
                                break
                            results[item_key] = {"status": "SUCCESS", "load": load_res}
                            load_logger.info(
                                "Xong Load %s (run_id=%s) | loaded=%d | skipped=%s | synced_date=%s",
                                item["entity"],
                                item["run_id"],
                                load_res["records_loaded"],
                                load_res["skipped"],
                                load_res["synced_date"],
                            )
                        except Exception as exc:
                            results[item_key] = {"status": "FAILED", "error": str(exc)}
                            load_logger.exception(
                                "Lỗi load pending %s | run_id=%s",
                                item["entity"],
                                item["run_id"],
                            )
                            if not is_connection_alive(conn):
                                lock_held = False
                                break
                finally:
                    if lock_held:
                        release_entity_lock(conn, pipeline_name, entity)

            succeeded = [k for k, r in results.items() if r.get("status") == "SUCCESS"]
            busy = [k for k, r in results.items() if r.get("status") == "BUSY"]
            failed = [k for k, r in results.items() if r.get("status") == "FAILED"]
            load_logger.info(
                "Tổng kết load --all-pending | success=%d | busy=%d (%s) | failed=%d (%s)",
                len(succeeded),
                len(busy),
                ", ".join(busy) if busy else "none",
                len(failed),
                ", ".join(failed) if failed else "none",
            )
            return results

        for entity in entities:
            lock_held = False
            try:
                conn = _ensure_live_conn(conn, load_cfg.get("retry"), load_logger)
                if not try_acquire_entity_lock(conn, pipeline_name, entity):
                    results[entity] = {"status": "BUSY", "entity": entity, "run_id": run_id}
                    extract_logger.warning(
                        "BUSY | entity=%s | run_id=%s | khóa entity đang được tiến trình khác giữ",
                        entity,
                        run_id,
                    )
                    continue
                lock_held = True

                if command == "reset":
                    reset_extract(StateStore(conn, load_cfg["metadata_schema"]), storage, entity, run_id)
                    results[entity] = {"status": "SUCCESS"}
                    continue

                ext_res = None
                if command in {"extract", "all"}:
                    ext_res = run_extract_task(
                        entity=entity,
                        run_id=run_id,
                        run_date_utc=run_date_utc,
                        mode=args.mode,
                        start_date=args.start_date,
                        end_date=args.end_date,
                        api_client=api_client,
                        conn=conn,
                        config_override=config,
                        storage=storage,
                        force=args.force,
                    )
                    results[entity] = {"status": "SUCCESS", "extract": ext_res}
                    extract_logger.info(
                        "Xong Extract %s | rows=%d | soft_deleted=%d | window=%s..%s | uri=%s",
                        entity,
                        ext_res["record_count"],
                        ext_res["soft_deleted_count"],
                        ext_res["window_start_date"],
                        ext_res["window_end_date"],
                        ext_res["parquet_path"],
                    )
                    if command == "extract":
                        continue
                    if not is_connection_alive(conn):
                        lock_held = False
                        raise RuntimeError(f"Mất session giữ khóa sau extract {entity} ({run_id})")

                path = ext_res["parquet_path"] if ext_res else _resolve_load_parquet_path(
                    conn, load_cfg["metadata_schema"], run_id, entity, args.parquet_path
                )
                load_res, status, conn, lock_held = _run_load_with_session_lock(
                    conn=conn, pipeline_name=pipeline_name, entity=entity, run_id=run_id,
                    parquet_path=path,
                    synced_date=args.synced_date or (ext_res and ext_res["window_end_date"]),
                    config=config, storage=storage, load_logger=load_logger,
                    resolve_parquet_from_checkpoint=ext_res is None and args.parquet_path is None,
                    replace=args.replace or args.force, update_watermark=update_watermark,
                )
                if status == "BUSY":
                    results[entity] = {"status": "BUSY", "entity": entity, "run_id": run_id}
                    continue
                results[entity] = {"status": "SUCCESS", "load": load_res}
                if ext_res:
                    results[entity]["extract"] = ext_res
                load_logger.info(
                    "Xong Load %s | loaded=%d | skipped=%s | synced_date=%s",
                    entity, load_res["records_loaded"], load_res["skipped"], load_res["synced_date"],
                )
            except Exception as exc:
                results[entity] = {"status": "FAILED", "error": str(exc)}
                extract_logger.exception(
                    "Lỗi %s entity %s | run_id=%s",
                    command,
                    entity,
                    run_id,
                )
            finally:
                if lock_held:
                    release_entity_lock(conn, pipeline_name, entity)

        succeeded = [e for e, r in results.items() if r.get("status") == "SUCCESS"]
        busy = [e for e, r in results.items() if r.get("status") == "BUSY"]
        failed = [e for e, r in results.items() if r.get("status") == "FAILED"]
        extract_logger.info(
            "Tổng kết %s | run_id=%s | success=%d/%d | busy=%d (%s) | failed=%d (%s)",
            command,
            run_id,
            len(succeeded),
            len(entities),
            len(busy),
            ", ".join(busy) if busy else "none",
            len(failed),
            ", ".join(failed) if failed else "none",
        )
        return results
    finally:
        if api_client is not None:
            api_client.close()
        _safe_close_conn(conn)


def execute_step(command, entity=None, *, planned_ids=None, **options):
    """Raise on failed or busy work so the orchestrator can retry the task."""
    result = execute(command, [entity] if entity else [], Options(**options),
                     initialize=False, planned_ids=planned_ids)
    if command == "init":
        return
    failures = {k: v for k, v in result.items() if v["status"] != "SUCCESS"}
    if failures:
        raise RuntimeError(f"{command} failed: {failures}")
    return result


def scan_entity(entity, plan):
    """Preview MinIO without DDL or writes. Return IDs only, never Parquet data."""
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
        done = store.successful_runs(entity, matched)
        ids = []
        for item in items:
            rid = item["run_id"]
            if rid in done and not plan["replace"]:
                log.info("SKIP %s %s (SUCCESS)", entity, rid)
                continue
            manifest = read_and_validate_manifest(storage, item["parquet_path"], entity=entity, run_id=rid)
            if plan["update_watermark"] and not plan["synced_date"]:
                checkpoint = store.get_checkpoint(rid, entity, "detail_fetch") or {}
                if not checkpoint.get("end_date"):
                    raise ValueError(f"Thiếu synced_date hoặc checkpoint cho {entity}/{rid}")
            log.info("PLAN %s %s rows=%s replace=%s", entity, rid, manifest["total_records"], plan["replace"])
            ids.append(rid)
        log.info("%s: matched=%d planned=%d", entity, len(matched), len(ids))
        return {"entity": entity, "matched": matched if plan["run_ids"] else [], "ids": ids}
    finally:
        _safe_close_conn(conn)

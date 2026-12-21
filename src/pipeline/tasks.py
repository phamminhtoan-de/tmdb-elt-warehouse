from contextlib import ExitStack

from src.config.settings import (
    INGESTION_CONFIG_PATH,
    MINIO_ACCESS_KEY,
    MINIO_BUCKET,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
    MINIO_SECURE,
    SQL_INIT_PATH,
    TMDB_ACCESS_TOKEN,
    TMDB_BASE_URL,
    load_ingestion_config,
)
from src.extract.api_client import TMDBApiClient
from src.extract.extractor import (
    extract_entity,
    parse_utc_date,
    utc_today,
)
from src.extract.minio_writer import run_prefix
from src.load.connections import get_connection, init_metadata_and_targets, run_transaction_with_retry
from src.load.loader import load_parquet_to_target
from src.logger import get_ingestion_logger, log_event
from src.common.minio_client import MinioStorage, is_s3_uri
from src.load.state_store import StateStore
from src.common.validators import (
    read_and_validate_manifest,
    validate_required_entities,
    validate_run_parquet_dataset,
)


def load_validated_config(config_path, config_override):
    config = config_override if config_override is not None else load_ingestion_config(config_path)
    validate_required_entities(config)
    return config


def reuse_completed_extract(
    entity,
    run_id,
    detail_cp,
    active_storage,
    allow_zero,
    parsed_start,
    parsed_end,
    run_date_utc,
    extract_logger,
):
    run_uri = detail_cp["parquet_path"]
    verified = validate_run_parquet_dataset(
        active_storage,
        run_uri,
        entity=entity,
        run_id=run_id,
        allow_zero_records=allow_zero,
    )
    explicit_run_date = parse_utc_date(run_date_utc)
    synced = parse_utc_date(detail_cp.get("end_date")) or parsed_end or explicit_run_date
    if synced is None:
        raise ValueError(
            f"Thiếu checkpoint end_date hoặc ngày chạy để xác định end_date cho {entity}"
        )
    window_start = parse_utc_date(detail_cp.get("start_date")) or parsed_start or synced
    log_event(extract_logger, "REUSED", entity=entity, run_id=run_id,
              mode=verified["manifest"].get("mode", "incremental"), uri=run_uri)
    return {
        "entity": entity,
        "run_id": run_id,
        "parquet_path": run_uri,
        "record_count": int(verified["record_count"]),
        "soft_deleted_count": int(verified["soft_deleted_count"]),
        "window_start_date": window_start.isoformat(),
        "window_end_date": synced.isoformat(),
    }


def build_storage(config):
    storage_cfg = (config.get("extract") or {}).get("storage") or {}
    bucket = storage_cfg.get("bucket") or MINIO_BUCKET
    return MinioStorage(
        endpoint=MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        bucket=bucket,
        secure=MINIO_SECURE,
    )


def init_db_task(
    config_path=INGESTION_CONFIG_PATH,
    conn=None,
    config_override=None,
    storage=None,
):
    config = load_validated_config(config_path, config_override)
    load_cfg = config["load"]
    storage_cfg = (config.get("extract") or {}).get("storage") or {}
    load_logger = get_ingestion_logger("load")

    with ExitStack() as stack:
        if conn is None:
            conn = get_connection(retry_config=load_cfg.get("retry"), logger=load_logger)
            stack.callback(conn.close)

        active_storage = storage if storage is not None else build_storage(config)

        init_metadata_and_targets(
            conn,
            sql_path=SQL_INIT_PATH,
            target_schema=load_cfg["target_schema"],
            metadata_schema=load_cfg["metadata_schema"],
        )
        active_storage.ensure_bucket(retention_days=storage_cfg.get("retention_days"))
        return {
            "target_schema": load_cfg["target_schema"],
            "metadata_schema": load_cfg["metadata_schema"],
            "bucket": active_storage.bucket,
        }


def reset_extract(store, storage, entity, run_id):
    store.reset_run(run_id, entity)
    storage.remove(f"{run_prefix(entity, run_id)}_SUCCESS")


def _validate_extract_mode_conflict(full, entity, parsed_start, parsed_end, resume_cps):
    if full and (parsed_start or parsed_end):
        raise ValueError("Full dùng ID export. Hãy dùng incremental để chọn khoảng ngày.")
    if full and entity != "movie_genres" and resume_cps and "full_ids" not in resume_cps:
        raise ValueError("Run ID đã dùng cho incremental")
    if not full and "full_ids" in resume_cps:
        raise ValueError("Run ID đã dùng cho full")


def _prepare_extract_state(
    store, active_storage, entity, run_id, full, force, parsed_start, parsed_end, extract_logger
):
    resume_cps = store.get_entity_checkpoints(run_id, entity)
    _validate_extract_mode_conflict(full, entity, parsed_start, parsed_end, resume_cps)
    if force and not full:
        extract_logger.warning(
            "entity=%s | run_id=%s | mode=incremental | status=RESETTING | force=True",
            entity,
            run_id,
        )
        reset_extract(store, active_storage, entity, run_id)
        return {}
    return resume_cps


def _finalize_extract_result(entity, run_id, result, active_storage, allow_zero, *, full):
    if full and "load_ids" in result:
        return {"entity": entity, **result}

    validate_run_parquet_dataset(
        active_storage,
        result["parquet_path"],
        entity=entity,
        run_id=run_id,
        expected_count=result["record_count"],
        allow_zero_records=allow_zero,
    )
    return {
        "entity": entity,
        "run_id": run_id,
        "parquet_path": str(result["parquet_path"]),
        "record_count": int(result["record_count"]),
        "soft_deleted_count": int(result["soft_deleted_count"]),
        "window_start_date": result["window_start_date"].isoformat(),
        "window_end_date": result["window_end_date"].isoformat(),
    }


def _resolve_load_synced_date(store, entity, run_id, synced_date, update_watermark):
    if not update_watermark:
        return None
    parsed_synced_date = parse_utc_date(synced_date)
    if parsed_synced_date is None:
        cp = store.get_checkpoint(run_id, entity, "detail_fetch") or {}
        parsed_synced_date = parse_utc_date(cp.get("end_date"))
    if parsed_synced_date is None:
        raise ValueError("Thiếu 'synced_date' hoặc checkpoint Extract hợp lệ (YYYY-MM-DD UTC)")
    return parsed_synced_date


def run_extract_task(
    entity,
    run_id,
    run_date_utc=None,
    mode=None,
    start_date=None,
    end_date=None,
    config_path=INGESTION_CONFIG_PATH,
    api_client=None,
    conn=None,
    config_override=None,
    storage=None,
    force=False,
    should_stop=lambda: False,
    should_yield=lambda: False,
):
    config = load_validated_config(config_path, config_override)
    extract_cfg = config["extract"]
    load_cfg = config["load"]

    if entity not in extract_cfg["entities"]:
        raise ValueError(f"Entity không hợp lệ: {entity!r}")

    effective_mode = mode or extract_cfg["default_mode"]
    if effective_mode not in {"incremental", "full"}:
        raise ValueError(f"Chế độ không hợp lệ: {effective_mode!r}")

    effective_run_date = (parse_utc_date(run_date_utc) or utc_today()).strftime("%Y-%m-%d")
    parsed_start = parse_utc_date(start_date)
    parsed_end = parse_utc_date(end_date)
    allow_zero = bool((extract_cfg.get("validation") or {}).get("allow_zero_records", True))

    extract_logger = get_ingestion_logger("extract")
    load_logger = get_ingestion_logger("load")

    with ExitStack() as stack:
        if conn is None:
            conn = get_connection(retry_config=load_cfg.get("retry"), logger=load_logger)
            stack.callback(conn.close)

        if api_client is None:
            api_client = TMDBApiClient(
                base_url=TMDB_BASE_URL,
                access_token=TMDB_ACCESS_TOKEN,
                api_config=extract_cfg.get("api") or {},
                logger=extract_logger,
            )
            stack.callback(api_client.close)

        active_storage = storage if storage is not None else build_storage(config)

        store = StateStore(conn, metadata_schema=load_cfg["metadata_schema"])
        full = effective_mode == "full"
        resume_cps = _prepare_extract_state(
            store, active_storage, entity, run_id, full, force, parsed_start, parsed_end, extract_logger
        )
        detail_cp = resume_cps.get("detail_fetch")

        if (
            "full_ids" not in resume_cps
            and detail_cp is not None
            and detail_cp.get("status") == "COMPLETED"
            and is_s3_uri(detail_cp.get("parquet_path"))
        ):
            return reuse_completed_extract(
                entity=entity,
                run_id=run_id,
                detail_cp=detail_cp,
                active_storage=active_storage,
                allow_zero=allow_zero,
                parsed_start=parsed_start,
                parsed_end=parsed_end,
                run_date_utc=run_date_utc,
                extract_logger=extract_logger,
            )

        watermark_date = None if full else store.get_watermark(entity)
        result = extract_entity(
            entity=entity,
            run_id=run_id,
            run_date_utc=effective_run_date,
            config=config,
            api_client=api_client,
            state_store=store,
            watermark_date=watermark_date,
            mode=effective_mode,
            storage=active_storage,
            start_date_override=parsed_start,
            end_date_override=parsed_end,
            resume_cps=resume_cps,
            logger=extract_logger,
            force=force,
            should_stop=should_stop,
            should_yield=should_yield,
        )
        return _finalize_extract_result(
            entity, run_id, result, active_storage, allow_zero, full=full
        )


def run_load_task(
    entity,
    run_id,
    parquet_path,
    synced_date=None,
    config_path=INGESTION_CONFIG_PATH,
    conn=None,
    config_override=None,
    storage=None,
    replace=False,
    update_watermark=True,
):
    config = load_validated_config(config_path, config_override)
    extract_cfg = config["extract"]
    load_cfg = config["load"]

    if entity not in load_cfg["entities"]:
        raise ValueError(f"Entity không hợp lệ: {entity!r}")

    if not is_s3_uri(parquet_path):
        raise ValueError("Thiếu MinIO URI 'parquet_path' hợp lệ (s3://...)")

    active_storage = storage if storage is not None else build_storage(config)
    allow_zero = bool((extract_cfg.get("validation") or {}).get("allow_zero_records", True))
    manifest = read_and_validate_manifest(
        active_storage, parquet_path, allow_zero_records=allow_zero, entity=entity, run_id=run_id
    )

    load_logger = get_ingestion_logger("load")

    if manifest.get("mode") == "full":
        update_watermark = False

    def execute_load(active_conn):
        store = StateStore(active_conn, metadata_schema=load_cfg["metadata_schema"])
        parsed_synced_date = _resolve_load_synced_date(
            store, entity, run_id, synced_date, update_watermark
        )

        load_result = load_parquet_to_target(
            conn=active_conn,
            entity=entity,
            parquet_path=parquet_path,
            run_id=run_id,
            load_config=load_cfg,
            state_store=store,
            synced_date=parsed_synced_date,
            manifest=manifest,
            logger=load_logger,
            storage=active_storage,
            allow_zero_records=allow_zero,
            replace=replace,
        )
        return {
            "entity": entity,
            "run_id": run_id,
            "records_loaded": int(load_result["records_loaded"]),
            "skipped": bool(load_result["skipped"]),
            "synced_date": (
                None if parsed_synced_date is None else parsed_synced_date.isoformat()
            ),
            "watermark_updated": load_result["watermark_updated"],
        }

    if conn is None:
        return run_transaction_with_retry(
            execute_load,
            retry_config=load_cfg.get("retry"),
            logger=load_logger,
        )

    return execute_load(conn)

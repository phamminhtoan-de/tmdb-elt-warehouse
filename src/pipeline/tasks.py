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
from src.extract.minio_writer import load_remaining_ids_object, run_prefix
from src.load.connections import get_connection, init_metadata_and_targets, run_transaction_with_retry
from src.load.loader import load_parquet_to_target
from src.logger import get_ingestion_logger
from src.common.minio_client import MinioStorage, is_s3_uri, parse_s3_uri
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


def has_in_progress_remaining_ids(remaining_cp):
    return bool(remaining_cp and remaining_cp.get("status") == "IN_PROGRESS")


def reuse_completed_extract(
    entity,
    run_id,
    detail_cp,
    resume_cps,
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
    remaining_cp = resume_cps.get("remaining_ids")
    has_remaining = has_in_progress_remaining_ids(remaining_cp)
    remaining_count = 0
    if has_remaining and is_s3_uri(remaining_cp.get("parquet_path")):
        rem_bucket, rem_key = parse_s3_uri(remaining_cp["parquet_path"])
        if rem_bucket == active_storage.bucket and active_storage.exists(rem_key):
            rem_ids, _, _, _, _ = load_remaining_ids_object(active_storage, rem_key, 100)
            remaining_count = len(rem_ids)
    extract_logger.info(
        "Tái sử dụng dataset đã extract thành công cho %s (run_id=%s): %s",
        entity,
        run_id,
        run_uri,
    )
    return {
        "entity": entity,
        "run_id": run_id,
        "parquet_path": run_uri,
        "record_count": int(verified["record_count"]),
        "soft_deleted_count": int(verified["soft_deleted_count"]),
        "window_start_date": window_start.isoformat(),
        "window_end_date": synced.isoformat(),
        "remaining_ids_count": remaining_count,
        "has_remaining_ids": has_remaining,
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

    owns_conn = conn is None
    if owns_conn:
        conn = get_connection(retry_config=load_cfg.get("retry"), logger=load_logger)

    active_storage = storage if storage is not None else build_storage(config)

    try:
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
    finally:
        if owns_conn:
            conn.close()


def reset_extract(store, storage, entity, run_id):
    store.reset_run(run_id, entity)
    storage.remove(f"{run_prefix(entity, run_id)}_SUCCESS")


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
):
    config = load_validated_config(config_path, config_override)
    extract_cfg = config["extract"]
    load_cfg = config["load"]

    if entity not in extract_cfg["entities"]:
        raise ValueError(f"Entity không hợp lệ: {entity!r}")

    effective_mode = mode or extract_cfg.get("default_mode", "incremental")
    if effective_mode not in {"incremental", "full"}:
        raise ValueError(f"Chế độ không hợp lệ: {effective_mode!r}")

    effective_run_date = (parse_utc_date(run_date_utc) or utc_today()).strftime("%Y-%m-%d")
    parsed_start = parse_utc_date(start_date)
    parsed_end = parse_utc_date(end_date)
    allow_zero = bool((extract_cfg.get("validation") or {}).get("allow_zero_records", True))

    extract_logger = get_ingestion_logger("extract")
    load_logger = get_ingestion_logger("load")

    owns_conn = conn is None
    if owns_conn:
        conn = get_connection(retry_config=load_cfg.get("retry"), logger=load_logger)

    owns_client = api_client is None
    if owns_client:
        api_client = TMDBApiClient(
            base_url=TMDB_BASE_URL,
            access_token=TMDB_ACCESS_TOKEN,
            api_config=extract_cfg.get("api") or {},
            logger=extract_logger,
        )

    active_storage = storage if storage is not None else build_storage(config)

    try:
        store = StateStore(conn, metadata_schema=load_cfg["metadata_schema"])
        if force:
            extract_logger.warning(
                "FORCE extract %s (run_id=%s): xoá checkpoint/extract_batches và marker _SUCCESS cũ",
                entity,
                run_id,
            )
            reset_extract(store, active_storage, entity, run_id)

        resume_cps = store.get_entity_checkpoints(run_id, entity)
        detail_cp = resume_cps.get("detail_fetch")

        if (
            detail_cp is not None
            and detail_cp.get("status") == "COMPLETED"
            and is_s3_uri(detail_cp.get("parquet_path"))
        ):
            return reuse_completed_extract(
                entity=entity,
                run_id=run_id,
                detail_cp=detail_cp,
                resume_cps=resume_cps,
                active_storage=active_storage,
                allow_zero=allow_zero,
                parsed_start=parsed_start,
                parsed_end=parsed_end,
                run_date_utc=run_date_utc,
                extract_logger=extract_logger,
            )

        watermark_date = store.get_watermark(entity)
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
        )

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
            "remaining_ids_count": int(result.get("remaining_ids_count", 0)),
            "has_remaining_ids": bool(result.get("has_remaining_ids", False)),
        }
    finally:
        if owns_client:
            api_client.close()
        if owns_conn:
            conn.close()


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

    def execute_load(active_conn):
        store = StateStore(active_conn, metadata_schema=load_cfg["metadata_schema"])
        parsed_synced_date = parse_utc_date(synced_date)
        if parsed_synced_date is None and update_watermark:
            cp = store.get_checkpoint(run_id, entity, "detail_fetch") or {}
            parsed_synced_date = parse_utc_date(cp.get("end_date"))
        if parsed_synced_date is None and update_watermark:
            raise ValueError("Thiếu 'synced_date' hoặc checkpoint Extract hợp lệ (YYYY-MM-DD UTC)")
        if not update_watermark:
            parsed_synced_date = None

        remaining_cp = store.get_checkpoint(run_id, entity, "remaining_ids")
        has_remaining = has_in_progress_remaining_ids(remaining_cp)
        if has_remaining and update_watermark:
            load_logger.info(
                "Run %s cho %s vẫn còn remaining_ids chưa xử lý hết -> giữ nguyên watermark",
                run_id,
                entity,
            )

        load_result = load_parquet_to_target(
            conn=active_conn,
            entity=entity,
            parquet_path=parquet_path,
            run_id=run_id,
            load_config=load_cfg,
            state_store=store,
            synced_date=None if has_remaining else parsed_synced_date,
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
                None
                if has_remaining or parsed_synced_date is None
                else parsed_synced_date.isoformat()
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

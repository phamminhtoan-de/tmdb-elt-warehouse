from pathlib import Path

from src.config.settings import (
    INGESTION_CONFIG_PATH,
    SQL_INIT_PATH,
    TMDB_ACCESS_TOKEN,
    TMDB_BASE_URL,
    load_ingestion_config,
)
from src.extract.api_client import TMDBApiClient
from src.extract.extractor import (
    extract_entity,
    parse_utc_date,
    read_extract_metadata,
    utc_today,
)
from src.load.database import get_connection, init_metadata_and_targets
from src.load.loader import load_parquet_to_target
from src.logger import get_extract_logger, get_load_logger
from src.store import StateStore
from src.validators import validate_parquet_file, validate_required_entities


def init_db_task(
    config_path=INGESTION_CONFIG_PATH,
    conn=None,
    config_override=None,
):
    config = config_override if config_override is not None else load_ingestion_config(config_path)
    validate_required_entities(config)
    load_cfg = config["load"]
    load_logger = get_load_logger()

    owns_conn = conn is None
    if owns_conn:
        conn = get_connection(retry_config=load_cfg.get("retry"), logger=load_logger)

    try:
        init_metadata_and_targets(
            conn,
            sql_path=SQL_INIT_PATH,
            target_schema=load_cfg["target_schema"],
            metadata_schema=load_cfg["metadata_schema"],
        )
        return {
            "target_schema": load_cfg["target_schema"],
            "metadata_schema": load_cfg["metadata_schema"],
        }
    finally:
        if owns_conn:
            conn.close()


def run_extract_task(
    entity,
    run_id,
    run_date_utc=None,
    mode=None,
    start_date=None,
    end_date=None,
    parent_parquet_path=None,
    config_path=INGESTION_CONFIG_PATH,
    api_client=None,
    conn=None,
    config_override=None,
):
    config = config_override if config_override is not None else load_ingestion_config(config_path)
    validate_required_entities(config)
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

    extract_logger = get_extract_logger()
    load_logger = get_load_logger()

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

    try:
        store = StateStore(conn, metadata_schema=load_cfg["metadata_schema"])
        resume_cps = store.get_entity_checkpoints(run_id, entity)
        detail_cp = resume_cps.get("detail_fetch")

        if (
            detail_cp is not None
            and detail_cp.get("status") == "COMPLETED"
            and detail_cp.get("parquet_path")
            and Path(detail_cp["parquet_path"]).is_file()
        ):
            parquet_path = detail_cp["parquet_path"]
            validated_count = validate_parquet_file(parquet_path, allow_zero_records=allow_zero)
            meta = read_extract_metadata(parquet_path) or {}
            explicit_run_date = parse_utc_date(run_date_utc)
            synced = parse_utc_date(meta.get("end_date")) or parsed_end or explicit_run_date
            if synced is None:
                raise ValueError(
                    f"Thiếu file metadata Extract hoặc ngày chạy để xác định end_date cho {entity}"
                )
            window_start = parse_utc_date(meta.get("start_date")) or parsed_start or synced
            extract_logger.info(
                "Tái sử dụng Parquet đã extract thành công cho %s (run_id=%s): %s",
                entity,
                run_id,
                parquet_path,
            )
            return {
                "entity": entity,
                "run_id": run_id,
                "parquet_path": str(parquet_path),
                "record_count": int(validated_count),
                "soft_deleted_count": 0,
                "window_start_date": window_start.isoformat(),
                "window_end_date": synced.isoformat(),
            }

        entity_cfg = extract_cfg["entities"][entity]
        resolved_parent = parent_parquet_path
        if entity_cfg.get("strategy") == "cascading" and not resolved_parent:
            parent_entity = entity_cfg.get("parent_entity")
            parent_cp = store.get_checkpoint(run_id, parent_entity, "detail_fetch")
            if parent_cp:
                resolved_parent = parent_cp.get("parquet_path")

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
            start_date_override=parsed_start,
            end_date_override=parsed_end,
            resume_cps=resume_cps,
            parent_parquet_path=resolved_parent,
            logger=extract_logger,
        )

        validate_parquet_file(
            result["parquet_path"],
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
):
    config = config_override if config_override is not None else load_ingestion_config(config_path)
    validate_required_entities(config)
    extract_cfg = config["extract"]
    load_cfg = config["load"]

    if entity not in load_cfg["entities"]:
        raise ValueError(f"Entity không hợp lệ: {entity!r}")

    if not parquet_path:
        raise ValueError("Thiếu tham số 'parquet_path' hợp lệ")

    parsed_synced_date = parse_utc_date(synced_date)
    if parsed_synced_date is None:
        meta = read_extract_metadata(parquet_path) or {}
        parsed_synced_date = parse_utc_date(meta.get("end_date"))
    if parsed_synced_date is None:
        raise ValueError("Thiếu 'synced_date' hoặc file metadata Extract hợp lệ (YYYY-MM-DD UTC)")

    allow_zero = bool((extract_cfg.get("validation") or {}).get("allow_zero_records", True))
    validate_parquet_file(parquet_path, allow_zero_records=allow_zero)

    load_logger = get_load_logger()
    owns_conn = conn is None
    if owns_conn:
        conn = get_connection(retry_config=load_cfg.get("retry"), logger=load_logger)

    try:
        store = StateStore(conn, metadata_schema=load_cfg["metadata_schema"])
        load_result = load_parquet_to_target(
            conn=conn,
            entity=entity,
            parquet_path=parquet_path,
            run_id=run_id,
            load_config=load_cfg,
            state_store=store,
            synced_date=parsed_synced_date,
            logger=load_logger,
        )
        return {
            "entity": entity,
            "run_id": run_id,
            "records_loaded": int(load_result["records_loaded"]),
            "skipped": bool(load_result["skipped"]),
            "synced_date": parsed_synced_date.isoformat(),
        }
    finally:
        if owns_conn:
            conn.close()

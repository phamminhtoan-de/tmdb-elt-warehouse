import argparse
from datetime import timezone
from pathlib import Path
import sys
import uuid

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.config.settings import (
    INGESTION_CONFIG_PATH,
    SQL_INIT_PATH,
    TMDB_ACCESS_TOKEN,
    TMDB_BASE_URL,
    load_ingestion_config,
)
from src.extract.api_client import TMDBApiClient
from src.extract.extractor import extract_entity
from src.extract.incremental import parse_utc_date, utc_today
from src.load.database import get_connection, init_metadata_and_targets
from src.load.loader import load_parquet_to_target
from src.monitoring.logger import (
    get_extract_logger,
    get_load_logger,
    get_pipeline_logger,
)
from src.monitoring.run_tracker import RunTracker
from src.state.checkpoint import CheckpointManager
from src.state.state_manager import StateManager
from src.state.watermark import WatermarkManager
from src.validation.extract_validation import ExtractValidationError
from src.validation.load_validation import LoadValidationError
from src.validation.parquet_validation import (
    ParquetValidationError,
    validate_parquet_file,
)


def _generate_run_id():
    return f"run_{uuid.uuid4().hex[:8]}"


def _resolve_entities(config, requested_entities):
    run_order = list(config["pipeline"]["run_order"])
    if not requested_entities:
        return run_order
    valid = set(run_order)
    unknown = [e for e in requested_entities if e not in valid]
    if unknown:
        raise ValueError(f"Entity không hợp lệ: {unknown}. Hợp lệ: {run_order}")
    selected = set(requested_entities)
    return [e for e in run_order if e in selected]


def _resolve_run_date_utc(run_entities, resume_cps_by_entity):
    for cps in resume_cps_by_entity.values():
        for cp in cps.values():
            raw_path = cp.get("parquet_path")
            if not raw_path:
                continue
            for part in Path(raw_path).parts:
                try:
                    parse_utc_date(part)
                    return part
                except ValueError:
                    continue

    for row in run_entities.values():
        started = row.get("started_at")
        if started is not None:
            return started.astimezone(timezone.utc).strftime("%Y-%m-%d")

    return utc_today().strftime("%Y-%m-%d")


def _resolve_parent_parquet(entity_cfg, run_id, parquet_paths, checkpoint_mgr):
    parent_entity = entity_cfg.get("parent_entity")
    if not parent_entity:
        return None
    parent_path = parquet_paths.get(parent_entity)
    if parent_path:
        return parent_path
    parent_cp = checkpoint_mgr.get_checkpoint(run_id, parent_entity, "detail_fetch")
    return parent_cp.get("parquet_path") if parent_cp else None


def _fail_entity(
    state_mgr,
    tracker,
    run_id,
    entity,
    status,
    error,
    records_extracted=0,
    soft_deleted=0,
):
    try:
        state_mgr.update_status(run_id, entity, status, error_message=str(error))
    except Exception:
        pass
    tracker.finish_entity(
        entity,
        status,
        records_extracted=records_extracted,
        soft_deleted=soft_deleted,
        error=str(error),
    )


def _process_entity(
    entity,
    active_run_id,
    run_date_utc,
    effective_mode,
    is_resuming,
    existing_row,
    parsed_start,
    parsed_end,
    config,
    api_client,
    conn,
    state_mgr,
    watermark_mgr,
    checkpoint_mgr,
    tracker,
    parquet_paths,
    window_end_dates,
    pipeline_logger,
    extract_logger,
    load_logger,
):
    tracker.start_entity(entity)
    extract_cfg = config["extract"]
    load_cfg = config["load"]
    allow_zero = bool((extract_cfg.get("validation") or {}).get("allow_zero_records", True))
    existing_status = existing_row["status"] if existing_row else None

    resume_info = (
        checkpoint_mgr.resolve_resume_action(active_run_id, entity, existing_status)
        if is_resuming
        else {"action": "extract_resume", "change_list": None, "detail_fetch": None}
    )
    action = resume_info["action"]

    if action == "skip":
        parquet_paths[entity] = resume_info.get("parquet_path")
        pipeline_logger.info("Bỏ qua entity %s (đã SUCCESS ở run_id=%s)", entity, active_run_id)
        tracker.finish_entity(
            entity,
            status="SUCCESS",
            records_extracted=existing_row["records_extracted"] if existing_row else 0,
            records_loaded=existing_row["records_loaded"] if existing_row else 0,
        )
        return False

    extracted_count = existing_row["records_extracted"] if existing_row else 0
    soft_deleted_count = 0
    parquet_path = resume_info.get("parquet_path")
    synced_date = parsed_end or (parse_utc_date(run_date_utc) if action == "load_only" else utc_today())
    reached_load_stage = False

    try:
        state_mgr.start_run(active_run_id, entity)

        if action == "load_only":
            pipeline_logger.info("Resume load_only cho %s từ Parquet có sẵn: %s", entity, parquet_path)
            state_mgr.update_status(active_run_id, entity, "EXTRACTED", records_extracted=extracted_count)
        else:
            entity_cfg = extract_cfg["entities"][entity]
            parent_path = None
            if entity_cfg.get("strategy") == "cascading":
                parent_path = _resolve_parent_parquet(entity_cfg, active_run_id, parquet_paths, checkpoint_mgr)
                synced_date = window_end_dates.get(entity_cfg.get("parent_entity"), synced_date)

            watermark_date = watermark_mgr.get_watermark(entity)
            try:
                extract_result = extract_entity(
                    entity=entity,
                    run_id=active_run_id,
                    run_date_utc=run_date_utc,
                    config=config,
                    api_client=api_client,
                    checkpoint_mgr=checkpoint_mgr,
                    watermark_date=watermark_date,
                    mode=effective_mode,
                    start_date_override=parsed_start,
                    end_date_override=parsed_end,
                    resume_cps={
                        "change_list": resume_info.get("change_list"),
                        "detail_fetch": resume_info.get("detail_fetch"),
                    },
                    parent_parquet_path=parent_path,
                    logger=extract_logger,
                )
            except ExtractValidationError as exc:
                _fail_entity(state_mgr, tracker, active_run_id, entity, "VALIDATION_FAILED", exc)
                return True
            except Exception as exc:
                _fail_entity(state_mgr, tracker, active_run_id, entity, "EXTRACT_FAILED", exc)
                return True

            parquet_path = extract_result["parquet_path"]
            extracted_count = extract_result["record_count"]
            soft_deleted_count = extract_result["soft_deleted_count"]
            synced_date = extract_result["window_end_date"]
            parquet_paths[entity] = parquet_path
            window_end_dates[entity] = synced_date
            state_mgr.update_status(active_run_id, entity, "EXTRACTED", records_extracted=extracted_count)

        try:
            expected = extracted_count if action != "load_only" else None
            validated_count = validate_parquet_file(
                parquet_path,
                expected_count=expected,
                allow_zero_records=allow_zero,
            )
            if action == "load_only":
                extracted_count = validated_count
            parquet_paths[entity] = parquet_path
            state_mgr.update_status(active_run_id, entity, "VALIDATED", records_extracted=extracted_count)
        except ParquetValidationError as exc:
            _fail_entity(
                state_mgr,
                tracker,
                active_run_id,
                entity,
                "VALIDATION_FAILED",
                exc,
                records_extracted=extracted_count,
                soft_deleted=soft_deleted_count,
            )
            return True

        reached_load_stage = True
        try:
            checkpoint_mgr.save_checkpoint(active_run_id, entity, "load", "IN_PROGRESS", parquet_path=parquet_path)
            loaded_count = load_parquet_to_target(
                conn=conn,
                entity=entity,
                parquet_path=parquet_path,
                run_id=active_run_id,
                load_config=load_cfg,
                logger=load_logger,
            )
            checkpoint_mgr.save_checkpoint(active_run_id, entity, "load", "COMPLETED", parquet_path=parquet_path)
            state_mgr.update_status(active_run_id, entity, "LOADED", records_loaded=loaded_count)
        except LoadValidationError as exc:
            checkpoint_mgr.save_checkpoint(active_run_id, entity, "load", "FAILED", parquet_path=parquet_path)
            _fail_entity(
                state_mgr,
                tracker,
                active_run_id,
                entity,
                "VALIDATION_FAILED",
                exc,
                records_extracted=extracted_count,
                soft_deleted=soft_deleted_count,
            )
            return True
        except Exception as exc:
            checkpoint_mgr.save_checkpoint(active_run_id, entity, "load", "FAILED", parquet_path=parquet_path)
            _fail_entity(
                state_mgr,
                tracker,
                active_run_id,
                entity,
                "LOAD_FAILED",
                exc,
                records_extracted=extracted_count,
                soft_deleted=soft_deleted_count,
            )
            return True

        watermark_mgr.update_watermark(entity, synced_date, active_run_id)
        state_mgr.update_status(
            active_run_id,
            entity,
            "SUCCESS",
            records_extracted=extracted_count,
            records_loaded=loaded_count,
        )
        tracker.finish_entity(
            entity,
            status="SUCCESS",
            records_extracted=extracted_count,
            soft_deleted=soft_deleted_count,
            records_loaded=loaded_count,
        )
        return False
    except Exception as exc:
        pipeline_logger.exception("Lỗi không mong muốn ở entity %s", entity)
        fail_status = "LOAD_FAILED" if reached_load_stage else "EXTRACT_FAILED"
        _fail_entity(
            state_mgr,
            tracker,
            active_run_id,
            entity,
            fail_status,
            exc,
            records_extracted=extracted_count,
            soft_deleted=soft_deleted_count,
        )
        return True


def run_pipeline(
    config_path=INGESTION_CONFIG_PATH,
    mode=None,
    entities=None,
    start_date=None,
    end_date=None,
    resume_run_id=None,
    auto_resume=False,
    api_client=None,
    conn=None,
    config_override=None,
):
    config = config_override if config_override is not None else load_ingestion_config(config_path)
    extract_cfg = config["extract"]
    load_cfg = config["load"]

    effective_mode = mode or extract_cfg.get("default_mode", "incremental")
    if effective_mode not in {"incremental", "full"}:
        raise ValueError(f"Chế độ không hợp lệ: {effective_mode!r}")

    selected_entities = _resolve_entities(config, entities)
    parsed_start = parse_utc_date(start_date)
    parsed_end = parse_utc_date(end_date)

    pipeline_logger = get_pipeline_logger()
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
        target_schema = load_cfg["target_schema"]
        metadata_schema = load_cfg["metadata_schema"]
        init_metadata_and_targets(
            conn,
            sql_path=SQL_INIT_PATH,
            target_schema=target_schema,
            metadata_schema=metadata_schema,
        )

        state_mgr = StateManager(conn, metadata_schema=metadata_schema)
        watermark_mgr = WatermarkManager(conn, metadata_schema=metadata_schema)
        checkpoint_mgr = CheckpointManager(conn, metadata_schema=metadata_schema)

        active_run_id = resume_run_id
        if not active_run_id and auto_resume:
            active_run_id = state_mgr.find_latest_failed_run(entities=selected_entities)
            if active_run_id:
                pipeline_logger.info("Tự động phát hiện run lỗi gần nhất để resume: %s", active_run_id)

        is_resuming = bool(active_run_id)
        if not active_run_id:
            active_run_id = _generate_run_id()

        run_entities = state_mgr.get_run_entities(active_run_id) if is_resuming else {}
        resume_cps_by_entity = (
            {e: checkpoint_mgr.get_entity_checkpoints(active_run_id, e) for e in selected_entities}
            if is_resuming
            else {}
        )
        run_date_utc = (
            _resolve_run_date_utc(run_entities, resume_cps_by_entity)
            if is_resuming
            else utc_today().strftime("%Y-%m-%d")
        )

        tracker = RunTracker(active_run_id, effective_mode, logger=pipeline_logger)
        pipeline_logger.info(
            "Bắt đầu pipeline | run_id=%s | mode=%s | resume=%s | run_date_utc=%s | entities=%s",
            active_run_id,
            effective_mode,
            is_resuming,
            run_date_utc,
            ",".join(selected_entities),
        )

        parquet_paths = {}
        window_end_dates = {}
        had_failure = False

        for entity in selected_entities:
            failed = _process_entity(
                entity=entity,
                active_run_id=active_run_id,
                run_date_utc=run_date_utc,
                effective_mode=effective_mode,
                is_resuming=is_resuming,
                existing_row=run_entities.get(entity),
                parsed_start=parsed_start,
                parsed_end=parsed_end,
                config=config,
                api_client=api_client,
                conn=conn,
                state_mgr=state_mgr,
                watermark_mgr=watermark_mgr,
                checkpoint_mgr=checkpoint_mgr,
                tracker=tracker,
                parquet_paths=parquet_paths,
                window_end_dates=window_end_dates,
                pipeline_logger=pipeline_logger,
                extract_logger=extract_logger,
                load_logger=load_logger,
            )
            had_failure = had_failure or failed

        summary = tracker.log_summary()
        summary["had_failure"] = had_failure
        return summary
    finally:
        if owns_client:
            api_client.close()
        if owns_conn:
            conn.close()


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="TMDB ELT Pipeline (UTC)")
    parser.add_argument("--config", default=str(INGESTION_CONFIG_PATH))
    parser.add_argument("--mode", choices=["incremental", "full"], default=None)
    parser.add_argument("--entities", default=None)
    parser.add_argument("--start-date", default=None)
    parser.add_argument("--end-date", default=None)
    parser.add_argument("--resume-run-id", default=None)
    parser.add_argument("--auto-resume", action="store_true")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    entities = (
        [item.strip() for item in args.entities.split(",") if item.strip()]
        if args.entities
        else None
    )
    summary = run_pipeline(
        config_path=args.config,
        mode=args.mode,
        entities=entities,
        start_date=args.start_date,
        end_date=args.end_date,
        resume_run_id=args.resume_run_id,
        auto_resume=args.auto_resume,
    )
    if summary.get("had_failure"):
        sys.exit(1)
    return summary


if __name__ == "__main__":
    main()

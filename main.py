import argparse
from datetime import datetime, timezone
import sys

from src.config.settings import (
    MINIO_ACCESS_KEY,
    MINIO_BUCKET,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
    MINIO_SECURE,
    TMDB_ACCESS_TOKEN,
    TMDB_BASE_URL,
    load_ingestion_config,
    validate_config,
)
from src.extract.api_client import TMDBApiClient
from src.load.database import get_connection
from src.logger import get_ingestion_logger
from src.storage import MinioStorage
from src.store import StateStore
from src.tasks import init_db_task, run_extract_task, run_load_task


def _parse_entities(raw_entities, config):
    run_order = list(config["pipeline"]["run_order"])
    if not raw_entities:
        return run_order

    selected = []
    for item in raw_entities:
        for part in str(item).split(","):
            name = part.strip()
            if name and name not in selected:
                selected.append(name)

    if not selected:
        return run_order

    valid_entities = set(config["extract"]["entities"].keys()) | set(config["load"]["entities"].keys())
    invalid = [name for name in selected if name not in valid_entities]
    if invalid:
        raise ValueError(f"Entity không hợp lệ: {', '.join(invalid)}")
    return selected


def build_parser():
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--entity",
        action="append",
        help="Tên entity cần chạy (lặp lại hoặc phân tách dấu phẩy, mặc định chạy toàn bộ run_order).",
    )
    common.add_argument(
        "--run-id",
        help="Run ID dùng cho extract/load (bắt buộc với lệnh load; mặc định tự sinh với extract/all).",
    )
    common.add_argument(
        "--run-date",
        help="Ngày chạy UTC (YYYY-MM-DD), mặc định là ngày UTC hôm nay.",
    )
    common.add_argument(
        "--mode",
        choices=["incremental", "full"],
        help="Chế độ extract (incremental hoặc full), mặc định theo ingestion.yaml.",
    )
    common.add_argument(
        "--start-date",
        help="Ghi đè ngày bắt đầu cửa sổ extract (YYYY-MM-DD UTC).",
    )
    common.add_argument(
        "--end-date",
        help="Ghi đè ngày kết thúc cửa sổ extract (YYYY-MM-DD UTC).",
    )
    common.add_argument(
        "--parquet-path",
        help="MinIO URI (s3://...) cho lệnh load (chỉ dùng khi load 1 entity; mặc định tra từ checkpoint).",
    )
    common.add_argument(
        "--synced-date",
        help="Ghi đè ngày watermark (YYYY-MM-DD UTC) cho lệnh load.",
    )
    common.add_argument(
        "--all-pending",
        action="store_true",
        help="Nạp toàn bộ các bản extract COMPLETED chưa được load SUCCESS vào DB (chỉ dùng với lệnh load).",
    )

    parser = argparse.ArgumentParser(
        description="TMDB ELT Pipeline CLI (init / extract / load / all).",
        parents=[common],
    )
    subparsers = parser.add_subparsers(dest="command", help="Bước cần thực thi (mặc định: all)")
    subparsers.add_parser("all", parents=[common], help="Chạy Extract rồi Load vào PostgreSQL.")
    subparsers.add_parser("extract", parents=[common], help="Chỉ chạy Extract từ TMDB lên MinIO.")
    subparsers.add_parser("load", parents=[common], help="Chỉ chạy Load từ MinIO vào PostgreSQL.")
    subparsers.add_parser("init", parents=[common], help="Khởi tạo schema/bảng DB và bucket MinIO.")
    return parser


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


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    command = args.command or "all"

    config = load_ingestion_config()
    validate_config(config)

    extract_cfg = config["extract"]
    load_cfg = config["load"]
    storage_cfg = extract_cfg.get("storage") or {}
    entities = _parse_entities(args.entity, config)

    if args.all_pending and command != "load":
        parser.error("--all-pending chỉ dùng với lệnh 'load'.")
    if command == "load":
        if args.all_pending and (args.run_id or args.parquet_path):
            parser.error("Không dùng --all-pending chung với --run-id hoặc --parquet-path.")
        if not args.all_pending and not args.run_id:
            parser.error("Lệnh 'load' bắt buộc phải truyền --run-id hoặc --all-pending.")
    if args.parquet_path and len(entities) > 1:
        parser.error("--parquet-path chỉ dùng được khi chọn 1 entity.")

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
        storage = MinioStorage(
            endpoint=MINIO_ENDPOINT,
            access_key=MINIO_ACCESS_KEY,
            secret_key=MINIO_SECRET_KEY,
            bucket=storage_cfg.get("bucket") or MINIO_BUCKET,
            secure=MINIO_SECURE,
        )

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

        if command == "load" and args.all_pending:
            pending_items = StateStore(
                conn, metadata_schema=load_cfg["metadata_schema"]
            ).get_pending_load_checkpoints(entities=entities)
            if not pending_items:
                load_logger.info("Không có batch extract nào đang chờ load.")
                return {}

            load_logger.info("Tìm thấy %d batch extract đang chờ load.", len(pending_items))
            for item in pending_items:
                item_key = f"{item['entity']}:{item['run_id']}"
                try:
                    load_res = run_load_task(
                        entity=item["entity"],
                        run_id=item["run_id"],
                        parquet_path=item["parquet_path"],
                        synced_date=args.synced_date or item["end_date"],
                        conn=None,
                        config_override=config,
                        storage=storage,
                    )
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

            succeeded = [k for k, r in results.items() if r.get("status") == "SUCCESS"]
            failed = [k for k, r in results.items() if r.get("status") == "FAILED"]
            load_logger.info(
                "Tổng kết load --all-pending | success=%d/%d | failed=%d (%s)",
                len(succeeded),
                len(pending_items),
                len(failed),
                ", ".join(failed) if failed else "none",
            )
            return results

        for entity in entities:
            try:
                if command == "extract":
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
                elif command == "load":
                    target_parquet = _resolve_load_parquet_path(
                        conn=conn,
                        metadata_schema=load_cfg["metadata_schema"],
                        run_id=run_id,
                        entity=entity,
                        parquet_path_override=args.parquet_path,
                    )
                    load_res = run_load_task(
                        entity=entity,
                        run_id=run_id,
                        parquet_path=target_parquet,
                        synced_date=args.synced_date,
                        conn=None,
                        config_override=config,
                        storage=storage,
                    )
                    results[entity] = {"status": "SUCCESS", "load": load_res}
                    load_logger.info(
                        "Xong Load %s | loaded=%d | skipped=%s | synced_date=%s",
                        entity,
                        load_res["records_loaded"],
                        load_res["skipped"],
                        load_res["synced_date"],
                    )
                else:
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
                    )
                    load_res = run_load_task(
                        entity=entity,
                        run_id=run_id,
                        parquet_path=ext_res["parquet_path"],
                        synced_date=args.synced_date or ext_res["window_end_date"],
                        conn=None,
                        config_override=config,
                        storage=storage,
                    )
                    results[entity] = {
                        "status": "SUCCESS",
                        "extract": ext_res,
                        "load": load_res,
                    }
                    load_logger.info(
                        "Xong Extract+Load %s | extracted=%d | loaded=%d | skipped=%s | synced_date=%s",
                        entity,
                        ext_res["record_count"],
                        load_res["records_loaded"],
                        load_res["skipped"],
                        load_res["synced_date"],
                    )
            except Exception as exc:
                results[entity] = {"status": "FAILED", "error": str(exc)}
                extract_logger.exception(
                    "Lỗi %s entity %s | run_id=%s",
                    command,
                    entity,
                    run_id,
                )

        succeeded = [e for e, r in results.items() if r.get("status") == "SUCCESS"]
        failed = [e for e, r in results.items() if r.get("status") == "FAILED"]
        extract_logger.info(
            "Tổng kết %s | run_id=%s | success=%d/%d | failed=%d (%s)",
            command,
            run_id,
            len(succeeded),
            len(entities),
            len(failed),
            ", ".join(failed) if failed else "none",
        )
        return results
    finally:
        if api_client is not None:
            api_client.close()
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    run_results = main()
    if isinstance(run_results, dict) and any(
        isinstance(item, dict) and item.get("status") == "FAILED"
        for item in run_results.values()
    ):
        sys.exit(1)

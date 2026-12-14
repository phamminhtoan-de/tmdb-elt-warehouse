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
from src.tasks import init_db_task, run_extract_task


def main():
    config = load_ingestion_config()
    validate_config(config)
    extract_cfg = config["extract"]
    load_cfg = config["load"]
    storage_cfg = extract_cfg.get("storage") or {}
    run_order = config["pipeline"]["run_order"]

    now_utc = datetime.now(timezone.utc)
    run_date_utc = now_utc.strftime("%Y-%m-%d")
    run_id = now_utc.strftime("extract_%Y-%m-%dT%H%M%SZ")

    extract_logger = get_ingestion_logger("extract")
    load_logger = get_ingestion_logger("load")

    conn = None
    api_client = None
    results = {}

    try:
        conn = get_connection(retry_config=load_cfg.get("retry"), logger=load_logger)
        api_client = TMDBApiClient(
            base_url=TMDB_BASE_URL,
            access_token=TMDB_ACCESS_TOKEN,
            api_config=extract_cfg.get("api") or {},
            logger=extract_logger,
        )
        storage = MinioStorage(
            endpoint=MINIO_ENDPOINT,
            access_key=MINIO_ACCESS_KEY,
            secret_key=MINIO_SECRET_KEY,
            bucket=storage_cfg.get("bucket") or MINIO_BUCKET,
            secure=MINIO_SECURE,
        )

        init_db_task(conn=conn, config_override=config, storage=storage)
        extract_logger.info("Bắt đầu Extract | run_id=%s | entities=%s", run_id, run_order)

        for entity in run_order:
            try:
                res = run_extract_task(
                    entity=entity,
                    run_id=run_id,
                    run_date_utc=run_date_utc,
                    api_client=api_client,
                    conn=conn,
                    config_override=config,
                    storage=storage,
                )
                results[entity] = {"status": "SUCCESS", **res}
                extract_logger.info(
                    "Xong %s | rows=%d | soft_deleted=%d | window=%s..%s | uri=%s",
                    entity,
                    res["record_count"],
                    res["soft_deleted_count"],
                    res["window_start_date"],
                    res["window_end_date"],
                    res["parquet_path"],
                )
            except Exception as exc:
                results[entity] = {"status": "FAILED", "error": str(exc)}
                extract_logger.exception(
                    "Lỗi Extract entity %s | run_id=%s",
                    entity,
                    run_id,
                )

        succeeded = [e for e, r in results.items() if r.get("status") == "SUCCESS"]
        failed = [e for e, r in results.items() if r.get("status") == "FAILED"]
        extract_logger.info(
            "Tổng kết Extract | run_id=%s | success=%d/%d | failed=%d (%s)",
            run_id,
            len(succeeded),
            len(run_order),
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
    if any(item.get("status") == "FAILED" for item in run_results.values()):
        sys.exit(1)

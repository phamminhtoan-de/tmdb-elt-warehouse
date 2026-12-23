import os
from pathlib import Path

from dotenv import load_dotenv
import yaml

BASE_DIR = Path(__file__).resolve().parents[2]
ENV_PATH = BASE_DIR / ".env"
LOG_DIR = BASE_DIR / "logs"
CONFIG_DIR = BASE_DIR / "src" / "config"
INGESTION_CONFIG_PATH = CONFIG_DIR / "ingestion.yaml"
SQL_INIT_PATH = BASE_DIR / "src" / "sql" / "001_init_metadata_and_targets.sql"

load_dotenv(ENV_PATH)

TMDB_BASE_URL = os.getenv("API_BASE_URL", "https://api.themoviedb.org/3").rstrip("/")
TMDB_ACCESS_TOKEN = os.getenv("ACCESS_TOKEN") or os.getenv("TMDB_ACCESS_TOKEN")

DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")
MINIO_BUCKET = os.getenv("MINIO_BUCKET")
MINIO_SECURE = str(os.getenv("MINIO_SECURE", "false")).strip().lower() in {"1", "true", "yes"}

VALID_EXTRACT_MODES = {"incremental", "full"}


def require_int(value, name, min_value=None, max_value=None):
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"Cấu hình '{name}' phải là số nguyên, nhận được: {value!r}")
    if min_value is not None and value < min_value:
        raise ValueError(f"Cấu hình '{name}' phải >= {min_value}, nhận được: {value!r}")
    if max_value is not None and value > max_value:
        raise ValueError(f"Cấu hình '{name}' phải <= {max_value}, nhận được: {value!r}")
    return value


def require_positive_number(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        raise ValueError(f"Cấu hình '{name}' phải là số dương, nhận được: {value!r}")
    return float(value)


def require_non_empty_string(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Cấu hình '{name}' phải là chuỗi khác rỗng")
    return value.strip()


def require_dict_section(mapping, key, message):
    section = mapping.get(key)
    if not isinstance(section, dict):
        raise ValueError(message)
    return section


def validate_extract_config(extract_cfg):
    default_mode = extract_cfg.get("default_mode")
    if default_mode not in VALID_EXTRACT_MODES:
        raise ValueError(
            f"Cấu hình 'extract.default_mode' bắt buộc và không hợp lệ: {default_mode!r}"
        )

    api_cfg = extract_cfg.get("api") or {}
    require_positive_number(api_cfg.get("timeout_seconds", 15), "extract.api.timeout_seconds")
    require_int(api_cfg.get("max_concurrency", 5), "extract.api.max_concurrency", min_value=1)
    require_positive_number(
        api_cfg.get("requests_per_second", 15),
        "extract.api.requests_per_second",
    )

    storage_cfg = extract_cfg.get("storage") or {}
    require_non_empty_string(storage_cfg.get("bucket", MINIO_BUCKET), "extract.storage.bucket")
    retention_days = storage_cfg.get("retention_days")
    if retention_days is not None:
        require_int(retention_days, "extract.storage.retention_days", min_value=1)

    inc_cfg = extract_cfg.get("incremental") or {}
    require_int(
        inc_cfg.get("lookback_days", 1),
        "extract.incremental.lookback_days",
        min_value=0,
    )
    require_int(
        inc_cfg.get("initial_backfill_days", 1),
        "extract.incremental.initial_backfill_days",
        min_value=1,
    )

    cp_cfg = extract_cfg.get("checkpoint") or {}
    require_int(
        cp_cfg.get("page_flush_interval", 5),
        "extract.checkpoint.page_flush_interval",
        min_value=1,
    )
    require_int(
        cp_cfg.get("detail_batch_size", 100),
        "extract.checkpoint.detail_batch_size",
        min_value=1,
    )

    full_cfg = extract_cfg.get("full")
    if full_cfg is not None:
        if not isinstance(full_cfg, dict):
            raise ValueError("Cấu hình 'extract.full' phải là ánh xạ YAML hợp lệ")
        max_batches = full_cfg.get("max_batches_per_run")
        if max_batches is not None:
            require_int(max_batches, "extract.full.max_batches_per_run", min_value=1)
        max_minutes = full_cfg.get("max_duration_minutes")
        if max_minutes is not None:
            require_positive_number(max_minutes, "extract.full.max_duration_minutes")

    extract_entities = extract_cfg.get("entities")
    if not isinstance(extract_entities, dict) or not extract_entities:
        raise ValueError("Thiếu 'extract.entities' trong ingestion.yaml")
    return extract_entities


def validate_load_config(load_cfg):
    require_non_empty_string(load_cfg.get("target_schema"), "load.target_schema")
    require_non_empty_string(load_cfg.get("metadata_schema"), "load.metadata_schema")

    append_cfg = load_cfg.get("append") or {}
    require_int(append_cfg.get("batch_size", 500), "load.append.batch_size", min_value=1)

    load_retry_cfg = load_cfg.get("retry") or {}
    require_int(load_retry_cfg.get("max_retries", 3), "load.retry.max_retries", min_value=0)

    load_entities = load_cfg.get("entities")
    if not isinstance(load_entities, dict) or not load_entities:
        raise ValueError("Thiếu 'load.entities' trong ingestion.yaml")
    return load_entities


def load_ingestion_config(config_path=INGESTION_CONFIG_PATH):
    path = Path(config_path)
    if not path.is_file():
        raise FileNotFoundError(f"Không tìm thấy file cấu hình ingestion: {path}")

    with path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}

    if not isinstance(raw, dict):
        raise ValueError("File ingestion.yaml phải là ánh xạ YAML hợp lệ")

    pipeline_cfg = require_dict_section(raw, "pipeline", "Thiếu khối 'pipeline' trong ingestion.yaml")
    extract_cfg = require_dict_section(raw, "extract", "Thiếu khối 'extract' trong ingestion.yaml")
    load_cfg = require_dict_section(raw, "load", "Thiếu khối 'load' trong ingestion.yaml")

    run_order = pipeline_cfg.get("run_order")
    if not isinstance(run_order, list) or not run_order:
        raise ValueError("Cấu hình 'pipeline.run_order' phải là danh sách entity khác rỗng")

    extract_entities = validate_extract_config(extract_cfg)
    load_entities = validate_load_config(load_cfg)

    for entity in run_order:
        if entity not in extract_entities:
            raise ValueError(f"Entity '{entity}' thiếu cấu hình trong extract.entities")
        if entity not in load_entities:
            raise ValueError(f"Entity '{entity}' thiếu cấu hình trong load.entities")

    return raw


def validate_config(config=None, *, require_api=True):
    storage_cfg = ((config or {}).get("extract") or {}).get("storage") or {}
    effective_bucket = storage_cfg.get("bucket") or MINIO_BUCKET

    required = {
        "TMDB_ACCESS_TOKEN (ACCESS_TOKEN)": TMDB_ACCESS_TOKEN,
        "DB_HOST": DB_HOST,
        "DB_PORT": DB_PORT,
        "DB_NAME": DB_NAME,
        "DB_USER": DB_USER,
        "DB_PASSWORD": DB_PASSWORD,
        "MINIO_ENDPOINT": MINIO_ENDPOINT,
        "MINIO_ACCESS_KEY": MINIO_ACCESS_KEY,
        "MINIO_SECRET_KEY": MINIO_SECRET_KEY,
        "MINIO_BUCKET": effective_bucket,
    }
    if not require_api:
        required.pop("TMDB_ACCESS_TOKEN (ACCESS_TOKEN)")
    missing = [name for name, val in required.items() if not str(val or "").strip()]
    if missing:
        raise ValueError(f"Thiếu cấu hình bắt buộc trong .env: {', '.join(missing)}")

    try:
        port = int(DB_PORT)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Cấu hình DB_PORT không hợp lệ: {DB_PORT!r}") from exc
    if port <= 0 or port > 65535:
        raise ValueError(f"Cấu hình DB_PORT phải nằm trong khoảng 1..65535, nhận được: {port}")


REQUIRED_ENTITIES = ("movie_genres", "movies", "tv", "people")


def validate_required_entities(config, required_entities=REQUIRED_ENTITIES):
    run_order = (config.get("pipeline") or {}).get("run_order") or []
    extract_entities = (config.get("extract") or {}).get("entities") or {}
    load_entities = (config.get("load") or {}).get("entities") or {}

    missing_order = [e for e in required_entities if e not in run_order]
    missing_extract = [e for e in required_entities if e not in extract_entities]
    missing_load = [e for e in required_entities if e not in load_entities]

    if missing_order or missing_extract or missing_load:
        raise ValueError(
            f"Thiếu bảng bắt buộc trong cấu hình | run_order={missing_order} | "
            f"extract={missing_extract} | load={missing_load}"
        )
    return list(run_order)

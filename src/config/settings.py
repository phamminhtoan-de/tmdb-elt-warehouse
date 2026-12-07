import os
from pathlib import Path

from dotenv import load_dotenv
import yaml

BASE_DIR = Path(__file__).resolve().parents[2]
ENV_PATH = BASE_DIR / ".env"
LOG_DIR = BASE_DIR / "logs"
DATA_DIR = BASE_DIR / "data"
CONFIG_DIR = BASE_DIR / "src" / "config"
INGESTION_CONFIG_PATH = CONFIG_DIR / "ingestion.yaml"
LOADER_CONFIG_PATH = INGESTION_CONFIG_PATH
SQL_INIT_PATH = BASE_DIR / "src" / "sql" / "init_metadata_and_targets.sql"

load_dotenv(ENV_PATH)

TMDB_BASE_URL = os.getenv("API_BASE_URL", "https://api.themoviedb.org/3").rstrip("/")
TMDB_ACCESS_TOKEN = os.getenv("ACCESS_TOKEN") or os.getenv("TMDB_ACCESS_TOKEN")

DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

APPEND_PARAMS = {
    "movie": "credits,translations,reviews,watch/providers",
    "tv": "credits",
    "person": "combined_credits,images",
}

ENDPOINTS = {
    "movie_genres": "/genre/movie/list",
    "discover_movie": "/discover/movie",
    "discover_tv": "/discover/tv",
    "movie_detail": "/movie/{movie_id}",
    "tv_detail": "/tv/{tv_id}",
    "tv_season": "/tv/{tv_id}/season/{season_number}",
    "person_detail": "/person/{person_id}",
}

VALID_EXTRACT_MODES = {"incremental", "full"}


def _require_int(value, name, min_value=None, max_value=None):
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"Cấu hình '{name}' phải là số nguyên, nhận được: {value!r}")
    if min_value is not None and value < min_value:
        raise ValueError(f"Cấu hình '{name}' phải >= {min_value}, nhận được: {value!r}")
    if max_value is not None and value > max_value:
        raise ValueError(f"Cấu hình '{name}' phải <= {max_value}, nhận được: {value!r}")
    return value


def _require_positive_number(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        raise ValueError(f"Cấu hình '{name}' phải là số dương, nhận được: {value!r}")
    return float(value)


def _require_non_empty_str(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Cấu hình '{name}' phải là chuỗi khác rỗng")
    return value.strip()


def load_ingestion_config(config_path=INGESTION_CONFIG_PATH):
    path = Path(config_path)
    if not path.is_file():
        raise FileNotFoundError(f"Không tìm thấy file cấu hình ingestion: {path}")

    with path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}

    if not isinstance(raw, dict):
        raise ValueError("File ingestion.yaml phải là ánh xạ YAML hợp lệ")

    pipeline_cfg = raw.get("pipeline")
    extract_cfg = raw.get("extract")
    load_cfg = raw.get("load")

    if not isinstance(pipeline_cfg, dict):
        raise ValueError("Thiếu khối 'pipeline' trong ingestion.yaml")
    if not isinstance(extract_cfg, dict):
        raise ValueError("Thiếu khối 'extract' trong ingestion.yaml")
    if not isinstance(load_cfg, dict):
        raise ValueError("Thiếu khối 'load' trong ingestion.yaml")

    run_order = pipeline_cfg.get("run_order")
    if not isinstance(run_order, list) or not run_order:
        raise ValueError("Cấu hình 'pipeline.run_order' phải là danh sách entity khác rỗng")

    default_mode = extract_cfg.get("default_mode", "incremental")
    if default_mode not in VALID_EXTRACT_MODES:
        raise ValueError(
            f"Cấu hình 'extract.default_mode' không hợp lệ: {default_mode!r}"
        )

    api_cfg = extract_cfg.get("api") or {}
    _require_positive_number(api_cfg.get("timeout_seconds", 15), "extract.api.timeout_seconds")
    _require_int(api_cfg.get("max_concurrency", 5), "extract.api.max_concurrency", min_value=1)
    _require_positive_number(
        api_cfg.get("requests_per_second", 15),
        "extract.api.requests_per_second",
    )

    inc_cfg = extract_cfg.get("incremental") or {}
    _require_int(
        inc_cfg.get("max_chunk_days", 14),
        "extract.incremental.max_chunk_days",
        min_value=1,
        max_value=14,
    )
    _require_int(
        inc_cfg.get("lookback_days", 1),
        "extract.incremental.lookback_days",
        min_value=0,
    )
    _require_int(
        inc_cfg.get("initial_backfill_days", 1),
        "extract.incremental.initial_backfill_days",
        min_value=1,
    )

    cp_cfg = extract_cfg.get("checkpoint") or {}
    _require_int(
        cp_cfg.get("page_flush_interval", 5),
        "extract.checkpoint.page_flush_interval",
        min_value=1,
    )
    _require_int(
        cp_cfg.get("detail_batch_size", 100),
        "extract.checkpoint.detail_batch_size",
        min_value=1,
    )

    extract_entities = extract_cfg.get("entities")
    if not isinstance(extract_entities, dict) or not extract_entities:
        raise ValueError("Thiếu 'extract.entities' trong ingestion.yaml")

    _require_non_empty_str(load_cfg.get("target_schema"), "load.target_schema")
    _require_non_empty_str(load_cfg.get("metadata_schema"), "load.metadata_schema")

    upsert_cfg = load_cfg.get("upsert") or {}
    _require_int(upsert_cfg.get("batch_size", 500), "load.upsert.batch_size", min_value=1)

    load_retry_cfg = load_cfg.get("retry") or {}
    _require_int(load_retry_cfg.get("max_retries", 3), "load.retry.max_retries", min_value=0)

    load_entities = load_cfg.get("entities")
    if not isinstance(load_entities, dict) or not load_entities:
        raise ValueError("Thiếu 'load.entities' trong ingestion.yaml")

    for entity in run_order:
        if entity not in extract_entities:
            raise ValueError(f"Entity '{entity}' thiếu cấu hình trong extract.entities")
        if entity not in load_entities:
            raise ValueError(f"Entity '{entity}' thiếu cấu hình trong load.entities")

    return raw

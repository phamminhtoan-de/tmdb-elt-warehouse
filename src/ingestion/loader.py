from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import sys

import pandas as pd
from psycopg2 import sql
from psycopg2.extras import execute_values
import yaml

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.utils.connection import get_db_connection
from src.utils.logger import get_load_logger
from src.config.settings import DATA_DIR, LOADER_CONFIG_PATH

logger = get_load_logger()

VALID_MODES = {"incremental", "lookback"}
UPSERT_PAGE_SIZE = 500


def parse_iso_date(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        return datetime.strptime(text, "%Y-%m-%d").date()
    raise ValueError(f"Ngày không hợp lệ: {value!r}")


def parse_utc_timestamp(value):
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    else:
        raise ValueError(f"Timestamp không hợp lệ: {value!r}")

    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def validate_lookback_days(days):
    if isinstance(days, bool) or not isinstance(days, int) or days < 1:
        raise ValueError(f"lookback.days phải là số nguyên >= 1, nhận được: {days!r}")
    return days


def load_config(config_path=LOADER_CONFIG_PATH):
    path = Path(config_path)
    if not path.is_file():
        raise FileNotFoundError(f"Không tìm thấy file cấu hình loader: {path}")

    with path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}

    if not isinstance(raw, dict):
        raise ValueError("File cấu hình loader phải là ánh xạ YAML hợp lệ")

    schema = raw.get("schema")
    if not isinstance(schema, str) or not schema.strip():
        raise ValueError("Cấu hình 'schema' phải là chuỗi khác rỗng")
    schema = schema.strip()

    mode = raw.get("mode")
    if mode not in VALID_MODES:
        raise ValueError(f"Chế độ không hợp lệ: {mode!r}. Chỉ hỗ trợ: {sorted(VALID_MODES)}")

    tables = raw.get("tables")
    if not isinstance(tables, list) or not tables or not all(isinstance(t, str) and t.strip() for t in tables):
        raise ValueError("Cấu hình 'tables' phải là danh sách tên bảng khác rỗng")
    tables = [t.strip() for t in tables]

    lookback = raw.get("lookback") or {}
    if not isinstance(lookback, dict):
        raise ValueError("Cấu hình 'lookback' phải là object")

    days = validate_lookback_days(lookback.get("days", 1))
    target_date = parse_iso_date(lookback.get("target_date"))

    return {
        "schema": schema,
        "mode": mode,
        "lookback": {
            "target_date": target_date,
            "days": days,
        },
        "tables": tables,
    }


def resolve_lookback_dates(target_date, days):
    valid_days = validate_lookback_days(days)
    end_date = parse_iso_date(target_date) or datetime.now(timezone.utc).date()
    start_date = end_date - timedelta(days=valid_days - 1)
    return start_date, end_date


def find_parquet_files(data_dir, table_name, start_date=None, end_date=None):
    base_dir = Path(data_dir)
    if not base_dir.is_dir():
        return []

    matched = []
    for date_dir in base_dir.iterdir():
        if not date_dir.is_dir():
            continue
        try:
            source_date = datetime.strptime(date_dir.name, "%Y-%m-%d").date()
        except ValueError:
            continue

        if start_date is not None and source_date < start_date:
            continue
        if end_date is not None and source_date > end_date:
            continue

        for run_dir in date_dir.iterdir():
            if not run_dir.is_dir():
                continue
            parquet_path = run_dir / f"{table_name}.parquet"
            if parquet_path.is_file():
                matched.append((source_date, parquet_path))

    matched.sort(key=lambda item: (item[0], str(item[1])))
    return matched


def prepare_rows(files, min_extracted_at=None):
    watermark = parse_utc_timestamp(min_extracted_at) if min_extracted_at is not None else None
    latest_by_id = {}

    for source_date, filepath in files:
        df = pd.read_parquet(filepath, engine="pyarrow")
        if df.empty:
            continue

        for row in df.to_dict(orient="records"):
            extracted_at = parse_utc_timestamp(row["extracted_at"])
            if watermark is not None and extracted_at <= watermark:
                continue

            payload_str = row["payload"]
            parsed = json.loads(payload_str)
            raw_id = parsed.get("id")
            if raw_id is None:
                logger.warning("Bỏ qua bản ghi thiếu trường 'id' trong %s", filepath)
                continue

            record_id = int(raw_id)
            extract_id = str(row["extract_id"])
            candidate_key = (extracted_at, extract_id)

            existing = latest_by_id.get(record_id)
            if existing is None or candidate_key > existing[0]:
                latest_by_id[record_id] = (
                    candidate_key,
                    (record_id, extract_id, source_date, extracted_at, payload_str),
                )

    return [latest_by_id[record_id][1] for record_id in sorted(latest_by_id)]


def ensure_schema(cur, schema):
    query = sql.SQL("CREATE SCHEMA IF NOT EXISTS {schema}").format(
        schema=sql.Identifier(schema),
    )
    cur.execute(query)


def ensure_table(cur, schema, table):
    query = sql.SQL(
        """
        CREATE TABLE IF NOT EXISTS {schema}.{table} (
            record_id BIGINT PRIMARY KEY,
            extract_id TEXT NOT NULL,
            source_date DATE NOT NULL,
            extracted_at TIMESTAMPTZ NOT NULL,
            payload JSONB NOT NULL,
            loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    ).format(
        schema=sql.Identifier(schema),
        table=sql.Identifier(table),
    )
    cur.execute(query)


def get_max_extracted_at(cur, schema, table):
    query = sql.SQL("SELECT MAX(extracted_at) FROM {schema}.{table}").format(
        schema=sql.Identifier(schema),
        table=sql.Identifier(table),
    )
    cur.execute(query)
    row = cur.fetchone()
    return row[0] if row else None


def upsert_rows(cur, schema, table, rows, overwrite_older=False):
    base_query = sql.SQL(
        """
        INSERT INTO {schema}.{table} (
            record_id,
            extract_id,
            source_date,
            extracted_at,
            payload,
            loaded_at
        )
        VALUES %s
        ON CONFLICT (record_id) DO UPDATE SET
            extract_id = EXCLUDED.extract_id,
            source_date = EXCLUDED.source_date,
            extracted_at = EXCLUDED.extracted_at,
            payload = EXCLUDED.payload,
            loaded_at = NOW()
        """
    ).format(
        schema=sql.Identifier(schema),
        table=sql.Identifier(table),
    )

    if not overwrite_older:
        query = base_query + sql.SQL(
            " WHERE EXCLUDED.extracted_at >= {schema}.{table}.extracted_at"
        ).format(
            schema=sql.Identifier(schema),
            table=sql.Identifier(table),
        )
    else:
        query = base_query

    execute_values(
        cur,
        query,
        rows,
        template="(%s, %s, %s, %s, %s::jsonb, NOW())",
        page_size=UPSERT_PAGE_SIZE,
    )


def run_load(
    config_path=LOADER_CONFIG_PATH,
    mode=None,
    target_date=None,
    days=None,
    data_dir=DATA_DIR,
):
    config = load_config(config_path)
    schema = config["schema"]
    tables = config["tables"]

    effective_mode = config["mode"] if mode is None else mode
    if effective_mode not in VALID_MODES:
        raise ValueError(f"Chế độ không hợp lệ: {effective_mode!r}. Chỉ hỗ trợ: {sorted(VALID_MODES)}")

    effective_target_date = config["lookback"]["target_date"] if target_date is None else parse_iso_date(target_date)
    effective_days = config["lookback"]["days"] if days is None else validate_lookback_days(days)

    start_date = None
    end_date = None
    if effective_mode == "lookback":
        start_date, end_date = resolve_lookback_dates(effective_target_date, effective_days)
        logger.info(
            "Bắt đầu load | mode=%s | schema=%s | window=%s..%s | tables=%s",
            effective_mode,
            schema,
            start_date,
            end_date,
            ",".join(tables),
        )
    else:
        logger.info(
            "Bắt đầu load | mode=%s | schema=%s | tables=%s",
            effective_mode,
            schema,
            ",".join(tables),
        )

    counts = {}
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            ensure_schema(cur, schema)
        conn.commit()

        for table in tables:
            try:
                with conn.cursor() as cur:
                    ensure_table(cur, schema, table)
                    if effective_mode == "incremental":
                        watermark = get_max_extracted_at(cur, schema, table)
                        files = find_parquet_files(data_dir, table)
                        rows = prepare_rows(files, min_extracted_at=watermark)
                    else:
                        files = find_parquet_files(
                            data_dir,
                            table,
                            start_date=start_date,
                            end_date=end_date,
                        )
                        rows = prepare_rows(files)

                    if rows:
                        upsert_rows(
                            cur,
                            schema,
                            table,
                            rows,
                            overwrite_older=(effective_mode == "lookback"),
                        )

                conn.commit()
                counts[table] = len(rows)
                if rows:
                    logger.info("Đã upsert %d dòng vào %s.%s", len(rows), schema, table)
                else:
                    logger.info("Bảng %s.%s: không có dữ liệu mới để nạp", schema, table)
            except Exception:
                conn.rollback()
                logger.exception("Lỗi khi nạp bảng %s.%s, đã rollback", schema, table)
                raise
    finally:
        conn.close()

    summary = " | ".join(f"{table}={count}" for table, count in counts.items())
    logger.info("Hoàn tất load | mode=%s | schema=%s | %s", effective_mode, schema, summary)
    return counts


if __name__ == "__main__":
    run_load()

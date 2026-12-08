from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


class ExtractValidationError(Exception):
    pass


class ParquetValidationError(Exception):
    pass


class LoadValidationError(Exception):
    pass


EXPECTED_COLUMNS = ["id", "payload", "is_deleted", "batch_id", "extracted_at"]
REQUIRED_ENTITIES = ("movie_genres", "movies", "tv", "tv_seasons", "people")


def validate_required_entities(config, required_entities=REQUIRED_ENTITIES):
    run_order = (config.get("pipeline") or {}).get("run_order") or []
    extract_entities = (config.get("extract") or {}).get("entities") or {}
    load_entities = (config.get("load") or {}).get("entities") or {}

    missing_order = [e for e in required_entities if e not in run_order]
    missing_extract = [e for e in required_entities if e not in extract_entities]
    missing_load = [e for e in required_entities if e not in load_entities]

    if missing_order or missing_extract or missing_load:
        raise ExtractValidationError(
            f"Thiếu bảng bắt buộc trong cấu hình | run_order={missing_order} | "
            f"extract={missing_extract} | load={missing_load}"
        )
    return list(run_order)


def validate_http_status(status_code, allowed_statuses=(200,)):
    if status_code not in allowed_statuses:
        raise ExtractValidationError(
            f"HTTP status không hợp lệ: {status_code} (cho phép: {allowed_statuses})"
        )


def validate_json_object(data, endpoint):
    if not isinstance(data, dict):
        raise ExtractValidationError(
            f"Response từ {endpoint} không phải JSON object (nhận {type(data).__name__})"
        )
    return data


def validate_changes_page(data, endpoint):
    validate_json_object(data, endpoint)
    results = data.get("results")
    if not isinstance(results, list):
        raise ExtractValidationError(
            f"Response từ {endpoint} thiếu mảng 'results' hợp lệ"
        )
    total_pages = data.get("total_pages", 1)
    if isinstance(total_pages, bool) or not isinstance(total_pages, int) or total_pages < 0:
        raise ExtractValidationError(
            f"Response từ {endpoint} có 'total_pages' không hợp lệ: {total_pages!r}"
        )
    return data


def validate_genres_response(data, response_key, endpoint):
    validate_json_object(data, endpoint)
    genres = data.get(response_key)
    if not isinstance(genres, list):
        raise ExtractValidationError(
            f"Response từ {endpoint} thiếu danh sách '{response_key}'"
        )
    for item in genres:
        if not isinstance(item, dict):
            raise ExtractValidationError(f"Phần tử genre không phải dict tại {endpoint}")
    return genres


def validate_detail_record(data, entity, endpoint):
    return validate_json_object(data, endpoint)


def _is_string_type(arrow_type):
    return pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type)


def validate_parquet_file(filepath, expected_count=None, allow_zero_records=True):
    path = Path(filepath)
    if not path.is_file():
        raise ParquetValidationError(f"Không tìm thấy file Parquet: {path}")

    try:
        table = pq.read_table(path)
    except Exception as exc:
        raise ParquetValidationError(f"Không thể đọc file Parquet {path}: {exc}") from exc

    actual_columns = list(table.schema.names)
    if actual_columns != EXPECTED_COLUMNS:
        raise ParquetValidationError(
            f"Schema cột không khớp tại {path}: nhận {actual_columns}, cần {EXPECTED_COLUMNS}"
        )

    schema = table.schema
    if not pa.types.is_int64(schema.field("id").type):
        raise ParquetValidationError(f"Cột 'id' phải là int64 tại {path}")
    if not _is_string_type(schema.field("payload").type):
        raise ParquetValidationError(f"Cột 'payload' phải là string tại {path}")
    if not pa.types.is_boolean(schema.field("is_deleted").type):
        raise ParquetValidationError(f"Cột 'is_deleted' phải là bool tại {path}")
    if not _is_string_type(schema.field("batch_id").type):
        raise ParquetValidationError(f"Cột 'batch_id' phải là string tại {path}")
    if not _is_string_type(schema.field("extracted_at").type):
        raise ParquetValidationError(f"Cột 'extracted_at' phải là string tại {path}")

    num_rows = table.num_rows
    if expected_count is not None and num_rows != expected_count:
        raise ParquetValidationError(
            f"Số dòng Parquet không khớp tại {path}: có {num_rows}, kỳ vọng {expected_count}"
        )
    if not allow_zero_records and num_rows == 0:
        raise ParquetValidationError(f"File Parquet rỗng (0 dòng) tại {path}")

    return num_rows


def validate_post_load_count(actual_count, expected_count, target_schema, target_table, batch_id):
    if int(actual_count) != int(expected_count):
        raise LoadValidationError(
            f"Đối soát số lượng thất bại tại {target_schema}.{target_table} "
            f"(batch_id={batch_id}): kỳ vọng {expected_count}, thực tế {actual_count}"
        )
    return int(actual_count)

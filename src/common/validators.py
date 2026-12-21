import pyarrow as pa
import pyarrow.parquet as pq

from src.common.minio_client import parse_s3_uri


class ExtractValidationError(Exception):
    pass


class ParquetValidationError(Exception):
    pass


class LoadValidationError(Exception):
    pass


EXPECTED_COLUMNS = ["id", "payload", "is_deleted", "batch_id", "extracted_at"]
REQUIRED_ENTITIES = ("movie_genres", "movies", "tv", "people")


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


def validate_parquet_table(table, expected_count=None, allow_zero_records=True, label="parquet"):
    actual_columns = list(table.schema.names)
    if actual_columns != EXPECTED_COLUMNS:
        raise ParquetValidationError(
            f"Schema cột không khớp tại {label}: nhận {actual_columns}, cần {EXPECTED_COLUMNS}"
        )

    schema = table.schema
    if not pa.types.is_int64(schema.field("id").type):
        raise ParquetValidationError(f"Cột 'id' phải là int64 tại {label}")
    if not _is_string_type(schema.field("payload").type):
        raise ParquetValidationError(f"Cột 'payload' phải là string tại {label}")
    if not pa.types.is_boolean(schema.field("is_deleted").type):
        raise ParquetValidationError(f"Cột 'is_deleted' phải là bool tại {label}")
    if not _is_string_type(schema.field("batch_id").type):
        raise ParquetValidationError(f"Cột 'batch_id' phải là string tại {label}")
    if not _is_string_type(schema.field("extracted_at").type):
        raise ParquetValidationError(f"Cột 'extracted_at' phải là string tại {label}")

    num_rows = table.num_rows
    if expected_count is not None and num_rows != expected_count:
        raise ParquetValidationError(
            f"Số dòng Parquet không khớp tại {label}: có {num_rows}, kỳ vọng {expected_count}"
        )
    if not allow_zero_records and num_rows == 0:
        raise ParquetValidationError(f"Dữ liệu Parquet rỗng (0 dòng) tại {label}")

    return num_rows


def read_and_validate_parquet_bytes(data, expected_count=None, allow_zero_records=True, label="parquet"):
    try:
        table = pq.read_table(pa.BufferReader(data))
    except Exception as exc:
        raise ParquetValidationError(f"Không thể đọc dữ liệu Parquet {label}: {exc}") from exc

    num_rows = validate_parquet_table(
        table,
        expected_count=expected_count,
        allow_zero_records=allow_zero_records,
        label=label,
    )
    return table, num_rows


def validate_parquet_bytes(data, expected_count=None, allow_zero_records=True, label="parquet"):
    _, num_rows = read_and_validate_parquet_bytes(
        data,
        expected_count=expected_count,
        allow_zero_records=allow_zero_records,
        label=label,
    )
    return num_rows


def validate_manifest_identity(manifest, entity, run_id):
    if not isinstance(manifest, dict) or manifest.get("entity") != entity:
        raise ParquetValidationError(f"Manifest không khớp entity {entity!r}")
    if manifest.get("run_id") != str(run_id):
        raise ParquetValidationError(f"Manifest không khớp run_id {run_id!r}")


def validate_manifest_structure(manifest, allow_zero_records=True, entity=None, run_id=None, label="_SUCCESS"):
    if not isinstance(manifest, dict) or not isinstance(manifest.get("parts"), list):
        raise ParquetValidationError(f"Manifest _SUCCESS không hợp lệ tại {label}")
    if entity is not None or run_id is not None:
        validate_manifest_identity(manifest, entity, run_id)
    if "total_records" not in manifest or isinstance(manifest["total_records"], bool):
        raise ParquetValidationError(f"Manifest _SUCCESS thiếu 'total_records' tại {label}")
    try:
        manifest_total = int(manifest["total_records"])
    except (TypeError, ValueError) as exc:
        raise ParquetValidationError(
            f"Manifest _SUCCESS có 'total_records' không hợp lệ tại {label}: {manifest['total_records']!r}"
        ) from exc
    if manifest_total < 0:
        raise ParquetValidationError(
            f"Manifest _SUCCESS có 'total_records' âm tại {label}: {manifest_total}"
        )
    if not allow_zero_records and manifest_total == 0:
        raise ParquetValidationError(f"Dataset Parquet rỗng (0 dòng) tại {label}")
    for part in manifest["parts"]:
        if not isinstance(part, dict) or not part.get("object_key"):
            raise ParquetValidationError(f"Thông tin part không hợp lệ trong {label}: {part!r}")
    return manifest


def read_and_validate_manifest(storage, run_uri, allow_zero_records=True, entity=None, run_id=None):
    if storage is None:
        raise ParquetValidationError("Thiếu MinioStorage để đọc manifest từ MinIO")
    bucket, prefix = parse_s3_uri(run_uri)
    if bucket != storage.bucket:
        raise ParquetValidationError(
            f"Bucket không khớp tại {run_uri}: nhận {bucket}, kỳ vọng {storage.bucket}"
        )
    normalized_prefix = prefix if not prefix or prefix.endswith("/") else f"{prefix}/"
    success_key = f"{normalized_prefix}_SUCCESS"

    if not storage.exists(success_key):
        raise ParquetValidationError(f"Thiếu marker _SUCCESS tại {storage.build_uri(success_key)}")

    try:
        manifest = storage.get_json(success_key)
    except Exception as exc:
        raise ParquetValidationError(f"Không thể đọc manifest _SUCCESS tại {success_key}: {exc}") from exc

    return validate_manifest_structure(
        manifest,
        allow_zero_records=allow_zero_records,
        entity=entity,
        run_id=run_id,
        label=success_key,
    )


def validate_run_parquet_dataset(storage, run_uri, expected_count=None, allow_zero_records=True, entity=None, run_id=None):
    manifest = read_and_validate_manifest(
        storage,
        run_uri,
        allow_zero_records=allow_zero_records,
        entity=entity,
        run_id=run_id,
    )

    total_rows = 0
    total_soft_deleted = 0
    for part in manifest["parts"]:
        object_key = part["object_key"]
        if not storage.exists(object_key):
            raise ParquetValidationError(f"Thiếu file part trên MinIO: {object_key}")
        data = storage.get_bytes(object_key)
        part_rows = validate_parquet_bytes(
            data,
            expected_count=part.get("record_count"),
            allow_zero_records=True,
            label=object_key,
        )
        total_rows += part_rows
        total_soft_deleted += int(part.get("soft_deleted_count", 0))

    manifest_total = int(manifest["total_records"])
    if total_rows != manifest_total:
        raise ParquetValidationError(
            f"Tổng số dòng trong các part ({total_rows}) không khớp manifest ({manifest_total}) tại {run_uri}"
        )
    if expected_count is not None and total_rows != int(expected_count):
        raise ParquetValidationError(
            f"Tổng số dòng dataset không khớp tại {run_uri}: có {total_rows}, kỳ vọng {expected_count}"
        )
    if not allow_zero_records and total_rows == 0:
        raise ParquetValidationError(f"Dataset Parquet rỗng (0 dòng) tại {run_uri}")

    return {
        "manifest": manifest,
        "record_count": total_rows,
        "soft_deleted_count": total_soft_deleted,
    }


def validate_post_load_count(actual_count, expected_count, target_schema, target_table, batch_id):
    if int(actual_count) != int(expected_count):
        raise LoadValidationError(
            f"Đối soát số lượng thất bại tại {target_schema}.{target_table} "
            f"(batch_id={batch_id}): kỳ vọng {expected_count}, thực tế {actual_count}"
        )
    return int(actual_count)

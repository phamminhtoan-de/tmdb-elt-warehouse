from datetime import datetime, timezone
import io
import json

import pyarrow as pa
import pyarrow.parquet as pq

from src.common.minio_client import parse_s3_uri

PARQUET_SCHEMA = pa.schema(
    [
        ("id", pa.int64()),
        ("payload", pa.string()),
        ("is_deleted", pa.bool_()),
        ("batch_id", pa.string()),
        ("extracted_at", pa.string()),
    ]
)


def get_utc_now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_record(record_id, payload_dict, batch_id, is_deleted=False, extracted_at=None):
    payload_str = (
        json.dumps(payload_dict, ensure_ascii=False)
        if payload_dict is not None
        else None
    )
    parsed_id = int(record_id) if record_id is not None and not isinstance(record_id, bool) else None
    return {
        "id": parsed_id,
        "payload": payload_str,
        "is_deleted": bool(is_deleted),
        "batch_id": str(batch_id),
        "extracted_at": extracted_at or get_utc_now_iso(),
    }


def convert_records_to_table(records):
    columns = {
        "id": [
            int(r["id"]) if r["id"] is not None and not isinstance(r["id"], bool) else None
            for r in records
        ],
        "payload": [r["payload"] for r in records],
        "is_deleted": [bool(r["is_deleted"]) for r in records],
        "batch_id": [str(r["batch_id"]) for r in records],
        "extracted_at": [str(r["extracted_at"]) for r in records],
    }
    return pa.Table.from_pydict(columns, schema=PARQUET_SCHEMA)


def convert_records_to_parquet_bytes(records, compression="snappy"):
    table = convert_records_to_table(records)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression=compression)
    return buffer.getvalue(), table.num_rows


class ParquetValidationError(Exception):
    pass


EXPECTED_COLUMNS = list(PARQUET_SCHEMA.names)


def is_string_type(arrow_type):
    return pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type)


ARROW_TYPE_CHECKERS = {
    pa.int64(): (pa.types.is_int64, "int64"),
    pa.string(): (is_string_type, "string"),
    pa.bool_(): (pa.types.is_boolean, "bool"),
}


def validate_parquet_table(table, expected_count=None, allow_zero_records=True, label="parquet"):
    actual_columns = list(table.schema.names)
    if actual_columns != EXPECTED_COLUMNS:
        raise ParquetValidationError(
            f"Schema cột không khớp tại {label}: nhận {actual_columns}, cần {EXPECTED_COLUMNS}"
        )

    schema = table.schema
    for field in PARQUET_SCHEMA:
        checker, type_label = ARROW_TYPE_CHECKERS[field.type]
        if not checker(schema.field(field.name).type):
            raise ParquetValidationError(f"Cột '{field.name}' phải là {type_label} tại {label}")

    num_rows = table.num_rows
    if expected_count is not None and num_rows != expected_count:
        raise ParquetValidationError(
            f"Số dòng Parquet không khớp tại {label}: có {num_rows}, kỳ vọng {expected_count}"
        )
    if not allow_zero_records and num_rows == 0:
        raise ParquetValidationError(f"Dữ liệu Parquet rỗng (0 dòng) tại {label}")

    return num_rows


def load_validated_parquet_table(data, expected_count=None, allow_zero_records=True, label="parquet"):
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
    _, num_rows = load_validated_parquet_table(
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


def load_validated_manifest(storage, run_uri, allow_zero_records=True, entity=None, run_id=None):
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
    manifest = load_validated_manifest(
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

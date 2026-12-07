from pathlib import Path

from psycopg2 import sql
import pyarrow as pa
import pyarrow.parquet as pq


class ExtractValidationError(Exception):
    pass


class ParquetValidationError(Exception):
    pass


class LoadValidationError(Exception):
    pass


EXPECTED_COLUMNS = ["id", "payload", "is_deleted", "batch_id", "extracted_at"]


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
        item_id = item.get("id")
        if isinstance(item_id, bool) or not isinstance(item_id, int):
            raise ExtractValidationError(
                f"Phần tử genre thiếu 'id' kiểu int hợp lệ tại {endpoint}: {item!r}"
            )
    return genres


def validate_detail_record(data, entity, endpoint, require_non_empty_id=True):
    validate_json_object(data, endpoint)
    if require_non_empty_id:
        record_id = data.get("id")
        if isinstance(record_id, bool) or not isinstance(record_id, int):
            raise ExtractValidationError(
                f"Bản ghi {entity} từ {endpoint} thiếu 'id' kiểu int hợp lệ: {record_id!r}"
            )
    if entity == "tv" and "seasons" in data and data["seasons"] is not None:
        if not isinstance(data["seasons"], list):
            raise ExtractValidationError(
                f"Bản ghi tv từ {endpoint} có trường 'seasons' không phải list"
            )
    return data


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

    for col in ("id", "is_deleted", "batch_id", "extracted_at"):
        if table.column(col).null_count > 0:
            raise ParquetValidationError(f"Cột bắt buộc '{col}' chứa giá trị NULL tại {path}")

    if num_rows > 0:
        ids = table.column("id").to_pylist()
        if len(ids) != len(set(ids)):
            raise ParquetValidationError(f"Phát hiện trùng khóa chính 'id' trong Parquet {path}")

        payloads = table.column("payload").to_pylist()
        deleted_flags = table.column("is_deleted").to_pylist()
        for record_id, payload, is_deleted in zip(ids, payloads, deleted_flags):
            if not is_deleted and (payload is None or not str(payload).strip()):
                raise ParquetValidationError(
                    f"Bản ghi id={record_id} không bị soft-delete nhưng payload bị NULL tại {path}"
                )

    return num_rows


def validate_pre_load(
    cur,
    staging_table,
    check_duplicate_pk=True,
    check_required_not_null=True,
):
    stg = sql.Identifier(staging_table)

    if check_duplicate_pk:
        dup_query = sql.SQL(
            """
            SELECT id, COUNT(*)
            FROM {stg}
            GROUP BY id
            HAVING COUNT(*) > 1
            LIMIT 5
            """
        ).format(stg=stg)
        cur.execute(dup_query)
        dups = cur.fetchall()
        if dups:
            raise LoadValidationError(
                f"Phát hiện trùng Primary Key 'id' trong staging {staging_table}: {dups}"
            )

    if check_required_not_null:
        null_query = sql.SQL(
            """
            SELECT COUNT(*)
            FROM {stg}
            WHERE id IS NULL
               OR is_deleted IS NULL
               OR batch_id IS NULL
               OR extracted_at IS NULL
               OR (NOT is_deleted AND payload IS NULL)
            """
        ).format(stg=stg)
        cur.execute(null_query)
        null_count = cur.fetchone()[0]
        if null_count > 0:
            raise LoadValidationError(
                f"Phát hiện {null_count} dòng vi phạm NOT NULL trong staging {staging_table}"
            )


def validate_post_load(cur, staging_table, target_schema, target_table, batch_id):
    stg = sql.Identifier(staging_table)
    schema_id = sql.Identifier(target_schema)
    table_id = sql.Identifier(target_table)

    cur.execute(sql.SQL("SELECT COUNT(*) FROM {stg}").format(stg=stg))
    staged_count = cur.fetchone()[0]

    missing_query = sql.SQL(
        """
        SELECT COUNT(*)
        FROM {stg} s
        LEFT JOIN {schema}.{table} t ON t.id = s.id
        WHERE t.id IS NULL
        """
    ).format(stg=stg, schema=schema_id, table=table_id)
    cur.execute(missing_query)
    missing_count = cur.fetchone()[0]
    if missing_count > 0:
        raise LoadValidationError(
            f"Post-load mismatch tại {target_schema}.{target_table}: thiếu {missing_count} bản ghi từ staging"
        )

    matched_query = sql.SQL(
        """
        SELECT COUNT(*)
        FROM {stg} s
        JOIN {schema}.{table} t ON t.id = s.id
        WHERE t.batch_id = %s
        """
    ).format(stg=stg, schema=schema_id, table=table_id)
    cur.execute(matched_query, (batch_id,))
    matched_count = cur.fetchone()[0]
    if matched_count != staged_count:
        raise LoadValidationError(
            f"Post-load batch mismatch tại {target_schema}.{target_table}: "
            f"staged={staged_count}, matched_in_target={matched_count}"
        )

    return staged_count

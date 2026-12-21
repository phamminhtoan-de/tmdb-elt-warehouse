from datetime import datetime, timezone
import io
import json

import pyarrow as pa
import pyarrow.parquet as pq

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


def read_parquet_bytes(data):
    reader = pa.BufferReader(data)
    return pq.read_table(reader)

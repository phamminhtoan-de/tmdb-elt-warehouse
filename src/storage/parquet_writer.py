from datetime import datetime, timezone
import json
from pathlib import Path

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


def utc_now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_record(record_id, payload_dict, batch_id, is_deleted=False, extracted_at=None):
    payload_str = (
        json.dumps(payload_dict, ensure_ascii=False)
        if payload_dict is not None
        else None
    )
    return {
        "id": int(record_id),
        "payload": payload_str,
        "is_deleted": bool(is_deleted),
        "batch_id": str(batch_id),
        "extracted_at": extracted_at or utc_now_iso(),
    }


def _deduplicate_records(records):
    by_id = {}
    for rec in records:
        rec_id = int(rec["id"])
        existing = by_id.get(rec_id)
        if existing is None or rec["extracted_at"] >= existing["extracted_at"]:
            by_id[rec_id] = rec
    return [by_id[rec_id] for rec_id in sorted(by_id)]


def _records_to_table(records):
    deduped = _deduplicate_records(records)
    columns = {
        "id": [int(r["id"]) for r in deduped],
        "payload": [r["payload"] for r in deduped],
        "is_deleted": [bool(r["is_deleted"]) for r in deduped],
        "batch_id": [str(r["batch_id"]) for r in deduped],
        "extracted_at": [str(r["extracted_at"]) for r in deduped],
    }
    return pa.Table.from_pydict(columns, schema=PARQUET_SCHEMA)


def write_parquet_file(records, filepath, compression="snappy"):
    target_path = Path(filepath)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    table = _records_to_table(records)
    pq.write_table(table, target_path, compression=compression)
    return table.num_rows


def next_part_index(work_dir):
    directory = Path(work_dir)
    if not directory.is_dir():
        return 1
    indices = []
    for path in directory.glob("part_*.parquet"):
        stem = path.stem
        suffix = stem.removeprefix("part_")
        if suffix.isdigit():
            indices.append(int(suffix))
    return (max(indices) + 1) if indices else 1


def write_batch_part(records, work_dir, part_index, compression="snappy"):
    part_path = Path(work_dir) / f"part_{part_index:04d}.parquet"
    write_parquet_file(records, part_path, compression=compression)
    return part_path


def merge_batch_parts(work_dir, final_filepath, compression="snappy", cleanup_parts=True):
    directory = Path(work_dir)
    part_files = sorted(directory.glob("part_*.parquet")) if directory.is_dir() else []

    merged_records = []
    for part_path in part_files:
        table = pq.read_table(part_path)
        for row in table.to_pylist():
            merged_records.append(row)

    deduped = _deduplicate_records(merged_records)
    row_count = write_parquet_file(deduped, final_filepath, compression=compression)
    soft_deleted_count = sum(1 for r in deduped if r["is_deleted"])

    if cleanup_parts and directory.is_dir():
        for part_path in part_files:
            part_path.unlink(missing_ok=True)
        changed_ids_file = directory / "changed_ids.json"
        changed_ids_file.unlink(missing_ok=True)
        try:
            directory.rmdir()
        except OSError:
            pass

    return row_count, soft_deleted_count

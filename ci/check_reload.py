"""Replay a synthetic Parquet part through the Bronze loader on PostgreSQL."""
import logging
from unittest.mock import Mock

from src.common.parquet_io import convert_records_to_parquet_bytes, make_record
from src.load.load_bronze import LoadSpec, run_load_in_cursor


def check_reload(cur):
    # A temporary table isolates this test from the dbt snapshot fixtures.
    cur.execute("create temp table reload_movies (like bronze.movies including defaults)")
    rows = [
        make_record(1, {"title": "First"}, "original"),
        make_record(2, {}, "original", is_deleted=True),
    ]
    data, count = convert_records_to_parquet_bytes(rows)
    storage = Mock()
    storage.get_bytes.return_value = data
    store = Mock()
    store.get_file_logs.return_value = {}
    manifest = {"total_records": count, "parts": [{"object_key": "part.parquet", "record_count": count}]}
    cur.execute("""
        insert into reload_movies (id, batch_id, payload, extracted_at)
        values (3, 'unrelated', '{}'::jsonb, now())
    """)
    for replace in (False, True):
        spec = LoadSpec(
            entity="movies", run_id="original", batch_id="original", mode="parquet",
            target_schema="pg_temp", target_table="reload_movies", parquet_path="part.parquet",
            batch_size=1, soft_delete_on_404=True, verify_post=True, replace=replace,
        )
        run_load_in_cursor(cur, store, storage, manifest, spec, None, logging.getLogger(__name__))
        cur.execute("select id, batch_id, payload->>'title', is_deleted from reload_movies order by id")
        actual = cur.fetchall()
        if actual != [(1, "original", "First", False), (2, "original", None, True),
                      (3, "unrelated", None, False)]:
            raise AssertionError(f"Unexpected Bronze rows after replace={replace}: {actual!r}")

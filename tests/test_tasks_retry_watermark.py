from datetime import date
import logging
from threading import Timer
import unittest

from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
from psycopg2 import OperationalError

from src import cli as cli_main
from src.pipeline import runner
from src.config.settings import load_ingestion_config
from src.load.connections import (
    compute_entity_lock_key,
    get_connection,
    release_entity_lock,
    try_acquire_entity_lock,
    wait_for_entity_lock,
)
from src.common.parquet import make_record, convert_records_to_parquet_bytes
from src.load.state_store import StateStore
from src.pipeline.tasks import initialize_database_task, run_extract_task, run_load_task
from src.common.validators import ParquetValidationError
from tests.fake_storage import FakeMinioStorage
from tests.log_support import isolate_logs as setUpModule


class FakeApiClient:
    def get_json(self, endpoint, params=None, allow_404_soft_delete=False):
        if endpoint.endswith("/changes"):
            return {"data": {"results": [{"id": 101, "adult": False}], "total_pages": 1}, "not_found": False}
        return {"data": {"id": 101, "title": "Fight Club"}, "not_found": False}

    def close(self):
        pass


class TestTasksMinioRetryAndWatermark(unittest.TestCase):
    def setUp(self):
        self.cfg = load_ingestion_config()
        self.cfg["load"]["target_schema"] = "tmp_plan_bronze_t4"
        self.cfg["load"]["metadata_schema"] = "tmp_plan_meta_t4"
        self.conn = get_connection()
        self.storage = FakeMinioStorage()
        initialize_database_task(conn=self.conn, config_override=self.cfg, storage=self.storage)
        self.store = StateStore(self.conn, metadata_schema="tmp_plan_meta_t4")

    def tearDown(self):
        self.conn.rollback()
        with self.conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS tmp_plan_bronze_t4 CASCADE")
            cur.execute("DROP SCHEMA IF EXISTS tmp_plan_meta_t4 CASCADE")
        self.conn.commit()
        self.conn.close()

    def test_init_db_task_applies_bucket_retention(self):
        self.assertIsNone(self.storage.ensured_retention_days)
        self.cfg["extract"]["storage"]["retention_days"] = 7
        initialize_database_task(conn=self.conn, config_override=self.cfg, storage=self.storage)
        self.assertEqual(self.storage.ensured_retention_days, 7)

    def test_load_rejects_wrong_manifest_identity(self):
        for entity, run_id in [("tv", "a"), ("movies", "b")]:
            with self.subTest(entity=entity, run_id=run_id):
                self.storage.put_json("batch/_SUCCESS", {
                    "entity": entity, "run_id": run_id, "parts": [], "total_records": 0
                })
                with self.assertRaises(ParquetValidationError):
                    run_load_task(
                        "movies", "a", self.storage.build_uri("batch/"), synced_date="2026-12-08",
                        conn=self.conn, config_override=self.cfg, storage=self.storage,
                    )
                self.assertIsNone(self.store.get_watermark("movies"))

    def test_load_retry_next_day_reads_checkpoint_end_date_and_never_rewinds(self):
        self.cfg["extract"]["default_mode"] = "incremental"
        api = FakeApiClient()

        ext_08 = run_extract_task(
            entity="movies",
            run_id="scheduled__2026-12-08",
            run_date_utc="2026-12-08",
            api_client=api,
            conn=self.conn,
            config_override=self.cfg,
            storage=self.storage,
        )
        self.assertEqual(ext_08["window_end_date"], "2026-12-08")
        self.assertTrue(ext_08["parquet_path"].startswith("s3://tmdb-raw/"))

        ext_08_reuse = run_extract_task(
            entity="movies",
            run_id="scheduled__2026-12-08",
            run_date_utc="2026-12-09",
            api_client=api,
            conn=self.conn,
            config_override=self.cfg,
            storage=self.storage,
        )
        self.assertEqual(ext_08_reuse["window_end_date"], "2026-12-08")

        load_08 = run_load_task(
            entity="movies",
            run_id="scheduled__2026-12-08",
            parquet_path=ext_08["parquet_path"],
            synced_date=None,
            conn=self.conn,
            config_override=self.cfg,
            storage=self.storage,
        )
        self.assertEqual(load_08["synced_date"], "2026-12-08")
        self.assertEqual(load_08["records_loaded"], 1)
        self.assertTrue(load_08["watermark_updated"])
        repeat = run_load_task(
            "movies", "scheduled__2026-12-08", ext_08["parquet_path"],
            conn=self.conn, config_override=self.cfg, storage=self.storage,
        )
        self.assertTrue(repeat["skipped"])
        self.assertFalse(repeat["watermark_updated"])
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 8))

        ext_09 = run_extract_task(
            entity="movies",
            run_id="scheduled__2026-12-09",
            run_date_utc="2026-12-09",
            api_client=api,
            conn=self.conn,
            config_override=self.cfg,
            storage=self.storage,
        )
        run_load_task(
            entity="movies",
            run_id="scheduled__2026-12-09",
            parquet_path=ext_09["parquet_path"],
            synced_date=None,
            conn=self.conn,
            config_override=self.cfg,
            storage=self.storage,
        )
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 9))

        ext_07 = run_extract_task(
            entity="movies",
            run_id="scheduled__2026-12-07",
            run_date_utc="2026-12-07",
            api_client=api,
            conn=self.conn,
            config_override=self.cfg,
            storage=self.storage,
        )
        load_07 = run_load_task(
            entity="movies",
            run_id="scheduled__2026-12-07",
            parquet_path=ext_07["parquet_path"],
            synced_date=None,
            conn=self.conn,
            config_override=self.cfg,
            storage=self.storage,
        )
        self.assertFalse(load_07["watermark_updated"])
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 9))

    def test_legacy_local_checkpoint_is_ignored_and_reextracted_to_minio(self):
        self.cfg["extract"]["default_mode"] = "incremental"
        self.store.save_checkpoint(
            run_id="legacy_local_run",
            entity="movies",
            phase="detail_fetch",
            status="COMPLETED",
            parquet_path="data/movies/dt=2026-12-08/movies.parquet",
            start_date=date(2026, 12, 7),
            end_date=date(2026, 12, 8),
        )
        res = run_extract_task(
            entity="movies",
            run_id="legacy_local_run",
            run_date_utc="2026-12-08",
            api_client=FakeApiClient(),
            conn=self.conn,
            config_override=self.cfg,
            storage=self.storage,
        )
        self.assertEqual(res["parquet_path"], "s3://tmdb-raw/movies/run_id=legacy_local_run/")

    def test_load_without_synced_date_or_checkpoint_raises_value_error(self):
        part_bytes, row_count = convert_records_to_parquet_bytes([make_record(101, {"title": "A"}, "b_orphan")])
        self.storage.put_bytes("movies/run_id=b_orphan/part-00001.parquet", part_bytes)
        self.storage.put_json(
            "movies/run_id=b_orphan/_SUCCESS",
            {
                "run_id": "b_orphan",
                "entity": "movies",
                "parts": [{"batch_index": 1, "object_key": "movies/run_id=b_orphan/part-00001.parquet", "record_count": row_count, "soft_deleted_count": 0}],
                "total_records": row_count,
                "soft_deleted_count": 0,
            },
        )
        with self.assertRaises(ValueError):
            run_load_task(
                entity="movies",
                run_id="b_orphan",
                parquet_path="s3://tmdb-raw/movies/run_id=b_orphan/",
                synced_date=None,
                conn=self.conn,
                config_override=self.cfg,
                storage=self.storage,
            )

    def test_failed_load_transaction_does_not_advance_watermark(self):
        part_bytes, row_count = convert_records_to_parquet_bytes(
            [{"id": 101, "payload": "{invalid-json", "is_deleted": False, "batch_id": "b_fail", "extracted_at": "2026-12-08T00:00:00Z"}]
        )
        self.storage.put_bytes("movies/run_id=b_fail/part-00001.parquet", part_bytes)
        self.storage.put_json(
            "movies/run_id=b_fail/_SUCCESS",
            {
                "run_id": "b_fail",
                "entity": "movies",
                "parts": [{"batch_index": 1, "object_key": "movies/run_id=b_fail/part-00001.parquet", "record_count": row_count, "soft_deleted_count": 0}],
                "total_records": row_count,
                "soft_deleted_count": 0,
            },
        )
        with self.assertRaises(Exception):
            run_load_task(
                entity="movies",
                run_id="b_fail",
                parquet_path="s3://tmdb-raw/movies/run_id=b_fail/",
                synced_date="2026-12-08",
                conn=self.conn,
                config_override=self.cfg,
                storage=self.storage,
            )
        self.assertIsNone(self.store.get_watermark("movies"))

    def put_multipart_dataset(self, entity, run_id, part_record_lists):
        prefix = f"{entity}/run_id={run_id}"
        parts = []
        total_records = 0
        total_soft_deleted = 0
        for idx, recs in enumerate(part_record_lists, start=1):
            part_bytes, row_count = convert_records_to_parquet_bytes(recs)
            key = f"{prefix}/part-{idx:05d}.parquet"
            self.storage.put_bytes(key, part_bytes)
            soft_del = sum(1 for r in recs if r["is_deleted"])
            parts.append(
                {
                    "batch_index": idx,
                    "object_key": key,
                    "record_count": row_count,
                    "soft_deleted_count": soft_del,
                }
            )
            total_records += row_count
            total_soft_deleted += soft_del
        self.storage.put_json(
            f"{prefix}/_SUCCESS",
            {
                "entity": entity,
                "run_id": run_id,
                "parts": parts,
                "total_records": total_records,
                "soft_deleted_count": total_soft_deleted,
            },
        )
        return f"s3://tmdb-raw/{prefix}/", parts, total_records

    def count_bronze_batch(self, table, batch_id):
        with self.conn.cursor() as cur:
            cur.execute(
                f"SELECT COUNT(*) FROM tmp_plan_bronze_t4.{table} WHERE batch_id = %s",
                (batch_id,),
            )
            return int(cur.fetchone()[0])

    def test_single_pass_reads_each_part_once_and_skips_succeeded_with_zero_reads(self):
        run_id = "multi_3_parts"
        part_lists = [
            [make_record(1, {"title": "M1"}, run_id), make_record(2, {"title": "M2"}, run_id)],
            [make_record(3, {"title": "M3"}, run_id)],
            [make_record(4, {"title": "M4"}, run_id), make_record(5, {"title": "M5"}, run_id)],
        ]
        run_uri, _, total = self.put_multipart_dataset("movies", run_id, part_lists)

        self.storage.reset_counters()
        res = run_load_task(
            "movies", run_id, run_uri, synced_date="2026-12-10",
            conn=self.conn, config_override=self.cfg, storage=self.storage,
        )
        self.assertEqual(res["records_loaded"], total)
        self.assertEqual(self.storage.parquet_read_count(), 3)
        self.assertEqual(self.count_bronze_batch("movies", run_id), 5)

        self.storage.reset_counters()
        repeat = run_load_task(
            "movies", run_id, run_uri, synced_date="2026-12-10",
            conn=self.conn, config_override=self.cfg, storage=self.storage,
        )
        self.assertTrue(repeat["skipped"])
        self.assertEqual(self.storage.parquet_read_count(), 0)
        self.assertEqual(self.storage.parquet_bytes_read(), 0)

    def test_empty_batch_respects_allow_zero_records(self):
        run_uri, _, _ = self.put_multipart_dataset("movies", "empty_ok", [])
        res = run_load_task(
            "movies", "empty_ok", run_uri, synced_date="2026-12-10",
            conn=self.conn, config_override=self.cfg, storage=self.storage,
        )
        self.assertEqual(res["records_loaded"], 0)
        self.assertEqual(self.storage.parquet_read_count(), 0)

        self.cfg["extract"]["validation"] = {"allow_zero_records": False}
        with self.assertRaises(ParquetValidationError):
            run_load_task(
                "movies", "empty_fail",
                self.put_multipart_dataset("movies", "empty_fail", [])[0],
                synced_date="2026-12-10",
                conn=self.conn, config_override=self.cfg, storage=self.storage,
            )

    def test_load_validation_rejects_missing_part_bad_schema_and_count_mismatch(self):
        run_uri, parts, _ = self.put_multipart_dataset(
            "movies", "missing_p", [[make_record(1, {"title": "A"}, "missing_p")]]
        )
        del self.storage.objects[parts[0]["object_key"]]
        with self.assertRaises(ParquetValidationError):
            run_load_task(
                "movies", "missing_p", run_uri, synced_date="2026-12-10",
                conn=self.conn, config_override=self.cfg, storage=self.storage,
            )

        bad_table = pa.table({"id": pa.array(["not-int"], type=pa.string())})
        sink = pa.BufferOutputStream()
        pq.write_table(bad_table, sink)
        self.storage.put_bytes("movies/run_id=bad_schema/part-00001.parquet", sink.getvalue().to_pybytes())
        self.storage.put_json(
            "movies/run_id=bad_schema/_SUCCESS",
            {
                "entity": "movies",
                "run_id": "bad_schema",
                "parts": [{"batch_index": 1, "object_key": "movies/run_id=bad_schema/part-00001.parquet", "record_count": 1}],
                "total_records": 1,
            },
        )
        with self.assertRaises(ParquetValidationError):
            run_load_task(
                "movies", "bad_schema", "s3://tmdb-raw/movies/run_id=bad_schema/", synced_date="2026-12-10",
                conn=self.conn, config_override=self.cfg, storage=self.storage,
            )

        run_uri_m, parts_m, _ = self.put_multipart_dataset(
            "movies", "bad_total", [[make_record(1, {"title": "A"}, "bad_total")]]
        )
        self.storage.put_json(
            "movies/run_id=bad_total/_SUCCESS",
            {"entity": "movies", "run_id": "bad_total", "parts": parts_m, "total_records": 99},
        )
        with self.assertRaises(ParquetValidationError):
            run_load_task(
                "movies", "bad_total", run_uri_m, synced_date="2026-12-10",
                conn=self.conn, config_override=self.cfg, storage=self.storage,
            )

    def test_soft_delete_dual_counters_for_both_modes(self):
        run_id_on = "sd_on"
        recs_on = [
            make_record(1, {"title": "Live"}, run_id_on, is_deleted=False),
            make_record(2, None, run_id_on, is_deleted=True),
        ]
        uri_on, _, _ = self.put_multipart_dataset("movies", run_id_on, [recs_on])
        self.cfg["load"]["append"]["soft_delete_on_404"] = True
        res_on = run_load_task(
            "movies", run_id_on, uri_on, synced_date="2026-12-10",
            conn=self.conn, config_override=self.cfg, storage=self.storage,
        )
        self.assertEqual(res_on["records_loaded"], 2)
        self.assertEqual(self.count_bronze_batch("movies", run_id_on), 2)

        run_id_off = "sd_off"
        recs_off = [
            make_record(3, {"title": "Live"}, run_id_off, is_deleted=False),
            make_record(4, None, run_id_off, is_deleted=True),
        ]
        uri_off, _, _ = self.put_multipart_dataset("movies", run_id_off, [recs_off])
        self.cfg["load"]["append"]["soft_delete_on_404"] = False
        res_off = run_load_task(
            "movies", run_id_off, uri_off, synced_date="2026-12-11",
            conn=self.conn, config_override=self.cfg, storage=self.storage,
        )
        self.assertEqual(res_off["records_loaded"], 1)
        self.assertEqual(self.count_bronze_batch("movies", run_id_off), 1)

    def test_corrupt_last_part_rolls_back_first_part_and_retry_loads_once(self):
        run_id = "rollback_last_part"
        good_part1 = [make_record(10, {"title": "P1"}, run_id), make_record(11, {"title": "P2"}, run_id)]
        good_part2 = [make_record(12, {"title": "P3"}, run_id)]
        run_uri, parts, _ = self.put_multipart_dataset("movies", run_id, [good_part1, good_part2])
        good_part2_bytes = self.storage.objects[parts[1]["object_key"]]

        self.storage.put_bytes(parts[1]["object_key"], b"not-a-valid-parquet-file")
        with self.assertRaises(ParquetValidationError):
            run_load_task(
                "movies", run_id, run_uri, synced_date="2026-12-12",
                conn=self.conn, config_override=self.cfg, storage=self.storage,
            )

        self.assertEqual(self.count_bronze_batch("movies", run_id), 0)
        self.assertIsNone(self.store.get_watermark("movies"))

        self.storage.put_bytes(parts[1]["object_key"], good_part2_bytes)
        self.storage.reset_counters()
        res = run_load_task(
            "movies", run_id, run_uri, synced_date="2026-12-12",
            conn=self.conn, config_override=self.cfg, storage=self.storage,
        )
        self.assertEqual(res["records_loaded"], 3)
        self.assertEqual(self.storage.parquet_read_count(), 2)
        self.assertEqual(self.count_bronze_batch("movies", run_id), 3)
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 12))


class TestEntityAdvisoryLocks(unittest.TestCase):
    def setUp(self):
        self.cfg = load_ingestion_config()
        self.cfg["pipeline"]["name"] = "tmdb_elt_lock_test"
        self.cfg["load"]["target_schema"] = "tmp_lock_bronze"
        self.cfg["load"]["metadata_schema"] = "tmp_lock_meta"
        self.conn_a = get_connection()
        self.conn_b = get_connection()
        self.storage = FakeMinioStorage()
        initialize_database_task(conn=self.conn_a, config_override=self.cfg, storage=self.storage)

    def tearDown(self):
        for c in (self.conn_a, self.conn_b):
            try:
                if c and c.closed == 0:
                    release_entity_lock(c, self.cfg["pipeline"]["name"], "movies")
                    release_entity_lock(c, self.cfg["pipeline"]["name"], "tv")
            except Exception:
                pass
        cleaner = get_connection()
        try:
            with cleaner.cursor() as cur:
                cur.execute("DROP SCHEMA IF EXISTS tmp_lock_bronze CASCADE")
                cur.execute("DROP SCHEMA IF EXISTS tmp_lock_meta CASCADE")
            cleaner.commit()
        finally:
            cleaner.close()
        for c in (self.conn_a, self.conn_b):
            try:
                if c and c.closed == 0:
                    c.close()
            except Exception:
                pass

    def test_bronze_waits_for_extract_then_loads_once(self):
        pipeline = self.cfg["pipeline"]["name"]
        self.assertTrue(try_acquire_entity_lock(self.conn_a, pipeline, "movies"))

        def finish_extract_then_wait(conn, name, entity, timeout):
            self.assertEqual(timeout, 300)
            release = Timer(0.1, release_entity_lock, (self.conn_a, name, entity))
            release.start()
            try:
                return wait_for_entity_lock(conn, name, entity, 3)
            finally:
                release.join()

        with (
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config"),
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "get_connection", return_value=self.conn_b),
            patch.object(runner, "wait_for_entity_lock", side_effect=finish_extract_then_wait) as wait,
            patch.object(runner, "run_load_task", return_value={"skipped": False}) as load,
        ):
            result = runner.execute_step("load", "movies", planned_ids=["batch_1"], no_watermark=True)
        wait.assert_called_once()
        load.assert_called_once()
        self.assertEqual(result["movies:batch_1"]["status"], "SUCCESS")
        self.assertTrue(try_acquire_entity_lock(self.conn_a, pipeline, "movies"))

    def test_lock_timeout_preserves_owner_and_resets_waiting_session(self):
        pipeline = self.cfg["pipeline"]["name"]
        self.assertTrue(try_acquire_entity_lock(self.conn_a, pipeline, "movies"))
        with self.conn_b.cursor() as cur:
            cur.execute("SHOW lock_timeout")
            before = cur.fetchone()
        self.assertFalse(wait_for_entity_lock(self.conn_b, pipeline, "movies", 0.05))
        self.assertFalse(try_acquire_entity_lock(self.conn_b, pipeline, "movies"))
        self.assertTrue(release_entity_lock(self.conn_a, pipeline, "movies"))
        self.assertTrue(wait_for_entity_lock(self.conn_b, pipeline, "movies", 1))
        with self.conn_b.cursor() as cur:
            cur.execute("SHOW lock_timeout")
            self.assertEqual(cur.fetchone(), before)
        self.assertFalse(try_acquire_entity_lock(self.conn_a, pipeline, "movies"))

    def test_failed_load_after_reconnect_releases_replacement_session(self):
        pipeline = self.cfg["pipeline"]["name"]
        self.assertTrue(try_acquire_entity_lock(self.conn_a, pipeline, "movies"))
        with get_connection() as observer:
            self.addCleanup(observer.close)

            def fail_load(conn, **kwargs):
                if conn is self.conn_a:
                    conn.close()
                    raise OperationalError("lost original session")
                self.assertIs(conn, self.conn_b)
                self.assertFalse(try_acquire_entity_lock(observer, pipeline, "movies"))
                raise ParquetValidationError("invalid part")

            with (
                patch.object(runner, "run_load_task", side_effect=fail_load),
                patch.object(runner, "get_connection", return_value=self.conn_b),
                patch.object(runner.time, "sleep"),
                self.assertLogs(__name__, "WARNING") as retry_logs,
                self.assertRaisesRegex(ParquetValidationError, "invalid part"),
            ):
                runner.run_load_with_session_lock(
                    self.conn_a, pipeline, "movies", "retry", "s3://test/retry/",
                    None, self.cfg, self.storage, logging.getLogger(__name__),
                )
            self.assertIn("entity=movies | run_id=retry | status=RETRYING", retry_logs.output[0])
            self.assertTrue(self.conn_b.closed)
            self.assertTrue(try_acquire_entity_lock(observer, pipeline, "movies"))

    def test_lock_key_is_stable_and_distinct_per_entity(self):
        k1 = compute_entity_lock_key("tmdb_elt_lock_test", "movies")
        k2 = compute_entity_lock_key("tmdb_elt_lock_test", "movies")
        k3 = compute_entity_lock_key("tmdb_elt_lock_test", "tv")
        self.assertEqual(k1, k2)
        self.assertNotEqual(k1, k3)

    def test_lock_survives_checkpoint_commit_and_releases_on_unlock_or_close(self):
        pipeline = self.cfg["pipeline"]["name"]
        store_a = StateStore(self.conn_a, metadata_schema="tmp_lock_meta")

        self.assertTrue(try_acquire_entity_lock(self.conn_a, pipeline, "movies"))
        self.assertFalse(try_acquire_entity_lock(self.conn_b, pipeline, "movies"))
        self.assertTrue(try_acquire_entity_lock(self.conn_b, pipeline, "tv"))
        self.assertTrue(release_entity_lock(self.conn_b, pipeline, "tv"))

        store_a.save_checkpoint(
            run_id="mid_cp_run",
            entity="movies",
            phase="detail_fetch",
            status="IN_PROGRESS",
            start_date=date(2026, 12, 10),
            end_date=date(2026, 12, 11),
        )
        self.assertFalse(try_acquire_entity_lock(self.conn_b, pipeline, "movies"))

        self.assertTrue(release_entity_lock(self.conn_a, pipeline, "movies"))
        self.assertTrue(try_acquire_entity_lock(self.conn_b, pipeline, "movies"))

        self.conn_b.close()
        self.assertTrue(try_acquire_entity_lock(self.conn_a, pipeline, "movies"))
        self.assertTrue(release_entity_lock(self.conn_a, pipeline, "movies"))

    def test_cli_extract_skips_busy_entity_without_calling_api_and_exits_nonzero(self):
        self.cfg["extract"]["default_mode"] = "incremental"
        pipeline = self.cfg["pipeline"]["name"]
        self.assertTrue(try_acquire_entity_lock(self.conn_a, pipeline, "movies"))

        called_endpoints = []

        class TrackingApiClient:
            def __init__(self, *args, **kwargs):
                pass

            def get_json(self, endpoint, params=None, allow_404_soft_delete=False):
                called_endpoints.append(endpoint)
                if endpoint.endswith("/changes"):
                    return {"data": {"results": [{"id": 201}], "total_pages": 1}, "not_found": False}
                return {"data": {"id": 201, "name": "Show 201"}, "not_found": False}

            def close(self):
                pass

        with (
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config"),
            patch.object(runner, "TMDBApiClient", TrackingApiClient),
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "get_connection", return_value=self.conn_b),
        ):
            results = cli_main.main(["extract", "--entity", "movies,tv"])

        self.assertEqual(results["movies"]["status"], "BUSY")
        self.assertEqual(results["tv"]["status"], "SUCCESS")
        self.assertEqual(cli_main.get_cli_exit_code(results), 1)
        self.assertFalse(any("/movie" in ep for ep in called_endpoints))
        self.assertFalse(any(k.startswith("movies/") for k in self.storage.objects))
        self.assertTrue(any(k.startswith("tv/") for k in self.storage.objects))

    def test_planned_load_checks_lock_and_releases_after_error(self):
        pipeline = self.cfg["pipeline"]["name"]
        store_a = StateStore(self.conn_a, metadata_schema="tmp_lock_meta")
        run_id = "pend_batch"

        for entity, rec_id in (("movies", 11), ("tv", 22)):
            rec = make_record(rec_id, {"title": f"Item {rec_id}"}, run_id)
            p_bytes, cnt = convert_records_to_parquet_bytes([rec])
            key = f"{entity}/run_id={run_id}/part-00001.parquet"
            self.storage.put_bytes(key, p_bytes)
            self.storage.put_json(
                f"{entity}/run_id={run_id}/_SUCCESS",
                {
                    "entity": entity,
                    "run_id": run_id,
                    "parts": [{"batch_index": 1, "object_key": key, "record_count": cnt, "soft_deleted_count": 0}],
                    "total_records": cnt,
                    "soft_deleted_count": 0,
                },
            )
            store_a.save_checkpoint(
                run_id=run_id,
                entity=entity,
                phase="detail_fetch",
                status="COMPLETED",
                parquet_path=f"s3://tmdb-raw/{entity}/run_id={run_id}/",
                start_date=date(2026, 12, 10),
                end_date=date(2026, 12, 11),
            )

        self.assertTrue(try_acquire_entity_lock(self.conn_a, pipeline, "movies"))
        with (
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config"),
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "get_connection", return_value=self.conn_b),
        ):
            res1 = runner.execute_pipeline(
                "load", ["movies", "tv"], runner.Options(), config=self.cfg, planned_ids=[run_id]
            )

        self.assertEqual(res1["movies"]["status"], "BUSY")
        self.assertEqual(res1[f"tv:{run_id}"]["status"], "SUCCESS")
        self.assertEqual(cli_main.get_cli_exit_code(res1), 1)

        self.assertTrue(release_entity_lock(self.conn_a, pipeline, "movies"))
        self.conn_b = get_connection()
        with (
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config"),
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "get_connection", return_value=self.conn_b),
        ):
            res2 = runner.execute_pipeline(
                "load", ["movies", "tv"], runner.Options(), config=self.cfg, planned_ids=[run_id]
            )

        self.assertEqual(res2[f"movies:{run_id}"]["status"], "SUCCESS")
        self.assertEqual(cli_main.get_cli_exit_code(res2), 0)
        with self.conn_a.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM tmp_lock_bronze.movies WHERE batch_id = %s", (run_id,))
            self.assertEqual(int(cur.fetchone()[0]), 1)
            cur.execute("SELECT COUNT(*) FROM tmp_lock_bronze.tv WHERE batch_id = %s", (run_id,))
            self.assertEqual(int(cur.fetchone()[0]), 1)
        self.assertEqual(store_a.get_watermark("movies"), date(2026, 12, 11))
        self.assertEqual(store_a.get_watermark("tv"), date(2026, 12, 11))

        self.conn_b = get_connection()
        with (
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config"),
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "get_connection", return_value=self.conn_b),
            patch.object(runner, "run_extract_task", side_effect=RuntimeError("boom")),
        ):
            res_err = cli_main.main(["extract", "--entity", "movies"])
        self.assertEqual(res_err["movies"]["status"], "FAILED")
        self.assertTrue(try_acquire_entity_lock(self.conn_a, pipeline, "movies"))
        self.assertTrue(release_entity_lock(self.conn_a, pipeline, "movies"))

    def test_cli_load_discovers_pending_batches_and_skips_success(self):
        store_a = StateStore(self.conn_a, metadata_schema="tmp_lock_meta")

        for entity, run_id, rec_id in (
            ("movies", "m_done", 1),
            ("movies", "m_pending", 2),
            ("tv", "t_pending", 3),
        ):
            rec = make_record(rec_id, {"title": f"Item {rec_id}"}, run_id)
            p_bytes, cnt = convert_records_to_parquet_bytes([rec])
            key = f"{entity}/run_id={run_id}/part-00001.parquet"
            self.storage.put_bytes(key, p_bytes)
            self.storage.put_json(
                f"{entity}/run_id={run_id}/_SUCCESS",
                {
                    "entity": entity,
                    "run_id": run_id,
                    "parts": [{"batch_index": 1, "object_key": key, "record_count": cnt, "soft_deleted_count": 0}],
                    "total_records": cnt,
                    "soft_deleted_count": 0,
                },
            )
            store_a.save_checkpoint(
                run_id=run_id,
                entity=entity,
                phase="detail_fetch",
                status="COMPLETED",
                parquet_path=f"s3://tmdb-raw/{entity}/run_id={run_id}/",
                start_date=date(2026, 12, 10),
                end_date=date(2026, 12, 11),
            )
        store_a.upsert_batch_status("m_done", "movies", "SUCCESS", records_loaded=1)

        with (
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config"),
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "get_connection", return_value=self.conn_b),
        ):
            res_movies = cli_main.main(["load", "--entity", "movies"])
        self.assertEqual(list(res_movies.keys()), ["movies:m_pending"])
        self.assertEqual(res_movies["movies:m_pending"]["status"], "SUCCESS")

        self.conn_b = get_connection()
        with (
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config"),
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "get_connection", return_value=self.conn_b),
        ):
            res_all = cli_main.main(["load"])
        self.assertEqual(list(res_all.keys()), ["tv:t_pending"])
        self.assertEqual(res_all["tv:t_pending"]["status"], "SUCCESS")
        self.assertEqual(store_a.get_watermark("movies"), date(2026, 12, 11))
        self.assertEqual(store_a.get_watermark("tv"), date(2026, 12, 11))

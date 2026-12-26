from copy import deepcopy
from datetime import date
import unittest
from unittest.mock import MagicMock, patch

import requests

from src.common.parquet_io import (
    PARQUET_SCHEMA, convert_records_to_parquet_bytes, load_validated_parquet_table,
    make_record, validate_run_parquet_dataset,
)
from src.extract.api_client import ExtractValidationError
from src.load.load_bronze import load_parquet_to_target
from src.load.state_store import StateStore
from src.tasks import run_extract_task, run_load_task
from src.config.settings import (
    REQUIRED_ENTITIES, load_ingestion_config, validate_extract_config, validate_required_entities,
)
from src.extract.extract_tmdb import (
    TMDB_MAX_CHANGES_WINDOW_DAYS,
    compute_date_window,
    extract_entity,
    split_date_chunks,
)
from tests.helpers import FakeApiClient, FakeMinioStorage, InMemoryStateStore, isolate_logs as setUpModule


class TestExtract(unittest.TestCase):
    def test_config_and_limits_validation(self):
        cfg = load_ingestion_config()
        self.assertEqual(validate_required_entities(cfg), ["movie_genres", "movies", "tv", "people"])
        self.assertEqual(REQUIRED_ENTITIES, ("movie_genres", "movies", "tv", "people"))
        self.assertEqual(cfg["extract"]["storage"]["bucket"], "tmdb-raw")
        self.assertEqual(cfg["extract"]["full"]["max_batches_per_run"], 500)
        self.assertIsNone(cfg["extract"]["full"]["max_duration_minutes"])
        unlimited = deepcopy(cfg["extract"])
        unlimited["full"]["max_batches_per_run"] = None
        validate_extract_config(unlimited)

        for bad_full in (
            "invalid",
            {"max_batches_per_run": 0},
            {"max_batches_per_run": True},
            {"max_duration_minutes": 0},
            {"max_duration_minutes": -5},
            {"max_duration_minutes": False},
        ):
            with self.subTest(bad_full=bad_full):
                extract_cfg = deepcopy(cfg["extract"])
                extract_cfg["full"] = bad_full
                with self.assertRaises(ValueError):
                    validate_extract_config(extract_cfg)

    def test_internal_14_day_safety_net_splits_22_day_gap(self):
        self.assertEqual(TMDB_MAX_CHANGES_WINDOW_DAYS, 14)
        start, end = compute_date_window(
            last_synced_date=date(2026, 11, 18),
            incremental_cfg={"lookback_days": 1},
            today_utc="2026-12-08",
        )
        self.assertEqual((start, end), (date(2026, 11, 17), date(2026, 12, 8)))
        self.assertEqual(
            split_date_chunks(start, end),
            [(date(2026, 11, 17), date(2026, 11, 30)), (date(2026, 12, 1), date(2026, 12, 8))],
        )

    def test_incremental_extract_writes_parts_and_manifest(self):
        cfg = load_ingestion_config()
        cfg["extract"]["checkpoint"]["detail_batch_size"] = 2
        storage = FakeMinioStorage()
        store = InMemoryStateStore()
        api = FakeApiClient(changed_ids=[10, 20, 30])

        res = extract_entity(
            entity="movies",
            run_id="run_01",
            run_date_utc="2026-12-08",
            config=cfg,
            api_client=api,
            state_store=store,
            watermark_date=date(2026, 12, 7),
            mode="incremental",
            storage=storage,
        )

        self.assertEqual(res["parquet_path"], "s3://tmdb-raw/movies/run_id=run_01/")
        self.assertEqual(res["record_count"], 3)
        self.assertEqual(storage.get_json("movies/run_id=run_01/changed_ids.json"), {"batch_size": 2, "ids": [10, 20, 30]})
        verified = validate_run_parquet_dataset(storage, res["parquet_path"], expected_count=3)
        self.assertEqual(len(verified["manifest"]["parts"]), 2)

    def test_incremental_resume_and_404_soft_delete(self):
        cfg = load_ingestion_config()
        cfg["extract"]["checkpoint"]["detail_batch_size"] = 2
        storage = FakeMinioStorage()
        store = InMemoryStateStore()

        with self.assertRaisesRegex(ExtractValidationError, "changed_ids.json"):
            extract_entity(
                "movies", "missing", "2026-12-08", cfg, FakeApiClient(),
                store, None, "incremental", storage,
                resume_cps={"change_list": {"status": "IN_PROGRESS", "last_successful_page": 1}},
            )

        with self.assertRaises(RuntimeError):
            extract_entity(
                "movies", "run_resume", "2026-12-08", cfg,
                FakeApiClient(changed_ids=[1, 2, 3, 4], fail_ids={3}),
                store, date(2026, 12, 7), "incremental", storage,
            )

        batches = store.get_file_logs("run_resume", "movies")
        self.assertEqual((batches[1]["status"], batches[2]["status"]), ("EXTRACTED", "FAILED"))
        failed_batch = store.get_batch("run_resume", "movies")
        self.assertEqual(failed_batch["status"], "FAILED")
        self.assertEqual(failed_batch["retry_count"], 0)
        self.assertIn("Simulated API failure for 3", failed_batch["error_message"])

        cfg["extract"]["checkpoint"]["detail_batch_size"] = 99
        api_retry = FakeApiClient(changed_ids=[999])
        resume_cps = {
            "change_list": store.get_checkpoint("run_resume", "movies", "change_list"),
            "detail_fetch": store.get_checkpoint("run_resume", "movies", "detail_fetch"),
        }
        resumed = extract_entity(
            "movies", "run_resume", "2026-12-08", cfg, api_retry,
            store, date(2026, 12, 7), "incremental", storage, resume_cps=resume_cps,
        )
        self.assertFalse(any(ep.endswith("/changes") for ep, _ in api_retry.calls))
        self.assertEqual(sorted(ep for ep, _ in api_retry.calls), ["/movie/3", "/movie/4"])
        self.assertEqual(resumed["record_count"], 4)
        recovered_batch = store.get_batch("run_resume", "movies")
        self.assertEqual(recovered_batch["status"], "SUCCESS")
        self.assertEqual(recovered_batch["retry_count"], 1)
        self.assertIsNone(recovered_batch["error_message"])
        self.assertGreater(recovered_batch["total_bytes"], 0)
        recovered_files = store.get_file_logs("run_resume", "movies")
        self.assertEqual((recovered_files[1]["status"], recovered_files[2]["status"]), ("EXTRACTED", "EXTRACTED"))
        self.assertGreater(recovered_files[2]["file_size_bytes"], 0)

        empty = extract_entity(
            "movies", "run_empty", "2026-12-08", cfg, FakeApiClient(changed_ids=[]),
            store, date(2026, 12, 7), "incremental", storage,
        )
        self.assertEqual(empty["record_count"], 0)
        self.assertEqual(storage.get_json("movies/run_id=run_empty/_SUCCESS")["parts"], [])

        cfg["load"]["append"]["soft_delete_on_404"] = False
        skipped = extract_entity(
            "movies", "run_404", "2026-12-08", cfg, FakeApiClient(changed_ids=[1, 2], not_found_ids={2}),
            store, date(2026, 12, 7), "incremental", storage,
        )
        self.assertEqual(skipped["record_count"], 1)

        raw_bytes, _ = convert_records_to_parquet_bytes([make_record(None, None, "b1", is_deleted=True)])
        table, _ = load_validated_parquet_table(raw_bytes)
        self.assertEqual(table.schema, PARQUET_SCHEMA)

    def test_full_resumes_across_days_then_switches_to_changes(self):
        cfg = load_ingestion_config()
        cfg["extract"]["full"]["max_batches_per_run"] = 1
        cfg["extract"]["checkpoint"]["detail_batch_size"] = 1
        storage, store, api = FakeMinioStorage(), InMemoryStateStore(), FakeApiClient()

        def run(run_id, day):
            return extract_entity("movies", run_id, day, cfg, api, store, None, "full", storage)

        with patch("src.extract.extract_tmdb.fetch_export_rows", side_effect=[[(1, 5), (2, 4)], [(3, 1)]]) as export:
            self.assertTrue(run("first", "2026-12-08")["stopped"])
            self.assertEqual(run("resume", "2026-12-09")["processed_in_run"], 1)
            self.assertEqual(run("resume", "2026-12-09")["processed_in_run"], 0)
            export.assert_called_once()
            result = run("next", "2026-12-10")
            self.assertEqual(result["effective_mode"], "incremental")
            self.assertEqual(result["window_start_date"], date(2026, 12, 8))
            self.assertEqual(result["window_end_date"], date(2026, 12, 10))
            self.assertEqual(result["load_ids"], ["first", "resume", "next"])
            export.assert_called_once()
            self.assertEqual([ep for ep, _ in api.calls],
                             ["/movie/1", "/movie/2", "/movie/changes", "/movie/550"])

    def test_full_fallback_reuses_yesterdays_export_and_fetches_changes(self):
        cfg = load_ingestion_config()
        storage, store, api = FakeMinioStorage(), InMemoryStateStore(), FakeApiClient()
        unavailable = requests.HTTPError(response=MagicMock(status_code=404))
        with patch("src.extract.extract_tmdb.fetch_export_rows", side_effect=[unavailable, [(1, 5)]]) as export:
            for run_id in ("a", "b"):
                result = extract_entity("movies", run_id, "2026-12-08", cfg, api, store, None, "full", storage)
        self.assertEqual(export.call_count, 2)
        self.assertEqual(result["effective_mode"], "incremental")
        self.assertEqual(result["window_start_date"], date(2026, 12, 7))
        self.assertEqual(result["window_end_date"], date(2026, 12, 8))
        self.assertEqual([ep for ep, _ in api.calls], ["/movie/1", "/movie/changes", "/movie/550"])

    def test_load_reuses_checkpoint_and_copies_each_chunk_once(self):
        cfg = load_ingestion_config()
        cfg["load"]["append"]["batch_size"] = 2
        storage, store = FakeMinioStorage(), InMemoryStateStore()
        extract_entity("movies", "r", "2026-12-08", cfg, FakeApiClient([1, 2, 3]),
                       store, None, "incremental", storage)
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = (3,)
        with patch("src.tasks.StateStore") as state, patch.object(
            storage, "get_json", wraps=storage.get_json
        ) as read:
            db = state.return_value
            db.get_checkpoint.return_value = store.get_checkpoint("r", "movies", "detail_fetch")
            db.lock_batch_for_load.return_value = {"status": "PENDING"}
            db.get_file_logs.return_value = store.get_file_logs("r", "movies")
            result = run_load_task("movies", "r", conn=conn, config=cfg, storage=storage)
            db.get_checkpoint.assert_called_once_with("r", "movies", "detail_fetch")
            read.assert_called_once_with("movies/run_id=r/_SUCCESS")
            db.sync_batch_from_manifest.assert_called_once()
            db.mark_files_loaded.assert_called_once()
            db.upsert_bronze_transform_status.assert_any_call(
                "r",
                "movies",
                "SUCCESS",
                input_records=3,
                output_records=3,
                inserted_records=3,
                updated_records=0,
                rejected_records=0,
                target_schema="bronze",
                target_table="movies",
                cur=cur,
            )
            db.update_watermark.assert_called_once_with("movies", date(2026, 12, 8), "r", cur=cur)
        self.assertEqual(cur.copy_expert.call_count, 2)
        self.assertEqual(result["records_loaded"], 3)
        conn.commit.assert_called_once()

    def test_full_extract_stop_and_resume_limits(self):
        cfg = load_ingestion_config()
        cfg["extract"]["checkpoint"]["detail_batch_size"] = 2
        cfg["extract"]["api"]["max_concurrency"] = 1
        storage = FakeMinioStorage()
        store = InMemoryStateStore()
        api = FakeApiClient()

        with patch("src.extract.extract_tmdb.fetch_export_rows", return_value=[(2, 3), (1, 1), (8, 4), (5, 3), (8, 1)]) as export:
            stopped = extract_entity(
                "movies", "slice_empty", "2026-12-08", cfg, api, store, None, "full", storage,
                should_stop=lambda: True,
            )
            self.assertEqual(stopped["load_ids"], [])
            self.assertFalse(storage.exists("movies/run_id=slice_empty/_SUCCESS"))
            export.assert_not_called()

            cfg["extract"]["full"] = {"max_batches_per_run": 1, "max_duration_minutes": None}
            first = extract_entity("movies", "cap_1", "2026-12-08", cfg, api, store, None, "full", storage)
            self.assertTrue(first["stopped"])
            self.assertEqual((first["record_count"], first["remaining_ids_count"]), (2, 2))
            self.assertEqual(storage.get_json("movies/run_id=cap_1/ids-000000.json"), [8, 2, 5, 1])

            second = extract_entity("movies", "cap_2", "2026-12-08", cfg, api, store, None, "full", storage)
            self.assertFalse(second["stopped"])
            self.assertEqual((second["record_count"], second["remaining_ids_count"]), (2, 0))
            self.assertEqual(second["load_ids"], ["cap_1", "cap_2"])
            export.assert_called_once()

        ticks = iter([0.0, 10.0, 70.0, 70.0, 70.0])
        cfg["extract"]["full"] = {"max_batches_per_run": None, "max_duration_minutes": 1}
        with (
            patch("src.extract.extract_tmdb.fetch_export_rows", return_value=[(1, 5), (2, 4), (3, 3), (4, 2)]),
            patch("src.extract.extract_tmdb.monotonic", side_effect=lambda: next(ticks, 70.0)),
        ):
            timed = extract_entity(
                "movies", "time_cap", "2026-12-08", cfg, api, store, None, "full", storage, force=True
            )
        self.assertTrue(timed["stopped"])
        self.assertEqual((timed["record_count"], timed["remaining_ids_count"]), (2, 2))
        self.assertTrue(storage.exists("movies/run_id=time_cap/_SUCCESS"))
        timed_batch = store.get_batch("time_cap", "movies")
        self.assertEqual(timed_batch["status"], "SUCCESS")
        self.assertFalse(timed_batch["watermark_applied"])
        self.assertTrue(timed_batch["checkpoint"]["full_ids"]["has_remaining_ids"])
        self.assertIsNone(store.get_batch("slice_empty", "movies"))

        stop_calls = iter([False, False, False, True])
        with patch("src.extract.extract_tmdb.fetch_export_rows", return_value=[(1, 5)]):
            cfg["extract"]["full"] = {"max_batches_per_run": 1, "max_duration_minutes": None}
            stopped_after_start = extract_entity(
                "movies", "slice_stopped", "2026-12-08", cfg, api, store, None, "full", storage,
                force=True, should_stop=lambda: next(stop_calls, True),
            )
        self.assertTrue(stopped_after_start["stopped"])
        self.assertEqual(store.get_batch("slice_stopped", "movies")["status"], "STOPPED")

    def test_load_syncs_manifest_marks_loaded_and_invalidates_downstream_on_replace(self):
        cfg = load_ingestion_config()
        storage = FakeMinioStorage()
        extract_store = InMemoryStateStore()
        extract_entity(
            "movies", "legacy_run", "2026-12-08", cfg, FakeApiClient([10, 20]),
            extract_store, None, "incremental", storage,
        )
        manifest = storage.get_json("movies/run_id=legacy_run/_SUCCESS")

        # Load into a fresh metadata store simulating dropped/recreated metadata tables.
        fresh_store = InMemoryStateStore()
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = (2,)
        cur.rowcount = 2
        load_parquet_to_target(
            conn,
            "movies",
            "s3://tmdb-raw/movies/run_id=legacy_run/",
            "legacy_run",
            cfg["load"],
            state_store=fresh_store,
            synced_date=date(2026, 12, 8),
            storage=storage,
            manifest=manifest,
        )
        batch = fresh_store.get_batch("legacy_run", "movies")
        self.assertEqual(batch["source_type"], "parquet_sync")
        self.assertTrue(batch["watermark_applied"])
        self.assertEqual(fresh_store.get_watermark("movies"), date(2026, 12, 8))
        self.assertEqual(fresh_store.get_file_logs("legacy_run", "movies")[1]["status"], "LOADED")
        self.assertGreater(fresh_store.get_file_logs("legacy_run", "movies")[1]["file_size_bytes"], 0)
        bronze_tr = fresh_store.transforms[("movies:legacy_run", "bronze_movies", "bronze")]
        self.assertEqual((bronze_tr["status"], bronze_tr["output_records"]), ("SUCCESS", 2))

        # Simulate an older backfill batch not advancing watermark, and replace invalidating downstream.
        fresh_store.transforms[("movies:legacy_run", "stg_movies", "silver_stg")] = {
            "status": "SUCCESS",
            "target_layer": "silver_stg",
        }
        fresh_store.start_batch(
            "older_run", "movies", extract_mode="incremental", source_type="api_incremental"
        )
        self.assertFalse(fresh_store.update_watermark("movies", date(2026, 12, 5), "older_run"))
        self.assertEqual(fresh_store.get_watermark("movies"), date(2026, 12, 8))

        load_parquet_to_target(
            conn,
            "movies",
            "s3://tmdb-raw/movies/run_id=legacy_run/",
            "legacy_run",
            cfg["load"],
            state_store=fresh_store,
            synced_date=date(2026, 12, 8),
            storage=storage,
            manifest=manifest,
            replace=True,
        )
        self.assertEqual(
            fresh_store.transforms[("movies:legacy_run", "stg_movies", "silver_stg")]["status"],
            "STALE",
        )

    def test_state_store_sql_uses_only_three_metadata_tables(self):
        class _DummySql:
            def __init__(self):
                self.queries = []
                self.last = ""
            def execute(self, q, p=()):
                self.last = str(q)
                self.queries.append(self.last)
            def fetchone(self):
                if "SELECT run_id, checkpoint" in self.last:
                    return ("r1", {"phase": "full_ids", "full_ids": {"status": "IN_PROGRESS"}}, None, None)
                if "SELECT checkpoint" in self.last:
                    return ({}, None, None)
                if "to_regclass" in self.last:
                    return ("metadata.transform_log",)
                if "MAX(watermark_end)" in self.last:
                    return (date(2026, 12, 8),)
                return ("PENDING", 0)
            def fetchall(self):
                return []
            rowcount = 1
            def __enter__(self):
                return self
            def __exit__(self, *args):
                return False

        dummy_cur = _DummySql()
        dummy_conn = MagicMock()
        dummy_conn.cursor.return_value = dummy_cur

        store = StateStore(dummy_conn, metadata_schema="metadata")
        store.start_batch("r1", "movies", extract_mode="incremental", source_type="api_incremental")
        store.finish_batch("r1", "movies", "SUCCESS", total_records=5, total_files=1, total_bytes=123)
        store.get_watermark("movies")
        store.update_watermark("movies", date(2026, 12, 8), "r1")
        store.save_checkpoint("r1", "movies", "detail_fetch", "IN_PROGRESS", last_processed_id=10)
        store.get_checkpoint("r1", "movies", "detail_fetch")
        store.get_latest_full_checkpoint("movies")
        store.get_pending_full_runs("movies", "s3://tmdb-raw/movies/run_id=r1/full_ids.json")
        store.get_latest_bronze_load_date("movie_genres")
        store.init_file_logs("r1", "movies", "tmdb-raw", [(1, "movies/run_id=r1/part-00001.parquet")])
        store.get_file_logs("r1", "movies")
        store.upsert_file_log("r1", "movies", "tmdb-raw", 1, "p", "EXTRACTED", row_count=5, file_size_bytes=123)
        store.mark_files_loaded("r1", "movies", file_sizes={1: 123})
        store.get_successful_runs("movies", ["r1"])
        store.lock_batch_for_load("r1", "movies", dummy_cur)
        store.upsert_bronze_transform_status(
            "r1", "movies", "SUCCESS", input_records=5, output_records=5,
            inserted_records=5, target_schema="bronze", target_table="movies", cur=dummy_cur,
        )
        store.mark_downstream_transforms_stale("r1", "movies", dummy_cur)

        joined = "\n".join(dummy_cur.queries)
        for forbidden in (
            "pipeline_watermarks",
            "pipeline_checkpoints",
            "extract_batches",
            "ingestion_batches",
            "v_entity_watermarks",
        ):
            self.assertNotIn(forbidden, joined)
        for required in ("batch_log", "file_log", "transform_log"):
            self.assertIn(required, joined)

    def test_completed_full_auto_switches_to_incremental_unless_forced(self):
        cfg = load_ingestion_config()
        cfg["extract"]["checkpoint"]["detail_batch_size"] = 2
        cfg["extract"]["api"]["max_concurrency"] = 1
        cfg["extract"]["incremental"]["lookback_days"] = 0
        storage = FakeMinioStorage()
        store = InMemoryStateStore()
        api = FakeApiClient(changed_ids=[550, 551])

        with patch("src.extract.extract_tmdb.fetch_export_rows", return_value=[(10, 5), (20, 4)]):
            first = extract_entity("movies", "full_done", "2026-12-23", cfg, api, store, None, "full", storage)
        self.assertFalse(first["stopped"])
        self.assertEqual(first["remaining_ids_count"], 0)
        store.upsert_bronze_transform_status("full_done", "movies", "SUCCESS", input_records=2, output_records=2, inserted_records=2)

        conn = MagicMock()
        with (
            patch("src.tasks.StateStore", return_value=store),
            patch("src.extract.extract_tmdb.fetch_export_rows", side_effect=AssertionError("should not re-download export")),
        ):
            res = run_extract_task(
                "movies", "inc_day2", "2026-12-24", mode="full",
                api_client=api, conn=conn, config=cfg, storage=storage, force=False,
            )
        self.assertEqual(res["effective_mode"], "incremental")
        self.assertEqual((res["window_start_date"], res["window_end_date"]), ("2026-12-23", "2026-12-24"))
        self.assertNotEqual(storage.get_json("movies/run_id=inc_day2/_SUCCESS").get("mode"), "full")

        # Retrying the same run_id under mode=full must reuse incremental checkpoint cleanly.
        with (
            patch("src.tasks.StateStore", return_value=store),
            patch("src.extract.extract_tmdb.fetch_export_rows", side_effect=AssertionError("should not re-download export")),
        ):
            reused = run_extract_task(
                "movies", "inc_day2", "2026-12-24", mode="full",
                api_client=api, conn=conn, config=cfg, storage=storage, force=False,
            )
        self.assertEqual(reused["effective_mode"], "incremental")
        self.assertEqual((reused["window_start_date"], reused["window_end_date"]), ("2026-12-23", "2026-12-24"))

        # Watermark advances on day 3 after bronze load marks inc_day2 applied.
        store.update_watermark("movies", date(2026, 12, 24), "inc_day2")
        with (
            patch("src.tasks.StateStore", return_value=store),
            patch("src.extract.extract_tmdb.fetch_export_rows", side_effect=AssertionError("should not re-download export")),
        ):
            day3 = run_extract_task(
                "movies", "inc_day3", "2026-12-25", mode="full",
                api_client=api, conn=conn, config=cfg, storage=storage, force=False,
            )
        self.assertEqual(day3["effective_mode"], "incremental")
        self.assertEqual((day3["window_start_date"], day3["window_end_date"]), ("2026-12-24", "2026-12-25"))

        # Calling extract_entity directly with mode=full also auto-switches.
        with patch("src.extract.extract_tmdb.fetch_export_rows", side_effect=AssertionError("should not re-download export")):
            direct = extract_entity(
                "movies", "inc_direct", "2026-12-26", cfg, api, store, None, "full", storage, force=False
            )
        self.assertEqual(direct["effective_mode"], "incremental")
        self.assertEqual(direct["window_start_date"].isoformat(), "2026-12-24")
        self.assertEqual(direct["window_end_date"].isoformat(), "2026-12-26")

        # force=True still downloads a fresh Daily ID Export and starts full from offset 0.
        with (
            patch("src.tasks.StateStore", return_value=store),
            patch("src.extract.extract_tmdb.fetch_export_rows", return_value=[(100, 9), (200, 8)]) as export_mock,
        ):
            forced = run_extract_task(
                "movies", "forced_full", "2026-12-26", mode="full",
                api_client=api, conn=conn, config=cfg, storage=storage, force=True,
            )
        export_mock.assert_called_once()
        self.assertNotIn("effective_mode", forced)
        self.assertEqual(forced["record_count"], 2)

    def test_movie_genres_switches_to_incremental_after_bronze_load(self):
        cfg = load_ingestion_config()
        storage = FakeMinioStorage()
        store = InMemoryStateStore()
        api = FakeApiClient()
        conn = MagicMock()

        with patch("src.tasks.StateStore", return_value=store):
            first = run_extract_task(
                "movie_genres", "mg_full_1", "2026-12-23", mode="full",
                api_client=api, conn=conn, config=cfg, storage=storage, force=False,
            )
        self.assertNotIn("effective_mode", first)
        self.assertEqual(storage.get_json("movie_genres/run_id=mg_full_1/_SUCCESS").get("mode"), "full")
        self.assertEqual(store.get_batch("mg_full_1", "movie_genres")["extract_mode"], "full")

        store.upsert_bronze_transform_status(
            "mg_full_1", "movie_genres", "SUCCESS",
            input_records=1, output_records=1, inserted_records=1,
        )

        with patch("src.tasks.StateStore", return_value=store):
            switched = run_extract_task(
                "movie_genres", "mg_day2", "2026-12-24", mode="full",
                api_client=api, conn=conn, config=cfg, storage=storage, force=False,
            )
        self.assertEqual(switched["effective_mode"], "incremental")
        self.assertNotEqual(storage.get_json("movie_genres/run_id=mg_day2/_SUCCESS").get("mode"), "full")
        self.assertEqual(store.get_batch("mg_day2", "movie_genres")["extract_mode"], "incremental")

        with patch("src.tasks.StateStore", return_value=store):
            forced = run_extract_task(
                "movie_genres", "mg_forced", "2026-12-24", mode="full",
                api_client=api, conn=conn, config=cfg, storage=storage, force=True,
            )
        self.assertNotIn("effective_mode", forced)
        self.assertEqual(storage.get_json("movie_genres/run_id=mg_forced/_SUCCESS").get("mode"), "full")

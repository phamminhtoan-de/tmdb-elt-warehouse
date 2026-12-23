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
from src.tasks import run_load_task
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
        self.assertIsNone(cfg["extract"]["full"]["max_batches_per_run"])
        self.assertIsNone(cfg["extract"]["full"]["max_duration_minutes"])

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

        batches = store.get_extract_batches("run_resume", "movies")
        self.assertEqual((batches[1]["status"], batches[2]["status"]), ("SUCCESS", "FAILED"))

        cfg["extract"]["checkpoint"]["detail_batch_size"] = 99
        api_retry = FakeApiClient(changed_ids=[999])
        resume_cps = {
            "change_list": store.checkpoints[("run_resume", "movies", "change_list")],
            "detail_fetch": store.checkpoints[("run_resume", "movies", "detail_fetch")],
        }
        resumed = extract_entity(
            "movies", "run_resume", "2026-12-08", cfg, api_retry,
            store, date(2026, 12, 7), "incremental", storage, resume_cps=resume_cps,
        )
        self.assertFalse(any(ep.endswith("/changes") for ep, _ in api_retry.calls))
        self.assertEqual(sorted(ep for ep, _ in api_retry.calls), ["/movie/3", "/movie/4"])
        self.assertEqual(resumed["record_count"], 4)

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

    def test_full_refreshes_next_day_only_after_finishing_the_previous_export(self):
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
            self.assertEqual(run("next", "2026-12-10")["processed_in_run"], 1)
            self.assertEqual(run("again", "2026-12-10")["processed_in_run"], 0)
            self.assertEqual(export.call_count, 2)
            self.assertEqual([ep for ep, _ in api.calls], ["/movie/1", "/movie/2", "/movie/3"])

    def test_full_fallback_to_yesterday_does_not_repeat_on_same_day(self):
        cfg = load_ingestion_config()
        storage, store, api = FakeMinioStorage(), InMemoryStateStore(), FakeApiClient()
        unavailable = requests.HTTPError(response=MagicMock(status_code=404))
        with patch("src.extract.extract_tmdb.fetch_export_rows", side_effect=[unavailable, [(1, 5)]]) as export:
            for run_id in ("a", "b"):
                extract_entity("movies", run_id, "2026-12-08", cfg, api, store, None, "full", storage)
        self.assertEqual(export.call_count, 2)
        self.assertEqual(len(api.calls), 1)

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
            result = run_load_task("movies", "r", conn=conn, config=cfg, storage=storage)
            db.get_checkpoint.assert_called_once_with("r", "movies", "detail_fetch")
            read.assert_called_once_with("movies/run_id=r/_SUCCESS")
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

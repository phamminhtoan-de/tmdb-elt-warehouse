from datetime import date
import unittest

from src.config.settings import load_ingestion_config
from src.extract.extractor import (
    TMDB_MAX_CHANGES_WINDOW_DAYS,
    compute_date_window,
    extract_entity,
    split_date_chunks,
)
from src.extract.minio_writer import run_prefix
from src.common.parquet import PARQUET_SCHEMA, make_record, read_parquet_bytes, records_to_parquet_bytes
from src.common.validators import ExtractValidationError, validate_run_parquet_dataset
from tests.fake_storage import FakeMinioStorage


class FakeApiClient:
    def __init__(self, changed_ids=None, not_found_ids=None, fail_ids=None):
        self.calls = []
        self.changed_ids = changed_ids if changed_ids is not None else [550]
        self.not_found_ids = set(not_found_ids or [])
        self.fail_ids = set(fail_ids or [])

    def get_json(self, endpoint, params=None, allow_404_soft_delete=False):
        self.calls.append((endpoint, dict(params or {})))
        if endpoint.endswith("/changes"):
            results = [{"id": item_id, "adult": False} for item_id in self.changed_ids]
            return {"data": {"results": results, "total_pages": 1}, "not_found": False}
        if endpoint == "/genre/movie/list":
            return {"data": {"genres": [{"id": 28, "name": "Action"}]}, "not_found": False}
        item_id = int(endpoint.rsplit("/", 1)[-1])
        if item_id in self.fail_ids:
            raise RuntimeError(f"Simulated API failure for {item_id}")
        if item_id in self.not_found_ids:
            return {"data": None, "not_found": True}
        return {"data": {"id": item_id, "title": f"Movie {item_id}"}, "not_found": False}


class InMemoryStateStore:
    def __init__(self):
        self.checkpoints = {}
        self.extract_batches = {}

    def save_checkpoint(self, **kwargs):
        key = (kwargs["run_id"], kwargs["entity"], kwargs["phase"])
        self.checkpoints[key] = dict(kwargs)

    def init_extract_batches(self, run_id, entity, batches):
        bucket = self.extract_batches.setdefault((run_id, entity), {})
        for batch_index, object_key in batches:
            bucket.setdefault(
                batch_index,
                {
                    "batch_index": batch_index,
                    "object_key": object_key,
                    "record_count": 0,
                    "soft_deleted_count": 0,
                    "status": "PENDING",
                },
            )

    def get_extract_batches(self, run_id, entity):
        return dict(self.extract_batches.get((run_id, entity), {}))

    def upsert_extract_batch_status(
        self,
        run_id,
        entity,
        batch_index,
        object_key,
        status,
        record_count=0,
        soft_deleted_count=0,
    ):
        bucket = self.extract_batches.setdefault((run_id, entity), {})
        bucket[batch_index] = {
            "batch_index": batch_index,
            "object_key": object_key,
            "record_count": record_count,
            "soft_deleted_count": soft_deleted_count,
            "status": status,
        }


class TestExtractorMinioAndResume(unittest.TestCase):
    def test_missing_remaining_ids_stops_retry(self):
        cfg = load_ingestion_config()
        cfg["extract"]["incremental"]["max_ids_per_run"] = 1
        storage = FakeMinioStorage()
        state = InMemoryStateStore()
        api = FakeApiClient(changed_ids=[1, 2], fail_ids=[1])
        args = ("movies", "limited", "2026-12-08", cfg, api, state, None, "incremental", storage)
        with self.assertRaises(RuntimeError):
            extract_entity(*args)
        cp = state.checkpoints[("limited", "movies", "change_list")]
        storage.objects.pop("movies/run_id=limited/remaining_ids.json")
        api.fail_ids.clear()
        with self.assertRaisesRegex(ExtractValidationError, "remaining_ids.json"):
            extract_entity(*args, resume_cps={"change_list": cp})
        self.assertFalse(storage.exists("movies/run_id=limited/_SUCCESS"))

    def test_run_prefix_preserves_distinct_ids(self):
        ids = ["run 1", "run_1", "run/1", "run%201", "_run_1_"]
        self.assertEqual(len({run_prefix("movies", value) for value in ids}), len(ids))

    def test_missing_checkpoint_object_blocks_resume(self):
        for status in ["IN_PROGRESS", "COMPLETED"]:
            with self.subTest(status=status):
                api = FakeApiClient()
                checkpoint = {"status": status, "last_successful_page": 1}
                with self.assertRaisesRegex(ExtractValidationError, "changed_ids.json"):
                    extract_entity(
                        "movies", "missing", "2026-12-08", load_ingestion_config(), api,
                        InMemoryStateStore(), None, "incremental", FakeMinioStorage(),
                        resume_cps={"change_list": checkpoint},
                    )
                self.assertEqual(api.calls, [])

    def test_page_limit_resumes_without_skipping_ids(self):
        class PagedApi(FakeApiClient):
            def get_json(self, endpoint, params=None, allow_404_soft_delete=False):
                if endpoint.endswith("/changes"):
                    return {"data": {"total_pages": 2, "results": [{"id": params["page"]}]}}
                return super().get_json(endpoint, params, allow_404_soft_delete)

        cfg = load_ingestion_config()
        cfg["extract"]["incremental"]["max_pages"] = 1
        storage = FakeMinioStorage()
        state = InMemoryStateStore()
        args = ("movies", "paged", "2026-12-08", cfg, PagedApi(), state, None, "incremental", storage)
        with self.assertRaisesRegex(ExtractValidationError, "max_pages"):
            extract_entity(*args)
        cp = state.checkpoints[("paged", "movies", "change_list")]
        self.assertEqual(cp["status"], "IN_PROGRESS")
        self.assertEqual(cp["last_successful_page"], 1)
        self.assertFalse(storage.exists("movies/run_id=paged/_SUCCESS"))
        result = extract_entity(*args, resume_cps={"change_list": cp})
        self.assertEqual(result["record_count"], 2)
        self.assertEqual(storage.get_json("movies/run_id=paged/changed_ids.json")["ids"], [1, 2])

    def test_internal_14_day_safety_net_splits_22_day_gap(self):
        self.assertEqual(TMDB_MAX_CHANGES_WINDOW_DAYS, 14)
        start, end = compute_date_window(
            mode="incremental",
            last_synced_date=date(2026, 11, 18),
            incremental_cfg={"lookback_days": 1},
            today_utc="2026-12-08",
        )
        self.assertEqual((start, end), (date(2026, 11, 17), date(2026, 12, 8)))
        self.assertEqual(
            split_date_chunks(start, end),
            [(date(2026, 11, 17), date(2026, 11, 30)), (date(2026, 12, 1), date(2026, 12, 8))],
        )

    def test_incremental_writes_parts_changed_ids_and_success_manifest_to_minio(self):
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
        self.assertTrue(storage.exists("movies/run_id=run_01/changed_ids.json"))
        self.assertTrue(storage.exists("movies/run_id=run_01/part-00001.parquet"))
        self.assertTrue(storage.exists("movies/run_id=run_01/part-00002.parquet"))
        self.assertTrue(storage.exists("movies/run_id=run_01/_SUCCESS"))

        changed_doc = storage.get_json("movies/run_id=run_01/changed_ids.json")
        self.assertEqual(changed_doc, {"batch_size": 2, "ids": [10, 20, 30]})

        verified = validate_run_parquet_dataset(storage, res["parquet_path"], expected_count=3)
        self.assertEqual(verified["record_count"], 3)
        self.assertEqual(len(verified["manifest"]["parts"]), 2)

    def test_resume_reads_changed_ids_keeps_locked_batch_size_and_overwrites_failed_batch(self):
        cfg = load_ingestion_config()
        cfg["extract"]["checkpoint"]["detail_batch_size"] = 2
        storage = FakeMinioStorage()
        store = InMemoryStateStore()

        api_fail = FakeApiClient(changed_ids=[1, 2, 3, 4], fail_ids={3})
        with self.assertRaises(RuntimeError):
            extract_entity(
                entity="movies",
                run_id="run_resume",
                run_date_utc="2026-12-08",
                config=cfg,
                api_client=api_fail,
                state_store=store,
                watermark_date=date(2026, 12, 7),
                mode="incremental",
                storage=storage,
            )

        batches_after_fail = store.get_extract_batches("run_resume", "movies")
        self.assertEqual(batches_after_fail[1]["status"], "SUCCESS")
        self.assertEqual(batches_after_fail[2]["status"], "FAILED")
        self.assertFalse(storage.exists("movies/run_id=run_resume/_SUCCESS"))

        cfg["extract"]["checkpoint"]["detail_batch_size"] = 99
        api_retry = FakeApiClient(changed_ids=[999])
        resume_cps = {
            "change_list": store.checkpoints[("run_resume", "movies", "change_list")],
            "detail_fetch": store.checkpoints[("run_resume", "movies", "detail_fetch")],
        }
        res = extract_entity(
            entity="movies",
            run_id="run_resume",
            run_date_utc="2026-12-08",
            config=cfg,
            api_client=api_retry,
            state_store=store,
            watermark_date=date(2026, 12, 7),
            mode="incremental",
            storage=storage,
            resume_cps=resume_cps,
        )

        self.assertFalse(any(ep.endswith("/changes") for ep, _ in api_retry.calls))
        detail_eps = sorted(ep for ep, _ in api_retry.calls)
        self.assertEqual(detail_eps, ["/movie/3", "/movie/4"])
        self.assertEqual(res["record_count"], 4)
        self.assertTrue(storage.exists("movies/run_id=run_resume/_SUCCESS"))

    def test_empty_changed_ids_and_404_skip_and_fixed_schema(self):
        cfg = load_ingestion_config()
        storage = FakeMinioStorage()
        store = InMemoryStateStore()

        res_empty = extract_entity(
            entity="movies",
            run_id="run_empty",
            run_date_utc="2026-12-08",
            config=cfg,
            api_client=FakeApiClient(changed_ids=[]),
            state_store=store,
            watermark_date=date(2026, 12, 7),
            mode="incremental",
            storage=storage,
        )
        self.assertEqual(res_empty["record_count"], 0)
        manifest = storage.get_json("movies/run_id=run_empty/_SUCCESS")
        self.assertEqual(manifest["parts"], [])
        self.assertEqual(manifest["total_records"], 0)

        cfg["load"]["append"]["soft_delete_on_404"] = False
        res_404 = extract_entity(
            entity="movies",
            run_id="run_404",
            run_date_utc="2026-12-08",
            config=cfg,
            api_client=FakeApiClient(changed_ids=[1, 2], not_found_ids={2}),
            state_store=store,
            watermark_date=date(2026, 12, 7),
            mode="incremental",
            storage=storage,
        )
        self.assertEqual(res_404["record_count"], 1)

        raw_bytes, _ = records_to_parquet_bytes([make_record(None, None, "b1", is_deleted=True)])
        table = read_parquet_bytes(raw_bytes)
        self.assertEqual(table.schema, PARQUET_SCHEMA)

    def test_full_strategy_writes_part_and_success_manifest(self):
        cfg = load_ingestion_config()
        storage = FakeMinioStorage()
        store = InMemoryStateStore()
        res = extract_entity(
            entity="movie_genres",
            run_id="run_full",
            run_date_utc="2026-12-08",
            config=cfg,
            api_client=FakeApiClient(),
            state_store=store,
            watermark_date=None,
            mode="incremental",
            storage=storage,
        )
        self.assertEqual(res["parquet_path"], "s3://tmdb-raw/movie_genres/run_id=run_full/")
        self.assertTrue(storage.exists("movie_genres/run_id=run_full/part-00001.parquet"))
        self.assertTrue(storage.exists("movie_genres/run_id=run_full/_SUCCESS"))

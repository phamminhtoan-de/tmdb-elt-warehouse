from datetime import date
import unittest
from unittest.mock import patch

from src import cli
from src.pipeline import runner
from src.pipeline.ops_plan import build_plan

from src.config.settings import load_ingestion_config
from src.common.validators import LoadValidationError
from src.load.connections import get_connection
from src.load.state_store import StateStore
from src.pipeline.discovery import discover_runs
from src.pipeline.tasks import init_db_task, run_extract_task, run_load_task
from tests.fake_storage import FakeMinioStorage

BRONZE = "tmp_plan_bronze_replay"
META = "tmp_plan_meta_replay"


class CountingApiClient:
    def __init__(self):
        self.calls = 0

    def get_json(self, endpoint, params=None, allow_404_soft_delete=False):
        self.calls += 1
        if endpoint.endswith("/changes"):
            return {"data": {"results": [{"id": 101, "adult": False}], "total_pages": 1}, "not_found": False}
        return {"data": {"id": 101, "title": "Fight Club"}, "not_found": False}

    def close(self):
        pass


class TestForceExtractAndReplayLoad(unittest.TestCase):
    def setUp(self):
        self.cfg = load_ingestion_config()
        self.cfg["load"]["target_schema"] = BRONZE
        self.cfg["load"]["metadata_schema"] = META
        self.conn = get_connection()
        self.storage = FakeMinioStorage()
        init_db_task(conn=self.conn, config_override=self.cfg, storage=self.storage)
        self.store = StateStore(self.conn, metadata_schema=META)
        self.api = CountingApiClient()

    def tearDown(self):
        self.conn.rollback()
        with self.conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {BRONZE} CASCADE")
            cur.execute(f"DROP SCHEMA IF EXISTS {META} CASCADE")
        self.conn.commit()
        self.conn.close()

    def extract(self, run_id="bf_1", **kwargs):
        return run_extract_task(
            entity="movies", run_id=run_id, run_date_utc="2026-12-08", api_client=self.api,
            conn=self.conn, config_override=self.cfg, storage=self.storage, **kwargs,
        )

    def load(self, ext, **kwargs):
        return run_load_task(
            entity="movies", run_id=ext["run_id"], parquet_path=ext["parquet_path"],
            conn=self.conn, config_override=self.cfg, storage=self.storage, **kwargs,
        )

    def bronze_count(self, run_id):
        with self.conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {BRONZE}.movies WHERE batch_id = %s", (run_id,))
            return cur.fetchone()[0]

    def test_airflow_scan_and_load_without_cli_or_api(self):
        self.load(self.extract("old"), update_watermark=False)
        self.extract("new")
        plan = build_plan({"source":"parquet"}, ["movies"], "stamp", "2026-12-08")
        with (
            patch.object(runner, "build_storage", return_value=self.storage),
            patch.object(runner, "load_ingestion_config", return_value=self.cfg),
            patch.object(runner, "validate_config") as validate,
            patch.object(runner, "TMDBApiClient") as api,
            patch.object(runner, "init_db_task") as init,
        ):
            scan = runner.scan_entity("movies", plan)
            self.assertEqual(scan["ids"], ["new"])
            self.assertEqual(self.bronze_count("new"), 0)
            preview = cli.main(["--dry-run", "load", "--discover-from-minio", "--entity", "movies"])
            self.assertEqual(list(preview), ["movies:new"])
            self.assertEqual(self.bronze_count("new"), 0)
            runner.execute_step("load", "movies", planned_ids=scan["ids"], no_watermark=True)
            self.assertEqual(self.bronze_count("new"), 1)
            self.assertIsNone(self.store.get_watermark("movies"))
            self.assertEqual(runner.scan_entity("movies", plan)["ids"], [])
            validate.assert_called_with(self.cfg, require_api=False)
            init.assert_not_called()
            api.assert_not_called()

    def test_replace_reloads_success_batch_without_duplicates(self):
        ext = self.extract()
        first = self.load(ext, update_watermark=False)
        self.assertEqual(first["records_loaded"], 1)
        self.assertEqual(self.bronze_count("bf_1"), 1)

        skipped = self.load(ext, update_watermark=False)
        self.assertTrue(skipped["skipped"], "không replace thì batch SUCCESS phải bị bỏ qua")
        self.assertEqual(self.bronze_count("bf_1"), 1)

        replayed = self.load(ext, update_watermark=False, replace=True)
        self.assertFalse(replayed["skipped"])
        self.assertEqual(replayed["records_loaded"], 1)
        self.assertEqual(self.bronze_count("bf_1"), 1, "replace không được sinh dòng trùng")

    def test_replace_only_touches_its_own_batch(self):
        a = self.extract("bf_a")
        b = self.extract("bf_b")
        self.load(a, update_watermark=False)
        self.load(b, update_watermark=False)
        self.load(a, update_watermark=False, replace=True)
        self.assertEqual(self.bronze_count("bf_a"), 1)
        self.assertEqual(self.bronze_count("bf_b"), 1)

    def test_update_watermark_false_does_not_need_checkpoint_and_keeps_watermark(self):
        ext = self.extract()
        res = self.load(ext, update_watermark=False)
        self.assertIsNone(res["synced_date"])
        self.assertFalse(res["watermark_updated"])
        self.assertIsNone(self.store.get_watermark("movies"))

        self.load(ext, replace=True, synced_date="2026-12-08")
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 8))

    def test_force_calls_api_again_instead_of_reusing_completed_dataset(self):
        self.extract()
        calls_after_first = self.api.calls
        self.extract()
        self.assertEqual(self.api.calls, calls_after_first, "không force thì phải tái sử dụng dataset")
        forced = self.extract(force=True)
        self.assertGreater(self.api.calls, calls_after_first)
        self.assertEqual(forced["record_count"], 1)

    def test_discovery_finds_extracted_run_and_replay_works_without_metadata(self):
        ext = self.extract("bf_dr")
        self.load(ext, update_watermark=False)
        with self.conn.cursor() as cur:
            cur.execute(f"DELETE FROM {META}.pipeline_checkpoints")
            cur.execute(f"DELETE FROM {META}.ingestion_batches")
        self.conn.commit()

        items = discover_runs(self.storage, "movies")
        self.assertEqual([i["run_id"] for i in items], ["bf_dr"])
        # Mất metadata nhưng bronze còn dữ liệu: nạp không replace bị đối soát chặn (không sinh trùng).
        with self.assertRaises(LoadValidationError):
            run_load_task(
                entity="movies", run_id=items[0]["run_id"], parquet_path=items[0]["parquet_path"],
                conn=self.conn, config_override=self.cfg, storage=self.storage,
                update_watermark=False,
            )
        self.assertEqual(self.bronze_count("bf_dr"), 1)

        again = run_load_task(
            entity="movies", run_id="bf_dr", parquet_path=items[0]["parquet_path"],
            conn=self.conn, config_override=self.cfg, storage=self.storage,
            update_watermark=False, replace=True,
        )
        self.assertFalse(again["skipped"])
        self.assertEqual(self.bronze_count("bf_dr"), 1, "replace dọn sạch dòng cũ rồi nạp lại còn 1")


if __name__ == "__main__":
    unittest.main()

from datetime import date
import tempfile
import unittest

from src.config.settings import load_ingestion_config
from src.load.database import get_connection
from src.parquet_writer import make_record, write_parquet_file
from src.store import StateStore
from src.tasks import init_db_task, run_extract_task, run_load_task


class FakeApiClient:
    def get_json(self, endpoint, params=None, allow_404_soft_delete=False):
        if endpoint.endswith("/changes"):
            return {"data": {"results": [{"id": 101, "adult": False}], "total_pages": 1}, "not_found": False}
        return {"data": {"id": 101, "title": "Fight Club"}, "not_found": False}

    def close(self):
        pass


class TestTasksRetryAndWatermark(unittest.TestCase):
    def setUp(self):
        self.cfg = load_ingestion_config()
        self.cfg["load"]["target_schema"] = "tmp_plan_bronze_t4"
        self.cfg["load"]["metadata_schema"] = "tmp_plan_meta_t4"
        self.conn = get_connection()
        init_db_task(conn=self.conn, config_override=self.cfg)
        self.store = StateStore(self.conn, metadata_schema="tmp_plan_meta_t4")

    def tearDown(self):
        self.conn.rollback()
        with self.conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS tmp_plan_bronze_t4 CASCADE")
            cur.execute("DROP SCHEMA IF EXISTS tmp_plan_meta_t4 CASCADE")
        self.conn.commit()
        self.conn.close()

    def test_load_retry_next_day_uses_extract_metadata_end_date_and_never_rewinds(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            self.cfg["extract"]["storage"]["base_dir"] = tmpdir
            api = FakeApiClient()

            ext_08 = run_extract_task(
                entity="movies",
                run_id="scheduled__2026-12-08",
                run_date_utc="2026-12-08",
                api_client=api,
                conn=self.conn,
                config_override=self.cfg,
            )
            self.assertEqual(ext_08["window_end_date"], "2026-12-08")

            ext_08_reuse = run_extract_task(
                entity="movies",
                run_id="scheduled__2026-12-08",
                run_date_utc="2026-12-09",
                api_client=api,
                conn=self.conn,
                config_override=self.cfg,
            )
            self.assertEqual(ext_08_reuse["window_end_date"], "2026-12-08")

            load_08 = run_load_task(
                entity="movies",
                run_id="scheduled__2026-12-08",
                parquet_path=ext_08["parquet_path"],
                synced_date=None,
                conn=self.conn,
                config_override=self.cfg,
            )
            self.assertEqual(load_08["synced_date"], "2026-12-08")
            self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 8))

            ext_09 = run_extract_task(
                entity="movies",
                run_id="scheduled__2026-12-09",
                run_date_utc="2026-12-09",
                api_client=api,
                conn=self.conn,
                config_override=self.cfg,
            )
            run_load_task(
                entity="movies",
                run_id="scheduled__2026-12-09",
                parquet_path=ext_09["parquet_path"],
                synced_date=None,
                conn=self.conn,
                config_override=self.cfg,
            )
            self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 9))

            ext_07 = run_extract_task(
                entity="movies",
                run_id="scheduled__2026-12-07",
                run_date_utc="2026-12-07",
                api_client=api,
                conn=self.conn,
                config_override=self.cfg,
            )
            run_load_task(
                entity="movies",
                run_id="scheduled__2026-12-07",
                parquet_path=ext_07["parquet_path"],
                synced_date=None,
                conn=self.conn,
                config_override=self.cfg,
            )
            self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 9))

    def test_load_without_synced_date_or_metadata_raises_value_error(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            orphan_parquet = f"{tmpdir}/orphan.parquet"
            write_parquet_file([make_record(101, {"title": "A"}, "b_orphan")], orphan_parquet)
            with self.assertRaises(ValueError):
                run_load_task(
                    entity="movies",
                    run_id="b_orphan",
                    parquet_path=orphan_parquet,
                    synced_date=None,
                    conn=self.conn,
                    config_override=self.cfg,
                )

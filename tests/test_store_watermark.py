from datetime import date
import unittest

from tests.log_support import isolate_logs as setUpModule

from src.load.connections import get_connection, initialize_warehouse_schemas
from src.load.state_store import StateStore


class TestStoreWatermarkAndBatches(unittest.TestCase):
    def setUp(self):
        self.conn = get_connection()
        initialize_warehouse_schemas(
            self.conn,
            target_schema="tmp_plan_bronze_t2",
            metadata_schema="tmp_plan_meta_t2",
        )
        self.store = StateStore(self.conn, metadata_schema="tmp_plan_meta_t2")

    def tearDown(self):
        self.conn.rollback()
        with self.conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS tmp_plan_bronze_t2 CASCADE")
            cur.execute("DROP SCHEMA IF EXISTS tmp_plan_meta_t2 CASCADE")
        self.conn.commit()
        self.conn.close()

    def test_watermark_advances_forward_and_never_rewinds(self):
        self.assertIsNone(self.store.get_watermark("movies"))

        self.store.update_watermark("movies", date(2026, 12, 8), "run_08")
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 8))

        self.store.update_watermark("movies", date(2026, 12, 9), "run_09")
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 9))

        self.store.update_watermark("movies", date(2026, 12, 8), "run_08_retry")
        self.assertEqual(self.store.get_watermark("movies"), date(2026, 12, 9))

    def test_init_extract_batches_uses_on_conflict_do_nothing(self):
        batches = [
            (1, "movies/run_id=r1/part-00001.parquet"),
            (2, "movies/run_id=r1/part-00002.parquet"),
        ]
        self.store.init_extract_batches("r1", "movies", batches)
        self.store.upsert_extract_batch_status(
            "r1",
            "movies",
            1,
            "movies/run_id=r1/part-00001.parquet",
            "SUCCESS",
            record_count=100,
            soft_deleted_count=2,
        )

        self.store.init_extract_batches("r1", "movies", batches)
        state = self.store.get_extract_batches("r1", "movies")
        self.assertEqual(state[1]["status"], "SUCCESS")
        self.assertEqual(state[1]["record_count"], 100)
        self.assertEqual(state[1]["soft_deleted_count"], 2)
        self.assertEqual(state[2]["status"], "PENDING")

    def test_lock_batch_for_load_inserts_pending_and_locks(self):
        with self.conn.cursor() as cur:
            locked = self.store.lock_batch_for_load("b1", "movies", cur=cur)
            self.assertEqual(locked["status"], "PENDING")
            self.store.upsert_batch_status("b1", "movies", "SUCCESS", records_loaded=5, cur=cur)
        self.conn.commit()

        with self.conn.cursor() as cur:
            locked_again = self.store.lock_batch_for_load("b1", "movies", cur=cur)
            self.assertEqual(locked_again["status"], "SUCCESS")
            self.assertEqual(locked_again["records_loaded"], 5)
        self.conn.commit()

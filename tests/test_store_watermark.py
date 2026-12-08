from datetime import date
import unittest

from src.load.database import get_connection, init_metadata_and_targets
from src.store import StateStore


class TestMonotonicWatermark(unittest.TestCase):
    def setUp(self):
        self.conn = get_connection()
        init_metadata_and_targets(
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

        with self.conn.cursor() as cur:
            cur.execute(
                "SELECT sync_date, run_id FROM tmp_plan_meta_t2.pipeline_watermarks WHERE entity = 'movies'"
            )
            row = cur.fetchone()
        self.assertEqual(row, (date(2026, 12, 9), "run_09"))

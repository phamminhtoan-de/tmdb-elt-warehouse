import io
import json
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch

import pyarrow.parquet as pq

from src import data_quality as dq


class TestDataQuality(unittest.TestCase):
    def test_failure_artifact_archived_without_hiding_dbt_failure(self):
        with TemporaryDirectory() as folder:
            def dbt_run(command, env):
                self.assertEqual(env["TMDB_DQ_EXPORT"], "1")
                self.assertIn("stg_movies", command)
                artifact = {"metadata": {"invocation_id": "run1"}, "results": [{"failures": 8}]}
                Path(folder, "run_results.json").write_text(json.dumps(artifact))
                return MagicMock(returncode=1)

            with patch.object(dq.subprocess, "run", dbt_run), patch.object(dq, "archive_invocation") as archive:
                code = dq.main(["build", "--target-path", folder, "--select", "stg_movies"])
                self.assertEqual(code, 1)
                archive.assert_called_once_with("run1")

    def test_dbt_error_does_not_archive_previous_run(self):
        with TemporaryDirectory() as folder:
            Path(folder, "run_results.json").write_text("old artifact")
            with patch.object(dq.subprocess, "run") as run, patch.object(dq, "archive_invocation") as archive:
                run.return_value.returncode = 2
                self.assertEqual(dq.main(["test", "--target-path", folder]), 2)
                archive.assert_not_called()

    def test_archive_streams_all_rows_including_null_values(self):
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchmany.side_effect = [
            [(json.dumps({"id": i, "vote_average": None}),) for i in range(1000)],
            [('{"id":1000,"vote_average":11}',)], [],
        ]
        with TemporaryDirectory() as folder:
            path = Path(folder, "failures.parquet")
            self.assertEqual(dq.write_parquet(conn, dq.sql.Identifier("failed_7"), path), 1001)
            rows = pq.read_table(path)["raw_data"]
            self.assertIsNone(json.loads(rows[0].as_py())["vote_average"])
            self.assertEqual(json.loads(rows[-1].as_py())["id"], 1000)

    def test_bad_upload_keeps_snapshot_for_retry(self):
        conn, storage = MagicMock(), MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = ("stg_movies", "2026-12-24", "run1", "R03", 1)
        cur.fetchmany.side_effect = [[('{"id":1}',)], []]
        storage.client.stat_object.return_value.size = 0
        with self.assertRaisesRegex(RuntimeError, "size mismatch"):
            dq.archive_result(conn, storage, 7)
        storage.client.fput_object.assert_called_once()
        storage.build_uri.assert_not_called()
        self.assertEqual(cur.execute.call_count, 2)  # lookup and read, no UPDATE or DROP

    def test_completed_export_is_not_repeated(self):
        conn, storage = MagicMock(), MagicMock()
        conn.cursor.return_value.__enter__.return_value.fetchone.return_value = None
        dq.archive_result(conn, storage, 7)
        storage.client.fput_object.assert_not_called()

    def test_print_failure_summary_formats_details_and_truncates(self):
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        long_value = "x" * 250
        cur.fetchall.side_effect = [
            [(
                448,
                "fct_tv_daily_snapshot",
                "relationships_first_air_date_key",
                "Referential integrity",
                ["first_air_date_key"],
                "ERROR",
                "FAIL",
                2,
                "s3://tmdb-raw/quarantine/failures.parquet",
                "Got 2 results, configured to fail if != 0",
            )],
            [
                ("first_air_date_key", 20430822, "ref('dim_date').date_key", {"tv_key": "abc", "date": 20261224}),
                ("first_air_date_key", None, long_value, None),
            ],
        ]
        buf = io.StringIO()
        with redirect_stdout(buf):
            dq.print_failure_summary(conn, "5b6be8bd-9848-4f53-b26a-904a1ffac86b")
        out = buf.getvalue()
        self.assertIn("=== DATA QUALITY FAILURE SUMMARY ===", out)
        self.assertIn("[FAIL | ERROR] model=fct_tv_daily_snapshot | test=relationships_first_air_date_key", out)
        self.assertIn("columns: first_air_date_key | dimension: Referential integrity | failures: 2", out)
        self.assertIn("message: Got 2 results, configured to fail if != 0", out)
        self.assertIn("quarantine: s3://tmdb-raw/quarantine/failures.parquet", out)
        self.assertIn("samples (2/2):", out)
        self.assertIn("invalid=20430822", out)
        self.assertIn("expected=ref('dim_date').date_key", out)
        self.assertIn('key={"tv_key": "abc", "date": 20261224}', out)
        self.assertIn("invalid=NULL", out)
        self.assertIn(f"expected={'x' * 197}...", out)
        self.assertIn("key=NULL", out)
        self.assertIn("====================================", out)

    def test_print_failure_summary_handles_empty_and_missing_metadata(self):
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchall.return_value = []
        buf = io.StringIO()
        with redirect_stdout(buf):
            dq.print_failure_summary(conn, "5b6be8bd-9848-4f53-b26a-904a1ffac86b")
        self.assertEqual(buf.getvalue(), "")

        cur.fetchall.side_effect = [
            [(1, None, "singular_check", None, None, "WARN", "WARN", 1, None, None)],
            [],
        ]
        buf = io.StringIO()
        with redirect_stdout(buf):
            dq.print_failure_summary(conn, "5b6be8bd-9848-4f53-b26a-904a1ffac86b")
        out = buf.getvalue()
        self.assertIn("[WARN | WARN] model=singular | test=singular_check", out)
        self.assertIn("columns: (none) | dimension: (none) | failures: 1", out)
        self.assertNotIn("message:", out)
        self.assertNotIn("quarantine:", out)
        self.assertNotIn("samples", out)

    def test_archive_invocation_prints_summary_after_archiving(self):
        conn, storage = MagicMock(), MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchall.return_value = [(10,), (11,)]
        order = []
        with (
            patch("src.common.db_client.get_connection", return_value=conn),
            patch("src.config.settings.load_ingestion_config", return_value={}),
            patch("src.tasks.build_storage", return_value=storage),
            patch.object(dq, "archive_result", side_effect=lambda c, s, rid: order.append(("archive", rid))) as archive,
            patch.object(dq, "print_failure_summary", side_effect=lambda c, inv: order.append(("summary", inv))) as summary,
        ):
            inv = "5B6BE8BD-9848-4F53-B26A-904A1FFAC86B"
            dq.archive_invocation(inv)
        self.assertEqual(archive.call_count, 2)
        summary.assert_called_once_with(conn, "5b6be8bd-9848-4f53-b26a-904a1ffac86b")
        self.assertEqual(
            order,
            [
                ("archive", 10),
                ("archive", 11),
                ("summary", "5b6be8bd-9848-4f53-b26a-904a1ffac86b"),
            ],
        )

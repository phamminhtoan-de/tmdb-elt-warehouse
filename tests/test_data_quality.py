import json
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

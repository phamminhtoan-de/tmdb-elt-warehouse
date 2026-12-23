from contextlib import redirect_stdout
import io
import json
import logging
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, Mock, patch

from src import cli
from src.common.minio_client import StorageHttpClient, StorageRetry
from src.common.parquet_io import convert_records_to_parquet_bytes, make_record
from src.extract.api_client import TMDBApiClient
from src.load.load_bronze import load_parquet_to_target
from src.logger import (
    airflow_context,
    duration,
    get_ingestion_logger,
    log_context,
    log_event,
    redact,
    render_event,
    short_id,
)
from tests.helpers import isolate_logs as setUpModule


class TestLogger(unittest.TestCase):
    def capture(self):
        stream = io.StringIO()
        stack = self.enterContext
        stack(redirect_stdout(stream))
        stack(patch.object(logging.getLogger("ingestion"), "handlers", []))
        folder = Path(stack(tempfile.TemporaryDirectory()))
        stack(patch.dict(os.environ, TMDB_LOG_DIR=str(folder)))
        return stream, folder / "ingestion.log"

    def test_progress_sampling_and_context_isolation(self):
        stream, path = self.capture()
        log = get_ingestion_logger("extract")
        with log_context(run_id="run-1", entity="movies"):
            for batch in range(1, 13):
                log_event(
                    log, "RUNNING", event="batch_processed", run_id="older-batch",
                    batch=batch, first_batch=batch == 1, last_batch=batch == 12,
                    processed=batch, total=12, percent=100 * batch / 12, rate_ids_per_s=3.2,
                )
        lines = stream.getvalue().splitlines()
        self.assertEqual(len(lines), 3)
        for line, number in zip(lines, [1, 10, 12]):
            self.assertIn(f"Batch {number:03}", line)
            self.assertIn("3.2 IDs/s", line)
        log.info("standalone")
        *records, last = map(json.loads, path.read_text("utf8").splitlines())
        self.assertEqual(len(records), 12)
        self.assertTrue(all(r["batch_id"] == "older-batch" and r["run_id"] == "run-1" for r in records))
        self.assertNotIn("run_id", last)
        self.assertNotIn("entity", last)
        self.assertEqual(duration(90061), "25:01:01")

    def test_load_logs_each_file_before_reading_it(self):
        stream, path = self.capture()
        keys = [f"people/run_id=r1/part-{i:05d}.parquet" for i in (1, 2)]
        manifest = {"parts": [{"object_key": key} for key in keys], "total_records": 2}
        storage = Mock()

        def read_part(key):
            self.assertIn(f"Batch 01/17 | LOADING | file={key}", stream.getvalue().splitlines()[-1])
            return convert_records_to_parquet_bytes([make_record(keys.index(key) + 1, {}, "r1")])[0]

        storage.get_bytes.side_effect = read_part
        store = Mock()
        store.lock_batch_for_load.return_value = {"status": "PENDING"}
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value.fetchone.return_value = (2,)
        config = {"target_schema": "bronze", "entities": {"people": {"table": "people"}}}
        with log_context(run_id="pipeline", batch=1, total_batches=17):
            load_parquet_to_target(
                conn, "people", "s3://raw/people/run_id=r1/", "r1", config,
                state_store=store, storage=storage, manifest=manifest,
            )
        records = list(map(json.loads, path.read_text("utf8").splitlines()))
        self.assertEqual([r["status"] for r in records], ["STARTED", "LOADING", "LOADING", "COMPLETED"])
        self.assertEqual([r["file"] for r in records if "file" in r], keys)
        self.assertIn("Batch 01/17 | STARTED | target=bronze.people | files=2", stream.getvalue())
        self.assertIn("Batch 01/17 | COMPLETED | target=bronze.people | 2 rows", stream.getvalue())

    def test_airflow_metadata_and_timezone_render(self):
        stream, path = self.capture()
        with airflow_context(dict(dag_id="tmdb", dag_run_id="scheduled-1", task_id="load", try_number="2")):
            log_event(get_ingestion_logger("load"), "COMPLETED", entity="tv", rows_loaded=1280)
        data = json.loads(path.read_text("utf8"))
        self.assertEqual((data["origin"], data["try_number"], data["run_short"]), ("AIRFLOW", 2, short_id("scheduled-1")))
        self.assertEqual(data["task_id"], "load")
        self.assertTrue(data["timestamp"].endswith("Z"))
        self.assertTrue(stream.getvalue().startswith("LOAD"))
        self.assertNotIn("INFO", stream.getvalue())
        data["timestamp"] = "2026-12-22T17:00:00.100Z"
        self.assertTrue(render_event(data).startswith("2026-12-23 00:00:00"))
        self.assertIn("1,280 rows", render_event(data))

    def test_secret_masking_and_single_line_exception(self):
        stream, path = self.capture()
        log = get_ingestion_logger("storage")
        with patch.dict(os.environ, MINIO_SECRET_KEY="hidden-key"):
            try:
                raise ValueError("postgresql://user:pass123@host/db\nhidden-key")
            except ValueError:
                log.exception(
                    "Authorization: Bearer abc123",
                    extra={"password": "other-secret", "metadata": {"api_key": "kept-private"}, "filename": "part.parquet"},
                )
        raw = path.read_text("utf8")
        self.assertEqual(len(raw.splitlines()), 1)
        record = json.loads(raw)
        self.assertEqual(record["filename"], "part.parquet")
        self.assertIn("Traceback", record["traceback"])
        self.assertNotIn("Traceback", stream.getvalue())
        for secret in ("hidden-key", "other-secret", "abc123", "pass123", "kept-private"):
            self.assertNotIn(secret, raw + stream.getvalue())

    def test_api_retry_and_storage_backoff(self):
        stream, path = self.capture()
        api = TMDBApiClient("https://example.invalid", "fake-token", {"retry": {"jitter": False}})
        session = Mock()
        session.get.side_effect = [
            Mock(status_code=429, headers={"Retry-After": "5"}),
            Mock(status_code=200, json=Mock(return_value={"id": 123})),
        ]
        with patch.object(api, "get_session", return_value=session), patch.object(api.rate_limiter, "acquire"):
            api.get_json("/movie/123")
        retry, recovered = map(json.loads, path.read_text("utf8").splitlines())
        self.assertEqual((retry["attempt"], retry["wait_s"], retry["http_status"]), (1, 5, 429))
        self.assertEqual(recovered["status"], "RECOVERED")
        self.assertIn("Retry 1/5 | wait=5s", stream.getvalue())

        stream, path = self.capture()
        url = "http://localhost:9000/bucket/part-00043.parquet?signature=private"
        storage_retry = StorageRetry(total=5, backoff_factor=0.2)
        for _ in range(2):
            storage_retry = storage_retry.increment(method="PUT", url=url, error=ConnectionError())
        with log_context(entity="people", batch=43), patch("urllib3.util.Retry.sleep") as sleep:
            storage_retry.sleep()
            sleep.assert_called_once()
            with patch("urllib3.PoolManager.urlopen", return_value=Mock(status=200, retries=storage_retry)):
                StorageHttpClient().urlopen("PUT", url)
        warning, recovered = map(json.loads, path.read_text("utf8").splitlines())
        self.assertEqual((warning["attempt"], warning["wait_s"], warning["max_retries"]), (2, 0.4, 5))
        self.assertEqual(recovered["status"], "RECOVERED")
        self.assertIn("Batch 043", stream.getvalue())
        self.assertNotIn("signature", path.read_text("utf8"))
        self.assertEqual(redact(url), "http://localhost:9000/bucket/part-00043.parquet?signature=***")

    def test_logs_view_filters_jsonl(self):
        _, path = self.capture()
        with log_context(run_id="abc", entity="people"):
            log_event(get_ingestion_logger("extract"), "STARTED")
        with log_context(run_id="xyz", entity="tv"):
            log_event(get_ingestion_logger("load"), "COMPLETED")

        with patch.object(cli, "LOG_DIR", path.parent / "airflow"):
            cli.LOG_DIR.mkdir()
            stream = io.StringIO()
            with redirect_stdout(stream):
                cli.main(["logs", "--tail", "5"])
            lines = stream.getvalue().splitlines()
            self.assertEqual(len(lines), 2)

            stream = io.StringIO()
            with redirect_stdout(stream):
                cli.main(["logs", "--run-id", short_id("abc"), "--entity", "people"])
            filtered = stream.getvalue().splitlines()
            self.assertEqual(len(filtered), 1)
            self.assertIn("people", filtered[0])
            self.assertIn("STARTED", filtered[0])

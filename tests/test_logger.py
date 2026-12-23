from contextlib import redirect_stdout
import io
import json
import logging
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from src import cli
from src.common.minio_client import StorageHttpClient, StorageRetry
from src.extract.api_client import TMDBApiClient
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

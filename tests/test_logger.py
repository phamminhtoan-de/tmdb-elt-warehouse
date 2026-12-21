import logging
import multiprocessing
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import uuid

from src.logger import _SafeRotatingFileHandler, setup_logging, get_ingestion_logger
from tests.log_support import isolate_logs as setUpModule


def _write_logs(folder, worker, ready):
    logger = setup_logging("worker", "shared.log", log_dir=folder, max_bytes=650,
                           backup_count=50, console_level=logging.ERROR)
    ready.wait(timeout=20)
    for i in range(25):
        logger.info("worker=%d record=%d", worker, i)


class TestLogger(unittest.TestCase):
    def test_concurrent_writes_and_rotation(self):
        ctx = multiprocessing.get_context("spawn")
        with tempfile.TemporaryDirectory() as tmp:
            barrier = ctx.Barrier(3)
            processes = [ctx.Process(target=_write_logs, args=(tmp, n, barrier)) for n in range(3)]
            for process in processes:
                process.start()
            try:
                for process in processes:
                    process.join(timeout=30)
                    self.assertEqual(process.exitcode, 0)
            finally:
                for process in processes:
                    if process.is_alive():
                        process.terminate()
                        process.join()
            paths = [Path(tmp) / "shared.log", *Path(tmp).glob("shared.log.[0-9]*")]
            self.assertGreater(len(paths), 1)
            messages = [line.split(" | ")[-1] for path in paths
                        for line in path.read_text(encoding="utf-8").splitlines()]
            self.assertCountEqual(messages, [f"worker={n} record={i}" for n in range(3) for i in range(25)])

    def test_rotation_permission_error_still_appends_record(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "locked.log"
            path.write_text("existing\n", encoding="utf-8")
            handler = _SafeRotatingFileHandler(path, maxBytes=1, backupCount=1, delay=True)
            with patch.object(handler, "rotate", side_effect=PermissionError):
                handler.handle(logging.makeLogRecord({"msg": "next"}))
            handler.close()
            self.assertEqual(path.read_text(encoding="utf-8").splitlines(), ["existing", "next"])

    def test_isolated_multiline_errors_keep_one_record(self):
        directory = Path(os.environ["TMDB_LOG_DIR"])
        logger = get_ingestion_logger("extract")
        logger.debug("first\r\nsecond")
        path = directory / "ingestion.log"
        self.assertIn(r"first\nsecond", path.read_text(encoding="utf-8").splitlines()[-1])

    def test_setup_logging_writes_file_under_airflow_ctx(self):
        prev = os.environ.get("AIRFLOW_CTX_DAG_ID")
        os.environ["AIRFLOW_CTX_DAG_ID"] = "tmdb_elt_pipeline"
        logger_name = f"test_airflow_logger_{uuid.uuid4().hex}"
        logger = logging.getLogger(logger_name)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                setup_logging(
                    logger_name=logger_name,
                    log_filename="ingestion.log",
                    log_dir=tmp_path,
                )
                logger.info("hello from airflow context")
                for handler in logger.handlers:
                    handler.flush()

                log_file = tmp_path / "ingestion.log"
                self.assertTrue(log_file.is_file())
                content = log_file.read_text(encoding="utf-8")
                self.assertIn("hello from airflow context", content)
                self.assertTrue(
                    any(isinstance(h, _SafeRotatingFileHandler) for h in logger.handlers)
                )
                for handler in list(logger.handlers):
                    handler.close()
                    logger.removeHandler(handler)
        finally:
            for handler in list(logger.handlers):
                handler.close()
                logger.removeHandler(handler)
            if prev is None:
                os.environ.pop("AIRFLOW_CTX_DAG_ID", None)
            else:
                os.environ["AIRFLOW_CTX_DAG_ID"] = prev

    def test_safe_rotating_file_handler_rollover(self):
        logger_name = f"test_rollover_logger_{uuid.uuid4().hex}"
        logger = logging.getLogger(logger_name)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                setup_logging(
                    logger_name=logger_name,
                    log_filename="ingestion.log",
                    max_bytes=120,
                    backup_count=2,
                    log_dir=tmp_path,
                )
                for i in range(10):
                    logger.info("log line number %d with extra padding payload", i)
                for handler in logger.handlers:
                    handler.flush()

                self.assertTrue((tmp_path / "ingestion.log").is_file())
                self.assertTrue((tmp_path / "ingestion.log.1").is_file())
                for handler in list(logger.handlers):
                    handler.close()
                    logger.removeHandler(handler)
        finally:
            for handler in list(logger.handlers):
                handler.close()
                logger.removeHandler(handler)

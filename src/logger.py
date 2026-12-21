import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import sys
import time

if os.name == "nt":
    import msvcrt
else:
    import fcntl

from src.config.settings import LOG_DIR

DEFAULT_MAX_BYTES = 5 * 1024 * 1024
DEFAULT_BACKUP_COUNT = 5
LOG_FORMAT = "%(asctime)s UTC | %(levelname)-8s | %(name)s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"
INGESTION_LOGGER_NAME = "ingestion"
INGESTION_LOG_FILENAME = "ingestion.log"


class _SingleLineFormatter(logging.Formatter):
    def format(self, record):
        return super().format(record).rstrip().replace("\r", "").replace("\n", r"\n")


class _SafeRotatingFileHandler(RotatingFileHandler):
    def doRollover(self):
        try:
            super().doRollover()
        except PermissionError:
            return

    def emit(self, record):
        try:
            with open(self.baseFilename + ".lock", "a+b") as lock:
                if os.name == "nt":
                    lock.seek(0)
                    msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
                else:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
                try:
                    super().emit(record)
                finally:
                    if self.stream is not None:
                        self.stream.close()
                        self.stream = None
        except OSError:
            self.handleError(record)


def log_event(logger, status, *, entity, run_id, mode, **details):
    fields = dict(entity=entity, run_id=run_id, mode=mode, status=status, **details)
    logger.info(" | ".join(f"{key}={value}" for key, value in fields.items()))


def setup_logging(
    logger_name,
    log_filename,
    file_level=logging.DEBUG,
    console_level=logging.INFO,
    max_bytes=DEFAULT_MAX_BYTES,
    backup_count=DEFAULT_BACKUP_COUNT,
    log_dir=LOG_DIR,
):
    logger = logging.getLogger(logger_name)
    logger.setLevel(min(file_level, console_level))
    logger.propagate = False

    if logger.handlers:
        return logger

    formatter = _SingleLineFormatter(fmt=LOG_FORMAT, datefmt=DATE_FORMAT)
    formatter.converter = time.gmtime

    target_dir = Path(log_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    log_path = target_dir / log_filename

    file_handler = _SafeRotatingFileHandler(
        filename=log_path,
        maxBytes=max_bytes,
        backupCount=backup_count,
        encoding="utf-8",
        delay=True,
    )
    file_handler.setLevel(file_level)
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(console_level)
    console_formatter = logging.Formatter(fmt=LOG_FORMAT, datefmt=DATE_FORMAT)
    console_formatter.converter = time.gmtime
    console_handler.setFormatter(console_formatter)
    logger.addHandler(console_handler)

    return logger


def get_ingestion_logger(component=None, file_level=logging.DEBUG, console_level=logging.INFO):
    parent = setup_logging(
        logger_name=INGESTION_LOGGER_NAME,
        log_filename=INGESTION_LOG_FILENAME,
        log_dir=os.getenv("TMDB_LOG_DIR") or LOG_DIR,
        file_level=file_level,
        console_level=console_level,
    )
    if component is not None and str(component).strip():
        logger = logging.getLogger(str(component).strip())
        logger.setLevel(min(file_level, console_level))
        logger.propagate = False
        if not logger.handlers:
            for handler in parent.handlers:
                logger.addHandler(handler)
        return logger
    return parent

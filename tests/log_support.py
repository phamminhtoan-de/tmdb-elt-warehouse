import logging
import tempfile
from unittest import enterModuleContext
from unittest.mock import patch

from src import logger


def isolate_logs():
    directory = enterModuleContext(tempfile.TemporaryDirectory())
    enterModuleContext(patch.dict("os.environ", TMDB_LOG_DIR=directory))
    for name in (logger.INGESTION_LOGGER_NAME, "extract", "load"):
        enterModuleContext(patch.object(logging.getLogger(name), "handlers", []))

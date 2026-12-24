from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import sys

if os.name == "nt":
    import msvcrt
else:
    import fcntl

from src.config.settings import LOG_DIR

DEFAULT_MAX_BYTES = 5 * 1024 * 1024
DEFAULT_BACKUP_COUNT = 5
LOAD_FILE_LOG_INTERVAL = 50
STATUS_COLORS = {
    "COMPLETED": 32, "PASS": 32, "PROCEED": 32,
    "FAILED": 31, "FAIL": 31, "ERROR": 31,
    "SKIPPED": 90,
    "STOPPED": 33, "BUSY": 33, "WARN": 33, "WARNING": 33, "SWITCHED": 33,
    "QUARANTINE": 33, "SAMPLE": 33,
}
INGESTION_LOGGER_NAME = "ingestion"
INGESTION_LOG_FILENAME = "ingestion.log"
ICT = timezone(timedelta(hours=7))
CONTEXT = ContextVar("tmdb_log_context", default={})
SECRET_KEY = re.compile(r"password|passwd|token|secret|api[_-]?key|access[_-]?key|authorization|signature|credential", re.I)
CREDENTIAL = re.compile(
    r"""(?i)(\b(?:[\w-]*(?:password|passwd|token|secret|api[_-]?key|access[_-]?key|signature|credential)|authorization)"""
    r"""["']?\s*[:=]\s*(?:bearer\s+|basic\s+)?|\bbearer\s+|://[^/\s:@]+:(?=[^/\s@]+@))"""
    r"""(?:"[^"]*"|'[^']*'|[^\s&@,;|'"]+)"""
)


def redact(value):
    if isinstance(value, dict):
        return {k: "***" if SECRET_KEY.search(str(k)) else redact(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(item) for item in value]
    if isinstance(value, str):
        value = CREDENTIAL.sub(r"\1***", value)
        for key in ("ACCESS_TOKEN", "TMDB_ACCESS_TOKEN", "DB_PASSWORD", "MINIO_SECRET_KEY", "MINIO_ACCESS_KEY"):
            secret = os.getenv(key)
            if secret and len(secret) >= 4:
                value = value.replace(secret, "***")
    return value


def current_context():
    return CONTEXT.get()


def short_id(run_id):
    return hashlib.sha256(str(run_id).encode()).hexdigest()[:6]


@contextmanager
def log_context(**fields):
    context = {**CONTEXT.get(), **{k: v for k, v in fields.items() if v is not None}}
    token = CONTEXT.set(context)
    try:
        yield context
    finally:
        CONTEXT.reset(token)


def airflow_context(metadata, plan=None):
    fields = dict(metadata or {})
    if fields.get("try_number"):
        fields["try_number"] = int(fields["try_number"])
    return log_context(origin="AIRFLOW", run_id=fields.get("dag_run_id") or (plan or {}).get("run_id"),
                       mode=(plan or {}).get("mode"), **fields)


class PipelineLoggerAdapter(logging.LoggerAdapter):
    def process(self, msg, kwargs):
        kwargs["extra"] = {"fields": {**self.extra, **kwargs.get("extra", {})}}
        return msg, kwargs


class EventFilter(logging.Filter):
    def filter(self, record):
        ctx = CONTEXT.get()
        fields = dict(getattr(record, "fields", {}))
        if ctx.get("run_id") and fields.get("run_id") != ctx["run_id"]:
            if fields.get("run_id"):
                fields.setdefault("batch_id", fields["run_id"])
            fields.pop("run_id", None)
        data = {
            "pipeline": "tmdb_elt_pipeline",
            "origin": "AIRFLOW" if os.getenv("AIRFLOW_CTX_DAG_ID") else "CLI",
            "stage": record.name.upper(),
            **ctx, **fields,
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(
                timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "event": record.getMessage(),
        }
        identity = data.get("dag_run_id") or data.get("run_id")
        if identity:
            data["run_short"] = short_id(identity)
        if record.exc_info and record.exc_info[0]:
            data.update(error_type=record.exc_info[0].__name__, error_message=str(record.exc_info[1]),
                        traceback=logging.Formatter().formatException(record.exc_info))
        record.payload = redact(data)
        record.payload["timestamp"] = data["timestamp"]
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps(record.payload, ensure_ascii=False, default=str)


def duration(seconds):
    hours, remainder = divmod(round(seconds), 3600)
    minutes, seconds = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def show_progress(data):
    event = data.get("event")
    if event == "batch_processed":
        batch = data.get("batch")
        return (not isinstance(batch, int) or data.get("first_batch") or
                data.get("last_batch") or batch % 10 == 0)
    if event == "loading":
        file_index = data.get("file_index")
        return (not isinstance(file_index, int) or data.get("first_file") or
                data.get("last_file") or file_index % LOAD_FILE_LOG_INTERVAL == 0)
    return True


def render_event(data, *, color=False, airflow=False, merged=False):
    def paint(text, code):
        return f"\033[{code}m{text}\033[0m" if color else text

    event = data["event"]
    stage = data["stage"]
    status = data.get("status", "")
    level = "WARN" if data["level"] == "WARNING" else data["level"]
    origin = data["origin"]
    parts = []
    if not airflow:
        when = datetime.fromisoformat(data["timestamp"]).astimezone(ICT)
        parts.extend([paint(when.strftime("%Y-%m-%d %H:%M:%S"), "38;5;208"),
                      paint(f"{level:<5}", {"INFO": 32, "WARN": 33, "DEBUG": 90}.get(level, 31)),
                      paint(f"{origin:<7}", 34 if origin == "AIRFLOW" else 35)])
    parts.append(paint(f"{stage:<8}", 36))
    if stage == "PIPELINE" and event in {"pipeline_started", "plan_built"}:
        if event == "pipeline_started":
            parts.extend(["START", data["pipeline"]])
        else:
            parts.append(status)
        for key in ("source", "mode", "entities", "stop_after"):
            if data.get(key) is not None:
                parts.append(f"{key}={data[key]}")
    elif stage == "PIPELINE" and event == "pipeline_ended":
        parts.extend(["END  ", paint(status, {"SUCCESS": 32, "FAILED": 31}.get(status, 33))])
    elif stage == "SUMMARY" and "command" in data:
        parts.append(data["command"])
        subject = data.get("entity") or data.get("model")
        if subject:
            parts.append(subject)
        if status:
            parts.append(paint(status, {"SUCCESS": 32, "COMPLETED": 32, "FAILED": 31}.get(status, 33)))
        for key in ("phase", "exit_code", "error_type", "invocation_id"):
            if data.get(key) is not None:
                parts.append(f"{key}={data[key]}")
        if data.get("raw_lines"):
            parts.append(f"raw_lines={data['raw_lines']:,}")
        for key in ("completed", "stopped", "partial", "skipped", "busy", "failed",
                    "unstarted", "matched", "planned", "rows_loaded", "processed_in_run", "remaining",
                    "tests", "passed", "warned", "rows"):
            if key not in data or (key == "rows" and data[key] is None):
                continue
            if key in ("stopped", "partial", "skipped", "busy", "unstarted") and not data[key]:
                continue
            parts.append(f"{key}={data[key]:,}")
    elif stage == "CONFIG" and "command" in data and "entities" in data:
        parts.extend([data["command"], f"entities={data['entities']}"])
        if data.get("mode"):
            parts.append(f"mode={data['mode']}")
    else:
        if data.get("entity"):
            parts.append(paint(f"{data['entity']:<12}", 1))
        elif data.get("model"):
            parts.append(paint(f"{data['model']:<24}", 1))
        if data.get("batch") is not None:
            if data.get("total_batches") is not None:
                parts.append(f"Batch {data['batch']:02d}/{data['total_batches']:02d}")
            else:
                parts.append(f"Batch {data['batch']:03d}")
        if status and event != "batch_processed":
            parts.append(paint(status, STATUS_COLORS.get(status, 36)))
        elif not status:
            parts.append(event)
        if "processed" in data and "total" in data and "percent" in data:
            parts.extend([f"{data['processed']:,}/{data['total']:,} IDs", f"{data['percent']:.2f}%"])
        if "rate_ids_per_s" in data:
            parts.append(f"{data['rate_ids_per_s']:.1f} IDs/s")
        if "http_status" in data:
            parts.append(f"HTTP {data['http_status']}")
        if "attempt" in data and "max_retries" in data and "wait_s" in data:
            parts.append(f"Retry {data['attempt']}/{data['max_retries']}")
            parts.append(f"wait={data['wait_s']:g}s")
        for key in ("phase", "reason", "target", "files", "file", "rows", "rows_loaded", "batches", "object",
                    "endpoint", "retries", "chunks", "unique_ids", "window", "from_date", "deleted", "timeout_s",
                    "layer", "test", "rule", "dimension", "columns", "col", "severity", "failures",
                    "invocation_id", "result_id", "failure_id", "value_type", "quarantine", "target_schema", "metadata_schema",
                    "bucket", "next", "stop_after", "failed_task", "map_index"):
            value = data.get(key)
            if value is None:
                continue
            if key in ("rows", "rows_loaded"):
                unit = "row" if value == 1 else "rows"
                parts.append(f"{value:,} {unit}")
            else:
                parts.append(f"{key}={value}")
            if key == "file" and "file_index" in data and data.get("total_files"):
                pct = 100.0 * data["file_index"] / data["total_files"]
                parts.append(f"{data['file_index']}/{data['total_files']} files ({pct:.1f}%)")
        if data.get("error_type"):
            parts.append(data["error_type"])
        if data.get("error_message") and event != "task_failed":
            parts.append(data["error_message"].splitlines()[0][:180])
    if data.get("run_short") and (
        merged or stage == "PIPELINE" or (airflow and stage == "CONFIG")
        or (airflow and stage in ("SILVER", "GOLD", "DBT") and status == "STARTED")
        or level == "ERROR"
    ):
        parts.append(paint("run=" + data["run_short"], "38;5;208"))
    if "duration_s" in data:
        parts.append(duration(data["duration_s"]))
    return " | ".join(parts).replace("\r", "").replace("\n", r"\n")


class DevConsoleFormatter(logging.Formatter):
    def format(self, record):
        return render_event(record.payload, color=sys.stdout.isatty() and "NO_COLOR" not in os.environ)


class AirflowConsoleFormatter(logging.Formatter):
    def format(self, record):
        return render_event(record.payload, airflow=True)


class ConsoleHandler(logging.StreamHandler):
    airflow_formatter = AirflowConsoleFormatter()

    def emit(self, record):
        if not show_progress(record.payload):
            return
        if record.payload["origin"] != "AIRFLOW":
            return super().emit(record)
        line = self.airflow_formatter.format(record)
        if logging.getLogger().handlers and "airflow" in sys.modules:
            logging.getLogger("airflow.task").log(record.levelno, line)
        else:
            prefix = f"{record.levelname} | " if record.levelno >= logging.WARNING else ""
            self.stream.write(prefix + line + self.terminator)
            self.flush()


class SafeRotatingFileHandler(RotatingFileHandler):
    checked_format = False

    def rotate_legacy_log(self):
        if not self.checked_format and isinstance(self.formatter, JsonFormatter):
            path = Path(self.baseFilename)
            if path.exists() and self.backupCount:
                with path.open("rb") as stream:
                    first = stream.read(1)
                if first and first != b"{":
                    self.doRollover()
            self.checked_format = True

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
                    self.rotate_legacy_log()
                    super().emit(record)
                finally:
                    if self.stream is not None:
                        self.stream.close()
                        self.stream = None
        except OSError:
            self.handleError(record)


def log_event(logger, status, *, entity=None, run_id=None, mode=None, event=None,
              level=logging.INFO, exc_info=False, **details):
    fields = dict(entity=entity, run_id=run_id, mode=mode, status=status, **details)
    logger.log(level, event or status.lower(), exc_info=exc_info,
               extra={k: v for k, v in fields.items() if v is not None})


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

    if not any(isinstance(f, EventFilter) for f in logger.filters):
        logger.addFilter(EventFilter())
    target_dir = Path(log_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    log_path = target_dir / log_filename

    file_handler = SafeRotatingFileHandler(
        filename=log_path,
        maxBytes=max_bytes,
        backupCount=backup_count,
        encoding="utf-8",
        delay=True,
    )
    file_handler.setLevel(file_level)
    file_handler.setFormatter(JsonFormatter())
    logger.addHandler(file_handler)

    if sys.stdout is sys.__stdout__ and hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    console_handler = ConsoleHandler(sys.stdout)
    console_handler.setLevel(console_level)
    console_handler.setFormatter(DevConsoleFormatter())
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
    return PipelineLoggerAdapter(parent, {"stage": (component or "pipeline").upper()})

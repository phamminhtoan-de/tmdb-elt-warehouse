"""Hằng số và helper dùng chung cho DAG TMDB."""

from datetime import timedelta
import logging
from pathlib import Path

import yaml

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "ingestion.yaml"
PIPELINE_PYTHON = "/opt/venvs/pipeline/bin/python"
DBT_BIN = "/opt/venvs/pipeline/bin/dbt"
INGESTION_POOL = "tmdb_ingestion"

INIT_TIMEOUT = timedelta(minutes=10)
EXTRACT_TIMEOUT = timedelta(minutes=30)
LOAD_TIMEOUT = timedelta(minutes=20)
DBT_TIMEOUT = timedelta(minutes=30)
OPS_DAGRUN_TIMEOUT = timedelta(hours=12)

DATE_PATTERN = r"^$|^\d{4}-\d{2}-\d{2}$"
RUN_ID_PATTERN = r"^$|^[A-Za-z0-9_.:=-]+$"

_log = logging.getLogger("tmdb.dag")

# Cắm kênh thông báo (Telegram/Slack/Email) sau này bằng cách thêm callable(context) vào đây.
FAILURE_NOTIFIERS = []


def load_entities():
    with CONFIG_PATH.open("r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f) or {}
    return list(
        (cfg.get("pipeline") or {}).get("run_order")
        or ["movie_genres", "movies", "tv", "people"]
    )


def log_failure_callback(context):
    ti = context.get("task_instance")
    _log.error(
        "TMDB task FAILED | dag=%s | task=%s | run=%s | try=%s | map_index=%s",
        getattr(ti, "dag_id", None),
        getattr(ti, "task_id", None),
        getattr(ti, "run_id", None),
        getattr(ti, "try_number", None),
        getattr(ti, "map_index", None),
    )
    for notifier in FAILURE_NOTIFIERS:
        try:
            notifier(context)
        except Exception:
            _log.exception("Notifier %r lỗi, bỏ qua", notifier)


def dbt_build_cmd(select, target_name, indirect_selection="cautious"):
    return (
        f"{DBT_BIN} build "
        "--project-dir /opt/tmdb/dbt_transform "
        "--profiles-dir /opt/tmdb/dbt_transform "
        f"--target-path /tmp/dbt_target/{target_name} "
        f"--log-path /tmp/dbt_logs/{target_name} "
        f"--indirect-selection {indirect_selection} "
        f"{select}"
    )

from datetime import timedelta
from functools import partial
import logging

import pendulum
from airflow.sdk import Param, TaskGroup, Variable, dag, task
from airflow.sdk.exceptions import AirflowFailException

from src.config.settings import load_ingestion_config
from src.runner import VALID_MODES, build_bronze_inputs, build_plan


PIPELINE_PYTHON = "/opt/venvs/pipeline/bin/python"
PIPELINE_DBT = "/opt/venvs/pipeline/bin/dbt"
INGESTION_POOL = "tmdb_ingestion"

INIT_TIMEOUT = timedelta(minutes=10)
LOAD_TIMEOUT = timedelta(minutes=20)
DBT_TIMEOUT = timedelta(minutes=30)

RUN_ID_PATTERN = r"^$|^[A-Za-z0-9_.:=-]+$"


def log_failure_callback(context):
    from src.logger import airflow_context, get_ingestion_logger, log_event

    ti = context.get("task_instance")
    exc = context.get("exception")
    with airflow_context({
        "dag_id": getattr(ti, "dag_id", None),
        "dag_run_id": getattr(ti, "run_id", None),
        "task_id": getattr(ti, "task_id", None),
        "try_number": getattr(ti, "try_number", None),
    }):
        log_event(
            get_ingestion_logger("pipeline"),
            "FAILED",
            event="task_failed",
            level=logging.ERROR,
            failed_task=getattr(ti, "task_id", None),
            map_index=getattr(ti, "map_index", None),
            error_type=type(exc).__name__ if exc else None,
        )


def _task_log_fields(ti):
    return {
        "dag_id": ti.dag_id,
        "dag_run_id": ti.run_id,
        "task_id": ti.task_id,
        "try_number": ti.try_number,
    }


def dbt_model_task(model_name, *, stage, layer, indirect_selection="cautious"):
    @task(task_id=model_name, execution_timeout=DBT_TIMEOUT, max_active_tis_per_dag=1)
    def run(ti=None, params=None):
        from src.data_quality import ArchiveFailure, DataQualityFailure, run_dbt_command
        from src.logger import airflow_context

        meta = _task_log_fields(ti)
        airflow_env = {f"AIRFLOW_CTX_{key.upper()}": str(value) for key, value in meta.items()}
        flags = [
            "--project-dir", "/opt/tmdb/dbt_transform",
            "--profiles-dir", "/opt/tmdb/dbt_transform",
            "--log-path", f"/tmp/dbt_logs/{model_name}",
            "--indirect-selection", indirect_selection,
            "--select", model_name,
        ]
        if params and params.get("dbt_full_refresh"):
            flags.append("--full-refresh")
        try:
            with airflow_context(meta):
                code = run_dbt_command(
                    "build",
                    target_path=f"/tmp/dbt_target/{model_name}",
                    flags=flags,
                    dbt_bin=PIPELINE_DBT,
                    model_name=model_name,
                    stage=stage,
                    layer=layer,
                    extra_env=airflow_env,
                    archive_python=PIPELINE_PYTHON,
                    raise_on_test_failure=True,
                )
        except (DataQualityFailure, ArchiveFailure) as exc:
            raise AirflowFailException(str(exc)) from None
        if code != 0:
            raise RuntimeError(f"dbt build failed for {model_name} (exit code {code})")

    return run()


STOP_KEY = "tmdb_extract_stop"

TASK_LOG_FIELDS = {
    "dag_id": "{{ ti.dag_id }}", "dag_run_id": "{{ ti.run_id }}",
    "task_id": "{{ ti.task_id }}", "try_number": "{{ ti.try_number }}",
}


def log_dag_end(context):
    from datetime import datetime, timezone
    from src.logger import airflow_context, get_ingestion_logger, log_event

    run = context["dag_run"]
    success = run.state == "success"
    finish = run.end_date or datetime.now(timezone.utc)
    elapsed = (finish - run.start_date).total_seconds()
    with airflow_context({"dag_id": run.dag_id, "dag_run_id": run.run_id}):
        log_event(get_ingestion_logger("pipeline"), "SUCCESS" if success else "FAILED",
                  event="pipeline_ended", level=logging.INFO if success else logging.ERROR,
                  duration_s=round(elapsed, 3))


def stop_requested():
    return str(Variable.get(STOP_KEY, default="false")).strip().lower() == "true"


INGESTION = load_ingestion_config()
ENTITIES = INGESTION["pipeline"]["run_order"]
STAGING_MODELS = ("stg_movie_genres", "stg_movies", "stg_tv", "stg_people")
DIM_MODELS = ("dim_date", "dim_genre", "dim_movie", "dim_tv", "dim_person")
ANALYTICS_MODELS = (
    "mart_movie_analytics",
    "mart_genre_analytics",
    "mart_rating_analytics",
    "mart_revenue_analytics",
    "mart_tv_analytics",
    "mart_people_analytics",
    "mart_cast_analytics",
)


def build_silver_layer():
    with TaskGroup(
        group_id="silver_layer",
        tooltip="Biến đổi và kiểm thử dbt tầng Silver theo từng bảng (staging -> intermediate)",
    ) as silver_layer:
        with TaskGroup(
            group_id="silver_staging",
            tooltip="4 bảng staging làm sạch dữ liệu JSONB từ bronze",
        ) as silver_staging:
            for model in STAGING_MODELS:
                dbt_model_task(model, stage="SILVER", layer="silver_stg")

        with TaskGroup(
            group_id="silver_intermediate",
            tooltip="7 bảng intermediate dedup, tách mảng cast/genre và hợp nhất people",
        ) as silver_intermediate:
            intermediate = partial(dbt_model_task, stage="SILVER", layer="silver_int")
            int_movies_latest = intermediate("int_movies_latest")
            intermediate("int_movies_daily_dedup")
            int_movie_cast_exploded = intermediate("int_movie_cast_exploded")
            int_movie_genres_exploded = intermediate("int_movie_genres_exploded")
            int_people_unified = intermediate("int_people_unified")
            intermediate("int_tv_latest")
            intermediate("int_tv_daily_dedup")

            int_movies_latest >> [
                int_movie_cast_exploded,
                int_movie_genres_exploded,
            ]
            int_movie_cast_exploded >> int_people_unified

        silver_staging >> silver_intermediate
    return silver_layer


def build_gold_layer():
    with TaskGroup(
        group_id="gold_layer",
        tooltip="Biến đổi và kiểm thử dbt tầng Gold theo từng bảng (core -> analytics)",
    ) as gold_layer:
        with TaskGroup(
            group_id="gold_core",
            tooltip="Star Schema 9 bảng (5 dim, 2 fact snapshot, 2 bridge)",
        ) as gold_core:
            core = partial(dbt_model_task, stage="GOLD", layer="gold_core")
            dims = {name: core(name) for name in DIM_MODELS}
            fct_movie_daily_snapshot = core("fct_movie_daily_snapshot", indirect_selection="eager")
            fct_tv_daily_snapshot = core("fct_tv_daily_snapshot", indirect_selection="eager")
            bridge_movie_genre = core("bridge_movie_genre", indirect_selection="eager")
            bridge_movie_cast = core("bridge_movie_cast", indirect_selection="eager")

            [dims["dim_date"], dims["dim_movie"]] >> fct_movie_daily_snapshot
            [dims["dim_date"], dims["dim_tv"]] >> fct_tv_daily_snapshot
            [dims["dim_movie"], dims["dim_genre"]] >> bridge_movie_genre
            [dims["dim_movie"], dims["dim_person"]] >> bridge_movie_cast

        with TaskGroup(
            group_id="gold_analytics",
            tooltip="7 bảng OBT báo cáo phân tích (mart_*_analytics)",
        ) as gold_analytics:
            for model in ANALYTICS_MODELS:
                dbt_model_task(model, stage="GOLD", layer="gold_analytics")

        gold_core >> gold_analytics
    return gold_layer


def optional_date(description):
    return Param(None, type=["null", "string"], format="date", description=description)


@dag(
    dag_id="tmdb_elt_pipeline",
    schedule="0 0 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    on_success_callback=log_dag_end,
    on_failure_callback=log_dag_end,
    is_paused_upon_creation=True,
    default_args={
        "owner": "tmdb-elt",
        "on_failure_callback": log_failure_callback,
        "retries": 5,
        "retry_delay": timedelta(minutes=2),
    },
    params={
        "source": Param("api", type="string", enum=["api", "parquet"]),
        "entities": Param(ENTITIES, type="array", minItems=1, uniqueItems=True,
                          items={"type": "string", "enum": ENTITIES}),
        "dbt_full_refresh": Param(
            False, type="boolean",
            description="Tạo lại các model dbt từ Bronze, độc lập với mode tải API.",
        ),
        "stop_after": Param("gold", type="string", enum=["extract", "bronze", "silver", "gold"]),
        "update_watermark": Param("auto", type="string", enum=["auto", "yes", "no"],
                                  description="Auto chỉ cập nhật API incremental không chỉ định ngày."),
        "mode": Param(INGESTION["extract"]["default_mode"], type="string", enum=list(VALID_MODES),
                      description="Mặc định theo ingestion.yaml. Full đọc Daily ID Exports. Đặt tmdb_extract_stop=true để dừng sau batch."),
        "start_date": optional_date("API: bắt đầu backfill (UTC)."),
        "end_date": optional_date("API: kết thúc backfill (UTC)."),
        "run_id": Param(None, type=["null", "string"], pattern=RUN_ID_PATTERN),
        "force": Param(False, type="boolean", description="Full: tải lại danh sách với run_id mới. Incremental: thay thế batch."),
        "scope": Param("pending_only", type="string",
                       enum=["pending_only", "specific_runs", "date_range", "all"]),
        "run_ids": Param([], type="array", items={"type": "string"}),
        "from_date": optional_date("Parquet: ngày ghi _SUCCESS sớm nhất (UTC)."),
        "to_date": optional_date("Parquet: ngày ghi _SUCCESS muộn nhất (UTC)."),
        "synced_date": optional_date("Parquet: mốc thay cho checkpoint khi update_watermark=yes."),
        "replace": Param(False, type="boolean", description="Parquet: thay thế batch đã nạp."),
        "dry_run": Param(False, type="boolean", description="Parquet: chỉ kiểm tra và liệt kê."),
    },
    tags=["tmdb", "elt"],
)
def tmdb_elt_pipeline():
    @task(max_active_tis_per_dag=1)
    def execution_plan(params=None, dag_run=None, ti=None):
        from src.logger import airflow_context, get_ingestion_logger, log_event

        with airflow_context(_task_log_fields(ti)):
            log_event(get_ingestion_logger("pipeline"), "STARTED", event="pipeline_started")

        when = (dag_run.logical_date or dag_run.run_after).astimezone(pendulum.UTC)
        stamp = when.strftime("%Y%m%d" if dag_run.run_type == "scheduled" else "%Y%m%dT%H%M%S%fZ")
        plan = build_plan(dict(params), ENTITIES, stamp, when.date().isoformat())
        with airflow_context(_task_log_fields(ti)):
            log_event(
                get_ingestion_logger("pipeline"),
                "PLANNED",
                event="plan_built",
                source=plan["source"],
                mode=plan.get("mode"),
                entities=len(plan["entities"]),
                stop_after=plan["stop_after"],
            )
        if plan.get("mode") == "full" and Variable.get(STOP_KEY, default=None) is None:
            Variable.set(STOP_KEY, "false")
        return plan

    @task.external_python(python=PIPELINE_PYTHON, execution_timeout=INIT_TIMEOUT, expect_airflow=False)
    def init_infra(plan, log_fields):
        from src.logger import airflow_context
        from src.runner import execute_step

        if not plan["dry_run"]:
            with airflow_context(log_fields, plan):
                execute_step("init")

    @task.branch
    def choose_source(plan):
        step = "prepare_api" if plan["source"] == "api" else "scan_minio"
        return [f"raw_layer.{entity}.{step}" for entity in plan["entities"]]

    @task.external_python(python=PIPELINE_PYTHON, pool=INGESTION_POOL, expect_airflow=False,
                          execution_timeout=INIT_TIMEOUT)
    def prepare_api(entity, plan, log_fields):
        from src.logger import airflow_context
        from src.runner import execute_step

        if plan["force"] and plan["mode"] != "full":
            with airflow_context(log_fields, plan):
                execute_step("reset", entity, run_id=plan["run_id"])
        return entity

    @task(pool=INGESTION_POOL, execution_timeout=None,
          priority_weight=10, weight_rule="absolute")
    def extract_api(entity, plan, log_fields, ti=None):
        from src.logger import airflow_context
        from src.runner import execute_step

        full = plan["mode"] == "full"

        def should_stop():
            return stop_requested() or bool(ti.get_ti_count(
                dag_id=ti.dag_id, run_ids=[ti.run_id], states=["failed", "upstream_failed"],
            ))

        with airflow_context(log_fields, plan):
            result = execute_step(
                "extract", entity, run_id=plan["run_id"], run_date=plan["run_date"],
                mode=plan["mode"], start_date=plan["start_date"], end_date=plan["end_date"],
                force=full and plan["force"], should_stop=should_stop if full else None,
            )
        data = result[entity]["extract"]
        output = {
            "entity": entity,
            "ids": data.get("load_ids", [data["run_id"]]),
        }
        if data.get("effective_mode"):
            output["effective_mode"] = data["effective_mode"]
        return output

    @task.external_python(python=PIPELINE_PYTHON, pool=INGESTION_POOL, expect_airflow=False,
                          execution_timeout=LOAD_TIMEOUT)
    def scan_minio(entity, plan, log_fields):
        from src.logger import airflow_context
        from src.runner import scan_entity

        with airflow_context(log_fields, plan):
            return scan_entity(entity, plan)

    @task(trigger_rule="all_done")
    def clear_stop(plan):
        if plan and plan.get("mode") == "full" and stop_requested():
            Variable.set(STOP_KEY, "false")

    @task(trigger_rule="none_failed_min_one_success")
    def plan_bronze(plan, extracted, scanned):
        outputs = extracted if plan["source"] == "api" else scanned
        return build_bronze_inputs(plan, [output for output in outputs if output is not None])

    @task.branch
    def choose_tables(batches):
        return [f"bronze_layer.load_tables.{item['entity']}" for item in batches]

    @task.external_python(python=PIPELINE_PYTHON, pool=INGESTION_POOL, expect_airflow=False,
                          execution_timeout=timedelta(hours=12), priority_weight=20, weight_rule="absolute",
                          max_active_tis_per_dag=1)
    def load_bronze(entity, batches, plan, log_fields=None):
        from time import time
        from src.logger import airflow_context
        from src.runner import execute_step

        item = next(batch for batch in batches if batch["entity"] == entity)
        if plan.get("mode") == "full":
            options = {
                "planned_ids": item["ids"],
                "no_watermark": item.get("effective_mode") != "incremental",
            }
        elif plan["source"] == "api":
            options = {"run_id": plan["run_id"], "replace": plan["force"],
                       "no_watermark": not plan["update_watermark"]}
        else:
            options = {"planned_ids": item["ids"], "replace": plan["replace"],
                       "synced_date": plan["synced_date"], "no_watermark": not plan["update_watermark"]}
        started = time()
        with airflow_context(log_fields, plan):
            result = execute_step("load", entity, **options)
        return {
            "loaded": any(not entry["load"]["skipped"] for entry in result.values()),
            "rows": sum(entry["load"].get("records_loaded", 0) for entry in result.values()),
            "start": started, "finish": time(),
        }

    @task.short_circuit(trigger_rule="none_failed_min_one_success")
    def run_silver(plan, loaded, log_fields, params=None):
        from src.logger import airflow_context, get_ingestion_logger, log_event

        tables = [table for table in loaded if table]
        completed = sum(table["loaded"] for table in tables)
        silver_requested = plan["stop_after"] in ("silver", "gold")
        refresh = bool(params and params.get("dbt_full_refresh"))
        proceed = silver_requested and not plan.get("dry_run") and (completed > 0 or refresh)
        with airflow_context(log_fields, plan):
            if tables:
                elapsed = max(t["finish"] for t in tables) - min(t["start"] for t in tables)
                log_event(get_ingestion_logger("summary"), "SUCCESS", event="summary", command="bronze",
                          completed=completed, skipped=len(tables) - completed, failed=0,
                          rows_loaded=sum(t["rows"] for t in tables), duration_s=round(elapsed, 3))
            if proceed:
                log_event(get_ingestion_logger("pipeline"), "PROCEED", event="layer_transition",
                          next="silver_layer", stop_after=plan["stop_after"])
            else:
                reason = "no_batches_loaded" if silver_requested else "stop_after_bronze"
                if plan.get("dry_run"):
                    reason = "dry_run"
                log_event(get_ingestion_logger("pipeline"), "SKIPPED", event="layer_transition",
                          next="silver_layer", stop_after=plan["stop_after"], reason=reason)
        return proceed

    @task.short_circuit
    def run_gold(plan, log_fields):
        from src.logger import airflow_context, get_ingestion_logger, log_event

        proceed = plan["stop_after"] == "gold"
        with airflow_context(log_fields, plan):
            log_event(
                get_ingestion_logger("pipeline"),
                "PROCEED" if proceed else "SKIPPED",
                event="layer_transition",
                next="gold_layer",
                stop_after=plan["stop_after"],
                reason=None if proceed else f"stop_after_{plan['stop_after']}",
            )
        return proceed

    plan = execution_plan()
    with TaskGroup(group_id="raw_layer", tooltip="Extract từ API hoặc quét Parquet trên MinIO"):
        branch = choose_source(plan)
        init_infra(plan, TASK_LOG_FIELDS) >> branch
        extracted, scanned = [], []
        for entity in ENTITIES:
            with TaskGroup(group_id=entity):
                prepared = prepare_api(entity, plan, TASK_LOG_FIELDS)
                scan = scan_minio(entity, plan, TASK_LOG_FIELDS)
                branch >> [prepared, scan]
                extracted.append(extract_api(prepared, plan, TASK_LOG_FIELDS))
                scanned.append(scan)

    with TaskGroup(group_id="bronze_layer", tooltip="Nạp các batch đã chọn vào PostgreSQL"):
        batches = plan_bronze(plan, extracted, scanned)
        extracted >> clear_stop(plan) >> batches
        tables = choose_tables(batches)
        loaded = []
        with TaskGroup(group_id="load_tables", tooltip="Nạp từng bảng vào PostgreSQL Bronze"):
            for entity in ENTITIES:
                load = load_bronze.override(task_id=entity)(entity, batches, plan, TASK_LOG_FIELDS)
                tables >> load
                loaded.append(load)

    silver_layer = build_silver_layer()
    gold_layer = build_gold_layer()

    run_silver(plan, loaded, TASK_LOG_FIELDS) >> silver_layer >> run_gold(plan, TASK_LOG_FIELDS) >> gold_layer


pipeline_dag = tmdb_elt_pipeline()

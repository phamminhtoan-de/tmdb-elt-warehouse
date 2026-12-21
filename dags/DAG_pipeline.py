from datetime import timedelta
from time import monotonic

import pendulum
from airflow.sdk import Param, PokeReturnValue, TaskGroup, Variable, dag, task

from src.config.settings import load_ingestion_config
from src.pipeline.dag_common import (
    DBT_TIMEOUT, EXTRACT_TIMEOUT, INGESTION_POOL, INIT_TIMEOUT, LOAD_TIMEOUT,
    PIPELINE_PYTHON, RUN_ID_PATTERN, dbt_build_cmd,
    log_failure_callback,
)
from src.pipeline.ops_plan import VALID_MODES, bronze_inputs, build_plan


def _dbt_model_task(model_name, indirect_selection="cautious"):
    @task.bash(task_id="dbt_build", execution_timeout=DBT_TIMEOUT, max_active_tis_per_dag=1)
    def _run():
        return dbt_build_cmd(f"--select {model_name}", model_name, indirect_selection)

    with TaskGroup(group_id=model_name, tooltip=f"dbt build --select {model_name}"):
        return _run()


STOP_KEY = "tmdb_extract_stop"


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


def _load_bronze_kwargs(item, plan):
    if plan.get("mode") == "full":
        return {"planned_ids": item["ids"], "no_watermark": True}
    if plan["source"] == "api":
        return {
            "run_id": plan["run_id"],
            "replace": plan["force"],
            "no_watermark": not plan["update_watermark"],
        }
    return {
        "planned_ids": item["ids"],
        "replace": plan["replace"],
        "synced_date": plan["synced_date"],
        "no_watermark": not plan["update_watermark"],
    }


def _build_silver_layer():
    with TaskGroup(
        group_id="silver_layer",
        tooltip="Biến đổi và kiểm thử dbt tầng Silver theo từng bảng (staging -> intermediate)",
    ) as silver_layer:
        with TaskGroup(
            group_id="silver_staging",
            tooltip="4 bảng staging làm sạch dữ liệu JSONB từ bronze",
        ) as silver_staging:
            for model in STAGING_MODELS:
                _dbt_model_task(model)

        with TaskGroup(
            group_id="silver_intermediate",
            tooltip="7 bảng intermediate dedup, tách mảng cast/genre và hợp nhất people",
        ) as silver_intermediate:
            int_movies_latest = _dbt_model_task("int_movies_latest")
            int_movies_daily_dedup = _dbt_model_task("int_movies_daily_dedup")
            int_movie_cast_exploded = _dbt_model_task("int_movie_cast_exploded")
            int_movie_genres_exploded = _dbt_model_task("int_movie_genres_exploded")
            int_people_unified = _dbt_model_task("int_people_unified")
            int_tv_latest = _dbt_model_task("int_tv_latest")
            int_tv_daily_dedup = _dbt_model_task("int_tv_daily_dedup")

            int_movies_latest >> [
                int_movies_daily_dedup,
                int_movie_cast_exploded,
                int_movie_genres_exploded,
            ]
            int_movie_cast_exploded >> int_people_unified
            int_tv_latest >> int_tv_daily_dedup

        silver_staging >> silver_intermediate
    return silver_layer


def _build_gold_layer():
    with TaskGroup(
        group_id="gold_layer",
        tooltip="Biến đổi và kiểm thử dbt tầng Gold theo từng bảng (core -> analytics)",
    ) as gold_layer:
        with TaskGroup(
            group_id="gold_core",
            tooltip="Star Schema 9 bảng (5 dim, 2 fact snapshot, 2 bridge)",
        ) as gold_core:
            dims = {name: _dbt_model_task(name, indirect_selection="cautious") for name in DIM_MODELS}

            fct_movie_daily_snapshot = _dbt_model_task(
                "fct_movie_daily_snapshot", indirect_selection="eager"
            )
            fct_tv_daily_snapshot = _dbt_model_task(
                "fct_tv_daily_snapshot", indirect_selection="eager"
            )
            bridge_movie_genre = _dbt_model_task(
                "bridge_movie_genre", indirect_selection="eager"
            )
            bridge_movie_cast = _dbt_model_task(
                "bridge_movie_cast", indirect_selection="eager"
            )

            [dims["dim_date"], dims["dim_movie"]] >> fct_movie_daily_snapshot
            [dims["dim_date"], dims["dim_tv"]] >> fct_tv_daily_snapshot
            [dims["dim_movie"], dims["dim_genre"]] >> bridge_movie_genre
            [dims["dim_movie"], dims["dim_person"]] >> bridge_movie_cast

        with TaskGroup(
            group_id="gold_analytics",
            tooltip="7 bảng OBT báo cáo phân tích (mart_*_analytics)",
        ) as gold_analytics:
            for model in ANALYTICS_MODELS:
                _dbt_model_task(model)

        gold_core >> gold_analytics
    return gold_layer


def optional_date(description):
    return Param(None, type=["null", "string"], format="date", description=description)


@dag(
    dag_id="tmdb_elt_pipeline",
    schedule="0 0 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=2,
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
        from airflow.exceptions import AirflowFailException

        if dag_run.run_type != "scheduled" and ti.get_dr_count(dag_id=ti.dag_id, states=["running"]) > 1:
            raise AirflowFailException("Đã có một phiên đang chạy. Hãy chờ trước khi trigger thủ công.")
        when = (dag_run.logical_date or dag_run.run_after).astimezone(pendulum.UTC)
        stamp = when.strftime("%Y%m%d" if dag_run.run_type == "scheduled" else "%Y%m%dT%H%M%S%fZ")
        plan = build_plan(dict(params), ENTITIES, stamp, when.date().isoformat())
        if plan.get("mode") == "full" and Variable.get(STOP_KEY, default=None) is None:
            Variable.set(STOP_KEY, "false")
        return plan

    @task.external_python(python=PIPELINE_PYTHON, execution_timeout=INIT_TIMEOUT, expect_airflow=False)
    def init_infra(plan):
        from src.pipeline.runner import execute_step

        if not plan["dry_run"]:
            execute_step("init")

    @task.branch
    def choose_source(plan):
        step = "prepare_api" if plan["source"] == "api" else "scan_minio"
        return [f"raw_layer.{entity}.{step}" for entity in plan["entities"]]

    @task.external_python(python=PIPELINE_PYTHON, pool=INGESTION_POOL, expect_airflow=False,
                          execution_timeout=INIT_TIMEOUT)
    def prepare_api(entity, plan):
        from src.pipeline.runner import execute_step

        if plan["force"] and plan["mode"] != "full":
            execute_step("reset", entity, run_id=plan["run_id"])
        return entity

    @task.sensor(mode="reschedule", poke_interval=10, timeout=timedelta(days=365),
                 pool=INGESTION_POOL, execution_timeout=EXTRACT_TIMEOUT,
                 priority_weight=10, weight_rule="absolute")
    def extract_api(entity, plan, ti=None):
        from src.pipeline.runner import execute_step

        full = plan["mode"] == "full"
        deadline = monotonic() + 240

        def should_stop():
            return stop_requested() or bool(ti.get_ti_count(
                dag_id=ti.dag_id, run_ids=[ti.run_id], states=["failed", "upstream_failed"],
            ))

        def should_yield():
            return monotonic() >= deadline or ti.get_dr_count(dag_id=ti.dag_id, states=["running"]) > 1

        if full and should_yield():
            return PokeReturnValue(is_done=False)
        result = execute_step(
            "extract", entity, run_id=plan["run_id"], run_date=plan["run_date"],
            mode=plan["mode"], start_date=plan["start_date"], end_date=plan["end_date"],
            force=full and plan["force"], should_stop=should_stop if full else None,
            should_yield=should_yield if full else None,
        )
        data = result[entity]["extract"]
        if data.get("deferred"):
            return PokeReturnValue(is_done=False)
        return PokeReturnValue(is_done=True, xcom_value={
            "entity": entity, "ids": data.get("load_ids", [data["run_id"]]),
        })

    @task.external_python(python=PIPELINE_PYTHON, pool=INGESTION_POOL, expect_airflow=False,
                          execution_timeout=LOAD_TIMEOUT)
    def scan_minio(entity, plan):
        from src.pipeline.runner import scan_entity

        return scan_entity(entity, plan)

    @task(trigger_rule="all_done")
    def clear_stop(plan):
        if plan and plan.get("mode") == "full" and stop_requested():
            Variable.set(STOP_KEY, "false")

    @task(trigger_rule="none_failed_min_one_success")
    def plan_bronze(plan, extracted, scanned):
        outputs = extracted if plan["source"] == "api" else scanned
        return bronze_inputs(plan, [output for output in outputs if output is not None])

    @task.branch
    def choose_tables(batches):
        return [f"bronze_layer.{item['entity']}.load_bronze" for item in batches]

    @task.external_python(python=PIPELINE_PYTHON, pool=INGESTION_POOL, expect_airflow=False,
                          execution_timeout=timedelta(hours=12), priority_weight=20, weight_rule="absolute",
                          max_active_tis_per_dag=1)
    def load_bronze(entity, batches, plan):
        from src.pipeline.runner import execute_step

        item = next(batch for batch in batches if batch["entity"] == entity)
        result = execute_step("load", entity, **_load_bronze_kwargs(item, plan))
        return any(not entry["load"]["skipped"] for entry in result.values())

    @task.short_circuit(trigger_rule="none_failed_min_one_success")
    def run_silver(plan, loaded):
        return plan["stop_after"] in ("silver", "gold") and any(loaded)

    @task.short_circuit
    def run_gold(plan):
        return plan["stop_after"] == "gold"

    plan = execution_plan()
    with TaskGroup(group_id="raw_layer", tooltip="Extract từ API hoặc quét Parquet trên MinIO"):
        branch = choose_source(plan)
        init_infra(plan) >> branch
        extracted, scanned = [], []
        for entity in ENTITIES:
            with TaskGroup(group_id=entity):
                prepared = prepare_api(entity, plan)
                scan = scan_minio(entity, plan)
                branch >> [prepared, scan]
                extracted.append(extract_api(prepared, plan))
                scanned.append(scan)

    with TaskGroup(group_id="bronze_layer", tooltip="Nạp các batch đã chọn vào PostgreSQL"):
        batches = plan_bronze(plan, extracted, scanned)
        extracted >> clear_stop(plan) >> batches
        tables = choose_tables(batches)
        loaded = []
        for entity in ENTITIES:
            with TaskGroup(group_id=entity):
                load = load_bronze(entity, batches, plan)
                tables >> load
                loaded.append(load)

    silver_layer = _build_silver_layer()
    gold_layer = _build_gold_layer()

    run_silver(plan, loaded) >> silver_layer >> run_gold(plan) >> gold_layer


tmdb_elt_pipeline()

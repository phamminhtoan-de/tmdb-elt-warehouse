from datetime import timedelta

import pendulum
from airflow.sdk import Param, TaskGroup, dag, task

from src.pipeline.dag_common import (
    DBT_TIMEOUT, EXTRACT_TIMEOUT, INGESTION_POOL, INIT_TIMEOUT, LOAD_TIMEOUT,
    OPS_DAGRUN_TIMEOUT, PIPELINE_PYTHON, RUN_ID_PATTERN, dbt_build_cmd,
    load_entities, log_failure_callback,
)
from src.pipeline.ops_plan import bronze_inputs, build_plan


def _dbt_model_task(model_name, indirect_selection="cautious"):
    @task.bash(task_id=model_name, execution_timeout=DBT_TIMEOUT)
    def _run():
        return dbt_build_cmd(f"--select {model_name}", model_name, indirect_selection)

    return _run()


ENTITIES = load_entities()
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


def optional_date(description):
    return Param(None, type=["null", "string"], format="date", description=description)


@dag(
    dag_id="tmdb_elt_pipeline",
    schedule="0 0 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=OPS_DAGRUN_TIMEOUT,
    is_paused_upon_creation=True,
    default_args={
        "owner": "tmdb-elt",
        "on_failure_callback": log_failure_callback,
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    params={
        "source": Param("api", type="string", enum=["api", "parquet"]),
        "entities": Param(ENTITIES, type="array", minItems=1, uniqueItems=True,
                          items={"type": "string", "enum": ENTITIES}),
        "stop_after": Param("gold", type="string", enum=["extract", "bronze", "silver", "gold"]),
        "update_watermark": Param("auto", type="string", enum=["auto", "yes", "no"],
                                  description="Auto chỉ cập nhật API incremental không chỉ định ngày."),
        "mode": Param("incremental", type="string", enum=["incremental", "full"],
                      description="Full bỏ qua watermark, vẫn dùng khoảng ngày của API changes."),
        "start_date": optional_date("API: bắt đầu backfill (UTC)."),
        "end_date": optional_date("API: kết thúc backfill (UTC)."),
        "run_id": Param(None, type=["null", "string"], pattern=RUN_ID_PATTERN),
        "force": Param(False, type="boolean", description="API: reset checkpoint và thay thế batch."),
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
    @task
    def execution_plan(params=None, dag_run=None):
        when = (dag_run.logical_date or dag_run.run_after).astimezone(pendulum.UTC)
        stamp = when.strftime("%Y%m%d" if dag_run.run_type == "scheduled" else "%Y%m%dT%H%M%S%fZ")
        return build_plan(dict(params), ENTITIES, stamp, when.date().isoformat())

    @task
    def selected_entities(plan):
        return plan["entities"]

    @task.external_python(python=PIPELINE_PYTHON, execution_timeout=INIT_TIMEOUT, expect_airflow=False)
    def init_infra(plan):
        from src.pipeline.runner import execute_step

        if not plan["dry_run"]:
            execute_step("init")

    @task.branch
    def choose_source(plan):
        return "prepare_api" if plan["source"] == "api" else "scan_minio"

    # Separate reset from extract so a retried extract resumes its checkpoint.
    @task.external_python(python=PIPELINE_PYTHON, pool=INGESTION_POOL, expect_airflow=False,
                          execution_timeout=INIT_TIMEOUT)
    def prepare_api(entity, plan):
        from src.pipeline.runner import execute_step

        if plan["force"]:
            execute_step("reset", entity, run_id=plan["run_id"])
        return entity

    @task.external_python(python=PIPELINE_PYTHON, pool=INGESTION_POOL, expect_airflow=False,
                          execution_timeout=EXTRACT_TIMEOUT, priority_weight=10, weight_rule="absolute")
    def extract_api(entity, plan):
        from src.pipeline.runner import execute_step

        execute_step("extract", entity, run_id=plan["run_id"], run_date=plan["run_date"],
                     mode=plan["mode"], start_date=plan["start_date"], end_date=plan["end_date"])
        return {"entity": entity, "ids": [plan["run_id"]]}

    @task.external_python(python=PIPELINE_PYTHON, pool=INGESTION_POOL, expect_airflow=False,
                          execution_timeout=LOAD_TIMEOUT)
    def scan_minio(entity, plan):
        from src.pipeline.runner import scan_entity

        return scan_entity(entity, plan)

    @task(trigger_rule="none_failed_min_one_success")
    def plan_bronze(plan, extracted, scanned):
        return bronze_inputs(plan, extracted if plan["source"] == "api" else scanned)

    @task.external_python(python=PIPELINE_PYTHON, pool=INGESTION_POOL, expect_airflow=False,
                          execution_timeout=LOAD_TIMEOUT, priority_weight=20, weight_rule="absolute")
    def load_bronze(item, plan):
        from src.pipeline.runner import execute_step

        entity = item["entity"]
        if plan["source"] == "api":
            result = execute_step("load", entity, run_id=plan["run_id"], replace=plan["force"],
                                  no_watermark=not plan["update_watermark"])
        else:
            result = execute_step("load", entity, planned_ids=item["ids"], replace=plan["replace"],
                                  synced_date=plan["synced_date"], no_watermark=not plan["update_watermark"])
        return any(not entry["load"]["skipped"] for entry in result.values())

    @task.short_circuit
    def run_silver(plan, loaded):
        return plan["stop_after"] in ("silver", "gold") and any(loaded)

    @task.short_circuit
    def run_gold(plan):
        return plan["stop_after"] == "gold"

    plan = execution_plan()
    entities = selected_entities(plan)
    branch = choose_source(plan)
    init_infra(plan) >> branch
    prepared = prepare_api.partial(plan=plan).expand(entity=entities)
    scanned = scan_minio.partial(plan=plan).expand(entity=entities)
    branch >> [prepared, scanned]
    extracted = extract_api.partial(plan=plan).expand(entity=prepared)
    batches = plan_bronze(plan, extracted, scanned)
    loaded = load_bronze.partial(plan=plan).expand(item=batches)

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

    run_silver(plan, loaded) >> silver_layer >> run_gold(plan) >> gold_layer


tmdb_elt_pipeline()

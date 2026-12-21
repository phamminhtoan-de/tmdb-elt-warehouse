import ast
from importlib.util import find_spec
import runpy
from pathlib import Path
import unittest
from unittest.mock import patch


class TestDagStructure(unittest.TestCase):
    def test_single_dag(self):
        dags = Path(__file__).resolve().parents[1] / "dags"
        self.assertEqual([p.name for p in dags.glob("DAG*.py")], ["DAG_pipeline.py"])
        source = (dags / "DAG_pipeline.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        tasks = {node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)}
        self.assertTrue({"choose_source", "prepare_api", "extract_api", "scan_minio",
                         "plan_bronze", "load_bronze", "run_silver", "run_gold"} <= tasks)
        for token in ('dag_id="tmdb_elt_pipeline"', 'schedule="0 0 * * *"', 'max_active_runs=2',
                      'catchup=False', 'is_paused_upon_creation=True', 'task.external_python',
                      'none_failed_min_one_success', 'pool=INGESTION_POOL', 'log_failure_callback',
                      'group_id="raw_layer"', 'group_id="bronze_layer"', 'group_id=model_name',
                      'group_id="silver_layer"', 'group_id="gold_layer"', 'mart_cast_analytics'):
            self.assertIn(token, source)
        for token in ("main.py", "src.cli", "psycopg2", "requests"):
            self.assertNotIn(token, source)

    @unittest.skipUnless(find_spec("airflow"), "Requires the Airflow image")
    def test_scheduled_mode_follows_ingestion_config(self):
        from src.config.settings import load_ingestion_config

        path = Path(__file__).resolve().parents[1] / "dags" / "DAG_pipeline.py"
        config = load_ingestion_config()
        for mode in ("incremental", "full"):
            with self.subTest(mode=mode), patch("src.config.settings.load_ingestion_config", return_value=config):
                config["extract"]["default_mode"] = mode
                dag = runpy.run_path(str(path))["tmdb_elt_pipeline"]()
                self.assertEqual(dag.params["mode"], mode)

    @unittest.skipUnless(find_spec("airflow"), "Requires the Airflow image")
    def test_table_groups_and_edges(self):
        path = Path(__file__).resolve().parents[1] / "dags" / "DAG_pipeline.py"
        module = runpy.run_path(str(path))
        dag = module["tmdb_elt_pipeline"]()
        for entity in module["ENTITIES"]:
            raw = f"raw_layer.{entity}"
            for step in ("prepare_api", "extract_api", "scan_minio"):
                self.assertEqual(dag.get_task(f"{raw}.{step}").task_group.group_id, raw)
            bronze = f"bronze_layer.{entity}"
            load = dag.get_task(f"{bronze}.load_bronze")
            self.assertEqual(load.task_group.group_id, bronze)
            self.assertIn("bronze_layer.choose_tables", load.upstream_task_ids)
            self.assertIn("run_silver", load.downstream_task_ids)

        for layer, count in (("silver_layer", 11), ("gold_layer", 16)):
            tasks = [t for t in dag.tasks if t.task_id.startswith(layer + ".")]
            self.assertEqual(len(tasks), count)
            self.assertEqual(len({t.task_group.group_id for t in tasks}), count)
            for t in tasks:
                self.assertEqual(t.task_id, t.task_group.group_id + ".dbt_build")
        dim = dag.get_task("gold_layer.gold_core.dim_movie.dbt_build")
        self.assertIn("gold_layer.gold_core.fct_movie_daily_snapshot.dbt_build", dim.downstream_task_ids)

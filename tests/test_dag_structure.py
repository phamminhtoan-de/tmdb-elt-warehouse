import ast
from pathlib import Path
import unittest


class TestDagStructure(unittest.TestCase):
    def test_single_dag(self):
        dags = Path(__file__).resolve().parents[1] / "dags"
        self.assertEqual([p.name for p in dags.glob("DAG*.py")], ["DAG_pipeline.py"])
        source = (dags / "DAG_pipeline.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        tasks = {node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)}
        self.assertTrue({"choose_source", "prepare_api", "extract_api", "scan_minio",
                         "plan_bronze", "load_bronze", "run_silver", "run_gold"} <= tasks)
        for token in ('dag_id="tmdb_elt_pipeline"', 'schedule="0 0 * * *"', 'max_active_runs=1',
                      'catchup=False', 'is_paused_upon_creation=True', 'task.external_python',
                      'none_failed_min_one_success', 'pool=INGESTION_POOL', 'log_failure_callback',
                      'group_id="silver_layer"', 'group_id="gold_layer"', 'mart_cast_analytics'):
            self.assertIn(token, source)
        for token in ("main.py", "src.cli", "psycopg2", "requests"):
            self.assertNotIn(token, source)

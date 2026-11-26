"""DAG integrity tests (chunk 9), run INSIDE the Airflow image:

    docker compose --profile orchestration run --rm airflow-scheduler \
        python -m unittest discover -s /opt/airflow/tests -v

They load the DAG folder like the scheduler does, without running any task.
"""
import unittest

from airflow.models import DagBag

EXPECTED_DAGS = {"batch_pipeline", "refresh_serving", "lakehouse_maintenance"}
BATCH_ORDER = ["check_sources", "ingest_medsl_to_bronze", "ingest_census_to_bronze",
               "run_silver_batch.silver_history", "run_silver_batch.silver_census", "run_data_quality",
               "run_gold_batch", "train_mllib_model", "log_mlflow", "publish_gold_to_postgres", "check_warehouse"]


class TestDags(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)

    def test_no_import_errors(self):
        self.assertEqual(self.bag.import_errors, {})

    def test_expected_dags(self):
        self.assertEqual(set(self.bag.dag_ids), EXPECTED_DAGS)

    def test_batch_pipeline_follows_the_guide(self):
        dag = self.bag.get_dag("batch_pipeline")
        self.assertEqual(set(dag.task_ids), set(BATCH_ORDER))
        order = [t.task_id for t in dag.topological_sort()]
        # the quality gate is upstream of Gold, the model and the warehouse
        for later in ("run_gold_batch", "train_mllib_model", "publish_gold_to_postgres"):
            self.assertLess(order.index("run_data_quality"), order.index(later))
        self.assertIsNone(dag.schedule_interval)          # manual: history does not change daily

    def test_spark_tasks_share_one_pool_and_retry(self):
        for dag in self.bag.dags.values():
            for task in dag.tasks:
                if task.task_type == "SparkJobOperator":
                    self.assertEqual(task.pool, "spark", task.task_id)
                    self.assertGreaterEqual(task.retries, 1, task.task_id)

    def test_no_dag_drives_the_stream(self):
        for dag in self.bag.dags.values():
            self.assertFalse(dag.catchup, dag.dag_id)
            self.assertEqual(dag.max_active_runs, 1, dag.dag_id)
            for task in dag.tasks:
                job = getattr(task, "job", None)
                self.assertNotEqual(job, "stream_bronze", task.task_id)
                self.assertNotIn("--watch", getattr(task, "args", []), task.task_id)

    def test_operator_survives_a_short_runner_outage(self):
        """One failed poll (DNS hiccup) must be retried, not fail a task whose Spark job runs fine."""
        from unittest import mock

        import requests
        from common.spark_job import SparkJobOperator

        op = SparkJobOperator(task_id="t", job="gold_batch", poll_seconds=0)
        ok = mock.Mock(status_code=200)
        with mock.patch("common.spark_job.requests.request",
                        side_effect=[requests.ConnectionError("Failed to resolve 'spark-runner'"), ok]) as req:
            self.assertIs(op._call("GET", "http://spark-runner:8099/jobs/x", {}), ok)
        self.assertEqual(req.call_count, 2)


if __name__ == "__main__":
    unittest.main()

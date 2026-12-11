import json
import os
import shutil
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# Airflow reads its settings when it is first imported, so point it at a throwaway home first.
os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-home-"))
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"

from airflow.dag_processing.dagbag import DagBag  # noqa: E402
from airflow.sdk import CronDataIntervalTimetable  # noqa: E402

from jobreport import gates, pipeline  # noqa: E402


class DagShapeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bag = DagBag(dag_folder=str(ROOT / "dags"))
        cls.dag = cls.bag.dags.get("latam_job_report")

    def test_loads_without_errors(self):
        self.assertEqual(self.bag.import_errors, {})
        self.assertIsNotNone(self.dag)

    def test_tasks_run_in_order(self):
        order = ["extract", "volume_gate", "load", "transform", "quality_gate", "week_complete", "publish_report"]
        self.assertEqual(sorted(self.dag.task_ids), sorted(order))
        for a, b in zip(order, order[1:]):
            self.assertEqual(self.dag.get_task(a).downstream_task_ids, {b}, a)

    def test_schedule_is_daily_one_run_at_a_time(self):
        self.assertIsInstance(self.dag.timetable, CronDataIntervalTimetable)
        self.assertIn("0 0 * * *", repr(self.dag.timetable))
        self.assertEqual(self.dag.max_active_runs, 1)
        self.assertFalse(self.dag.catchup)

    def test_retries_on_steps_that_can_fail_for_a_passing_reason(self):
        for t in ("extract", "load", "transform", "publish_report"):
            task = self.dag.get_task(t)
            self.assertEqual(task.retries, 3, t)
            self.assertTrue(task.retry_exponential_backoff, t)

    def test_gates_do_not_retry(self):
        for t in ("volume_gate", "quality_gate"):
            self.assertEqual(self.dag.get_task(t).retries, 0, t)


def posting(**over):
    p = {"source_id": "F-1", "title": "Backend Engineer", "company": "Acme SpA", "country": "Chile",
         "published_at": "2026-10-06T10:00:00-03:00"}
    p.update(over)
    return p


class GateTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def load_sample(self, start, days):
        for i in range(days):
            d = start + timedelta(days=i)
            pipeline.extract(d, data_dir=self.dir)
            pipeline.load(d, data_dir=self.dir)

    def test_volume_gate_passes_with_no_history_and_says_so(self):
        msg = gates.volume_gate(date(2026, 9, 14), 60, self.dir)
        self.assertIn("nothing to compare with", msg)

    def test_volume_gate_compares_with_the_same_weekday(self):
        self.load_sample(date(2026, 9, 14), 14)
        day = date(2026, 9, 28)  # a Monday; Sep 14 and Sep 21 are the Mondays loaded
        normal = gates.landed_rows  # sample rows for a Monday
        pipeline.extract(day, data_dir=self.dir)
        rows = normal(day, data_dir=self.dir)
        self.assertIn("the last 2 Mondays", gates.volume_gate(day, rows, self.dir))
        with self.assertRaises(gates.GateFailed) as cm:
            gates.volume_gate(day, 5, self.dir)
        self.assertIn("allowed 0.5 to 3.0", str(cm.exception))
        with self.assertRaises(gates.GateFailed):
            gates.volume_gate(day, rows * 4, self.dir)

    def test_volume_gate_fails_on_an_empty_file(self):
        with self.assertRaises(gates.GateFailed):
            gates.volume_gate(date(2026, 9, 14), 0, self.dir)

    def test_a_small_source_can_allow_empty_days_and_skip_the_ratio(self):
        self.assertIn("allows", gates.volume_gate(date(2026, 9, 14), 0, self.dir, allow_empty=True))
        self.load_sample(date(2026, 9, 14), 14)
        day = date(2026, 9, 28)
        with self.assertRaises(gates.GateFailed):
            gates.volume_gate(day, 5, self.dir)  # the sample's Mondays average far more than 5
        self.assertIn("too few to compare", gates.volume_gate(day, 5, self.dir, min_average=1000))

    def test_dag_params_for_real_postings(self):
        dag = DagBag(dag_folder=str(ROOT / "dags")).dags["latam_job_report"]
        self.assertEqual({k: dag.params[k] for k in ("snapshot", "allow_empty_days", "min_average_to_compare")},
                         {"snapshot": None, "allow_empty_days": False, "min_average_to_compare": 0})

    def test_quality_gate_fails_on_a_posting_from_the_future(self):
        f = Path(self.dir) / "in.jsonl"
        f.write_text(json.dumps(posting(published_at="2026-12-01T10:00:00-03:00")) + "\n", encoding="utf-8")
        day = date(2026, 10, 7)
        pipeline.extract(day, "file", f, self.dir)
        pipeline.load(day, "file", self.dir)
        pipeline.transform(self.dir)
        with self.assertRaises(gates.GateFailed) as cm:
            gates.quality_gate(day, self.dir)
        self.assertIn("published no later than the day it was loaded", str(cm.exception))

    def test_quality_gate_passes_on_sample_data(self):
        self.load_sample(date(2026, 9, 14), 3)
        pipeline.transform(self.dir)
        self.assertEqual(gates.quality_gate(date(2026, 9, 16), self.dir), 11)


if __name__ == "__main__":
    unittest.main()

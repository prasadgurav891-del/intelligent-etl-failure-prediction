import gzip
import importlib
import io
import json
import os
import tempfile
import unittest
import sys
from types import ModuleType
from pathlib import Path
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from contextlib import redirect_stdout
from unittest.mock import patch

from etl.extract import iter_runs
from etl.config import Config, effective_record_limit, execution_insert_parameters
from etl.load import RUN_COLS, load_batch
from etl.transform import transform_run
from metadata.collector import TaskMeasurement
from metadata.features import (AUDIT_COLUMNS, PRE_EXECUTION_FEATURE_COLUMNS,
                               classify_failure_origin, pre_execution_features,
                               task_failure_label)


class RaiseException(Exception):
    """Test double for psycopg2.errors.RaiseException (PostgreSQL SQLSTATE P0001)."""


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.result = None

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, statement, params=None):
        sql = " ".join(statement.lower().split())
        self.connection.statements.append(statement)
        if "raise exception using" in sql:
            raise RaiseException("Injected database failure for DATABASE_FAILURE_SIMULATION")
        if sql.startswith("select to_regclass"):
            self.result = ("workflow_runs",)
        elif sql.startswith("insert into etl_executions"):
            self.connection.execution_inserts.append(params)
        elif sql.startswith("insert into etl_task_metadata"):
            names = ("etl_run_id", "task_name", "task_position", "start_time", "end_time",
                     "duration_sec", "records_read", "records_written", "records_failed", "status",
                     "error_type", "error_message", "cpu_percent", "memory_percent", "input_records",
                     "output_records", "throughput", "failure_origin", "resource_metrics_error")
            self.connection.task_rows.append(dict(zip(names, params)))
        elif sql.startswith("update etl_executions"):
            self.connection.final_status = params[1]
            self.connection.final_error_type = params[2]
            self.connection.final_error_message = params[3]

    def fetchone(self):
        return self.result


class FakeConnection:
    def __init__(self):
        self.execution_inserts = []
        self.task_rows = []
        self.statements = []
        self.final_status = None
        self.final_error_type = None
        self.final_error_message = None
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class EtlUnitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fake_driver = SimpleNamespace(connect=None)
        with patch.dict(sys.modules, {"psycopg2": fake_driver}):
            cls.pipeline = importlib.import_module("etl.pipeline")

    def run_stubbed_pipeline(self, scenario, run_count=2, transform_error=None):
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".jsonl", delete=False) as f:
            for index in range(run_count):
                run = {"_id": f"run-{index}", "repository_name": "org/repo",
                       "workflow_path": ".github/workflows/ci.yml", "metadata": {},
                       "log_insights": [{"file": f"job-{index}.log", "steps": [{"type": "shell"}]}]}
                f.write(json.dumps(run) + "\n")
            source_path = f.name
        config = Config(source_path=source_path, batch_size=1, progress_every=1,
                        db_host="localhost", db_port=5432, db_name="test", db_user="test",
                        db_password="", resource_memory_limit_bytes=32 * 1024 * 1024)
        connection = FakeConnection()

        def fake_load_batch(conn, runs, jobs, steps, simulate_failure=False):
            if simulate_failure:
                conn.rollback()
                raise RaiseException("Injected database failure for DATABASE_FAILURE_SIMULATION")
            conn.commit()

        outcome = None
        error = None
        transform_patch = (patch.object(self.pipeline, "transform_run", side_effect=transform_error)
                           if transform_error is not None else patch.object(self.pipeline, "transform_run", wraps=self.pipeline.transform_run))
        try:
            with patch.object(self.pipeline.psycopg2, "connect", return_value=connection), \
                 patch.object(self.pipeline, "load_batch", side_effect=fake_load_batch), \
                 transform_patch, \
                 redirect_stdout(io.StringIO()):
                try:
                    outcome = self.pipeline.run_pipeline(config, limit=run_count, scenario=scenario, seed=42)
                except Exception as exc:
                    error = exc
        finally:
            os.unlink(source_path)
        return connection, outcome, error

    def test_stream_extracts_jsonl(self):
        with tempfile.NamedTemporaryFile(suffix=".gz", delete=False) as f:
            path = f.name
        try:
            with gzip.open(path, "wt", encoding="utf-8") as f:
                f.write(json.dumps({"_id": "x"}) + "\n")
                f.write(json.dumps({"_id": "y"}) + "\n")
            self.assertEqual(["x", "y"], [r["_id"] for r in iter_runs(path, limit=2)])
        finally:
            os.unlink(path)

    def test_malformed_record_is_reported_and_skipped(self):
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", delete=False) as f:
            f.write('{"_id":"ok"}\n{bad json}\n{"_id":"next"}\n')
            path = f.name
        failures = []
        try:
            self.assertEqual(["ok", "next"], [r["_id"] for r in iter_runs(path, on_error=lambda n, e: failures.append(n))])
            self.assertEqual([2], failures)
        finally:
            os.unlink(path)

    def test_transform_and_reproducible_ids(self):
        run = {"_id": "r1", "repository_name": "org/repo", "workflow_path": ".github/a.yml",
               "metadata": {"conclusion": "failure"}, "log_insights": [{"file": "job.log", "steps": [{"type": "shell", "duration_sec": "1.5", "error": "parser"}]}]}
        transformed = transform_run(run)
        self.assertEqual(transformed, transform_run(run))
        self.assertEqual("r1_0", transformed[1][0]["job_id"])
        self.assertEqual("r1_0_0", transformed[2][0]["step_id"])
        self.assertEqual(1.5, transformed[2][0]["duration_sec"])
        self.assertIn("parser", transformed[2][0]["parser_error_json"])

    def test_metadata_measurement(self):
        measurement = TaskMeasurement()
        measurement.elapsed = 0.01
        duration, cpu, memory, started, ended = measurement.finish()
        self.assertGreaterEqual(duration, 0.01)
        self.assertTrue(cpu is None or cpu >= 0)
        self.assertTrue(memory is None or memory >= 0)
        self.assertLessEqual(started, ended)

    def test_task_failure_label_tracks_own_task_status(self):
        self.assertEqual(1, task_failure_label("FAILURE"))
        self.assertEqual(0, task_failure_label("SUCCESS"))
        self.assertIsNone(task_failure_label("SKIPPED"))
        # A prior failed transform is not the load task's label.
        self.assertEqual(0, task_failure_label("SUCCESS"))

    def test_injected_failures_are_distinguished_from_observed(self):
        self.assertEqual("INJECTED", classify_failure_origin("INVALID_DATA", "transform", "FAILURE"))
        self.assertEqual("INJECTED", classify_failure_origin("DATABASE_FAILURE_SIMULATION", "load", "FAILURE"))
        self.assertEqual("OBSERVED", classify_failure_origin("NORMAL", "transform", "FAILURE"))
        self.assertIsNone(classify_failure_origin("INVALID_DATA", "load", "SUCCESS"))

    def test_historical_features_use_only_completed_earlier_executions(self):
        start = datetime(2026, 11, 11, tzinfo=timezone.utc)
        history = [
            {"task_name": "transform", "execution_ended_at": start - timedelta(days=1),
             "task_failure": 1, "duration_sec": 5.0, "cpu_percent": 25.0, "memory_percent": 4.0},
            {"task_name": "transform", "execution_ended_at": start,
             "task_failure": 0, "duration_sec": 9.0, "cpu_percent": 80.0, "memory_percent": 9.0},
            {"task_name": "load", "execution_ended_at": start - timedelta(days=2),
             "task_failure": 0, "duration_sec": 3.0, "cpu_percent": 10.0, "memory_percent": 2.0},
            {"task_name": "transform", "execution_ended_at": None,
             "task_failure": 1, "duration_sec": 20.0, "cpu_percent": 90.0, "memory_percent": 20.0},
        ]
        features = pre_execution_features(source_size_bytes=1234, requested_limit=100,
            effective_limit=100, batch_size=10, resource_memory_limit_bytes=1024,
            task_name="transform", task_position=2,
            task_count=3, scenario="NORMAL", execution_started_at=start, history=history)
        self.assertEqual(1, features["historical_task_execution_count"])
        self.assertEqual(1.0, features["historical_task_failure_rate"])
        self.assertEqual(5.0, features["historical_avg_duration_sec"])
        self.assertEqual(25.0, features["historical_avg_cpu_percent"])
        self.assertEqual(set(PRE_EXECUTION_FEATURE_COLUMNS), set(PRE_EXECUTION_FEATURE_COLUMNS) & set(features))
        self.assertNotIn("previous_task_status", PRE_EXECUTION_FEATURE_COLUMNS)
        self.assertNotIn("duration_sec", PRE_EXECUTION_FEATURE_COLUMNS)
        self.assertNotIn("output_records", PRE_EXECUTION_FEATURE_COLUMNS)
        self.assertIn("scenario", AUDIT_COLUMNS)

    def test_large_data_limit_is_a_single_five_times_pass(self):
        self.assertEqual(5000, effective_record_limit(1000, "LARGE_DATA"))
        self.assertEqual(1000, effective_record_limit(1000, "NORMAL"))
        self.assertIsNone(effective_record_limit(None, "LARGE_DATA"))

    def test_execution_configuration_is_mapped_to_insert_parameters(self):
        with tempfile.NamedTemporaryFile(delete=False) as f:
            f.write(b"dataset-bytes")
            source_path = f.name
        try:
            env = {"GHALOGS_PATH": source_path, "BATCH_SIZE": "256", "PROGRESS_EVERY": "100",
                   "DB_HOST": "localhost", "DB_PORT": "5432", "DB_NAME": "test",
                   "DB_USER": "test", "DB_PASSWORD": "",
                   "RESOURCE_MEMORY_LIMIT_BYTES": str(64 * 1024 * 1024)}
            with patch.dict(os.environ, env):
                config = Config.from_env()
            started = datetime(2026, 11, 21, tzinfo=timezone.utc)
            params = execution_insert_parameters("test-run", "LARGE_DATA", 42,
                                                 started, config, 1000)
            self.assertEqual(("test-run", "LARGE_DATA", started, 42, len(b"dataset-bytes"),
                              1000, 5000, 256, 64 * 1024 * 1024, 3), params)
        finally:
            os.unlink(source_path)

    def test_training_view_has_historical_cutoff_and_no_post_run_leakage(self):
        sql = Path("database/schema.sql").read_text(encoding="utf-8").lower()
        view_sql = sql.split("create view ml_training_data as", 1)[1]
        self.assertIn("prior.ended_at < e.started_at", view_sql)
        self.assertIn("case m.status when 'success' then 0 when 'failure' then 1", view_sql)
        self.assertNotIn("previous_task_status", view_sql)
        self.assertNotIn("m.output_records", view_sql)
        self.assertNotIn("m.duration_sec,", view_sql)
        self.assertNotIn("workflow_runs", view_sql)

    def test_resource_measurement_uses_process_cpu_and_rss(self):
        class FakeProcess:
            cpu = 0
            def cpu_times(self):
                self.cpu += 0.02
                return SimpleNamespace(user=self.cpu, system=0.0)
            def memory_info(self):
                return SimpleNamespace(rss=100)
        fake_psutil = SimpleNamespace(Process=FakeProcess,
                                      virtual_memory=lambda: SimpleNamespace(total=1000))
        with patch.dict(sys.modules, {"psutil": fake_psutil}):
            measurement = TaskMeasurement()
            token = measurement.begin()
            measurement.end(token)
            duration, cpu, memory, _, _ = measurement.finish()
        self.assertGreater(duration, 0)
        self.assertGreater(cpu, 0)
        self.assertEqual(10.0, memory)

    def test_missing_psutil_is_explained_without_fabricating_values(self):
        with patch.dict(sys.modules, {"psutil": None}):
            measurement = TaskMeasurement()
            token = measurement.begin()
            measurement.end(token)
            _, cpu, memory, _, _ = measurement.finish()
        self.assertIsNone(cpu)
        self.assertIsNone(memory)
        self.assertRegex(measurement.resource_metrics_error, r"ImportError|ModuleNotFoundError")

    def test_zero_operation_metrics_are_explained(self):
        class FakeProcess:
            def cpu_times(self):
                return SimpleNamespace(user=0.0, system=0.0)
            def memory_info(self):
                return SimpleNamespace(rss=100)
        fake_psutil = SimpleNamespace(Process=FakeProcess,
                                      virtual_memory=lambda: SimpleNamespace(total=1000))
        with patch.dict(sys.modules, {"psutil": fake_psutil}):
            measurement = TaskMeasurement()
            _, cpu, memory, _, _ = measurement.finish()
        self.assertIsNone(cpu)
        self.assertIsNone(memory)
        self.assertEqual("No measured task operation was recorded", measurement.resource_metrics_error)

    def test_measurement_diagnostic_is_wired_to_storage_and_audit_view(self):
        pipeline = Path("etl/pipeline.py").read_text(encoding="utf-8")
        schema = Path("database/schema.sql").read_text(encoding="utf-8")
        migration = Path("database/migrations/002_execution_metadata_diagnostics.sql").read_text(encoding="utf-8")
        exporter = Path("etl/export_ml_data.py").read_text(encoding="utf-8")
        self.assertIn("resource_metrics_error", pipeline)
        self.assertIn("resource_metrics_error", schema)
        self.assertIn("resource_metrics_error", migration)
        self.assertIn("AUDIT_COLUMNS", exporter)

    def test_normal_pipeline_records_extract_transform_and_load_metrics(self):
        conn, outcome, error = self.run_stubbed_pipeline("NORMAL")
        self.assertIsNone(error)
        self.assertEqual("SUCCESS", outcome["status"])
        self.assertEqual("SUCCESS", conn.final_status)
        rows = {row["task_name"]: row for row in conn.task_rows}
        self.assertEqual({"extract", "transform", "load"}, set(rows))
        self.assertEqual(("SUCCESS", 2, 2, 0), tuple(rows["extract"][k] for k in ("status", "records_read", "records_written", "records_failed")))
        self.assertEqual(("SUCCESS", 2, 6, 0), tuple(rows["transform"][k] for k in ("status", "records_read", "records_written", "records_failed")))
        self.assertEqual(("SUCCESS", 6, 6, 0), tuple(rows["load"][k] for k in ("status", "records_read", "records_written", "records_failed")))
        self.assertTrue(all(row["duration_sec"] > 0 for row in rows.values()))
        self.assertTrue(all(row["error_type"] is None for row in rows.values()))
        self.assertTrue(all(row["failure_origin"] is None for row in rows.values()))

    def test_injected_transform_failure_is_recorded_and_load_is_skipped(self):
        conn, outcome, error = self.run_stubbed_pipeline("TRANSFORMATION_FAILURE", run_count=1)
        self.assertIsNone(outcome)
        self.assertIsInstance(error, ValueError)
        self.assertEqual("FAILURE", conn.final_status)
        rows = {row["task_name"]: row for row in conn.task_rows}
        self.assertEqual("SUCCESS", rows["extract"]["status"])
        self.assertEqual("FAILURE", rows["transform"]["status"])
        self.assertEqual("ValueError", rows["transform"]["error_type"])
        self.assertEqual("INJECTED", rows["transform"]["failure_origin"])
        self.assertEqual("SKIPPED", rows["load"]["status"])
        self.assertIsNone(rows["load"]["failure_origin"])
        self.assertIsNone(rows["load"]["error_type"])

    def test_injected_database_failure_reaches_load_and_rolls_back(self):
        conn, outcome, error = self.run_stubbed_pipeline("DATABASE_FAILURE_SIMULATION", run_count=1)
        self.assertIsNone(outcome)
        self.assertIsInstance(error, RaiseException)
        self.assertEqual("FAILURE", conn.final_status)
        self.assertGreaterEqual(conn.rollbacks, 1)
        rows = {row["task_name"]: row for row in conn.task_rows}
        self.assertEqual("SUCCESS", rows["extract"]["status"])
        self.assertEqual("SUCCESS", rows["transform"]["status"])
        self.assertEqual("FAILURE", rows["load"]["status"])
        self.assertEqual("RaiseException", rows["load"]["error_type"])
        self.assertEqual("INJECTED", rows["load"]["failure_origin"])

    def test_load_failure_injection_is_postgresql_exception_and_rolls_back_batch(self):
        connection = FakeConnection()
        extras = ModuleType("psycopg2.extras")
        extras.execute_values = lambda cursor, statement, values, template=None: cursor.connection.statements.append(statement)
        run = {column: None for column in RUN_COLS.split(",")}
        run["run_id"] = "injected-run"
        with patch.dict(sys.modules, {"psycopg2.extras": extras}):
            with self.assertRaisesRegex(RaiseException, "Injected database failure"):
                load_batch(connection, [run], [], [], simulate_failure=True)
        self.assertEqual(1, connection.rollbacks)
        self.assertEqual(0, connection.commits)
        self.assertIn("INSERT INTO workflow_runs", connection.statements[0])
        injection = connection.statements[-1]
        self.assertIn("ERRCODE = 'P0001'", injection)
        self.assertIn("END;", injection)
        self.assertFalse(any("1 / 0" in statement for statement in connection.statements))

    def test_record_level_transform_failure_keeps_original_exception_type(self):
        conn, outcome, error = self.run_stubbed_pipeline(
            "NORMAL", run_count=1, transform_error=TypeError("bad transformed input"))
        self.assertIsNone(error)
        self.assertEqual("FAILURE", outcome["status"])
        rows = {row["task_name"]: row for row in conn.task_rows}
        self.assertEqual("FAILURE", rows["transform"]["status"])
        self.assertEqual("TypeError", rows["transform"]["error_type"])
        self.assertEqual("bad transformed input", rows["transform"]["error_message"])
        self.assertEqual("OBSERVED", rows["transform"]["failure_origin"])

    def test_resource_threshold_failure_behavior_is_unchanged(self):
        conn, outcome, error = self.run_stubbed_pipeline("RESOURCE_THRESHOLD_FAILURE", run_count=1)
        self.assertIsNone(outcome)
        self.assertIsInstance(error, MemoryError)
        self.assertIn("requested 67108864 bytes, configured limit 33554432 bytes", str(error))
        rows = {row["task_name"]: row for row in conn.task_rows}
        self.assertEqual("SKIPPED", rows["extract"]["status"])
        self.assertEqual("FAILURE", rows["transform"]["status"])
        self.assertEqual("INJECTED", rows["transform"]["failure_origin"])
        self.assertEqual("SKIPPED", rows["load"]["status"])


if __name__ == "__main__":
    unittest.main()

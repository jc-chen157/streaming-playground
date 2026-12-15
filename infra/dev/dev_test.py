import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, call, patch

from infra.dev import dev
from benchmarks.starrocks.layouts import loader, project


class DevTest(unittest.TestCase):
    def test_service_summary_uses_published_ports_and_dev_dashboard(self):
        ports = {("generator", 8090): 18090, ("observability", 3000): 13001}
        with patch.object(dev, "port", side_effect=lambda name, port: ports.get((name, port), port)):
            summary = dev.service_summary()
        self.assertIn("http://127.0.0.1:18090/", summary)
        self.assertIn("http://127.0.0.1:13001/d/starrocks-usage/starrocks-usage-experiments?var-workspace=dev", summary)
        self.assertIn("127.0.0.1:9092", summary)
        self.assertIn("127.0.0.1:9030", summary)

    def test_reuse_only_one_running_development_job(self):
        running = dict(name=dev.JOB, state="RUNNING", jid="current")
        history = [dict(running, state="FINISHED"), dict(running, name="unrelated")]
        self.assertIsNone(dev.active_job(history))
        self.assertEqual("current", dev.active_job(history + [running]))
        with self.assertRaisesRegex(RuntimeError, "Multiple"):
            dev.active_job([running, dict(running, jid="other")])
        with patch.object(dev.stack, "http", side_effect=[{"jobs": [running]}, running | {"vertices": []}]), \
                patch.object(dev, "jm") as submit:
            dev.ensure_job("http://localhost", install=True)
            submit.assert_not_called()

    def test_restore_or_refuse_to_duplicate_deltas(self):
        with patch.object(dev, "jm", return_value="173.4 /opt/flink/checkpoints/dev/savepoints/s1"):
            self.assertEqual("file:///opt/flink/checkpoints/dev/savepoints/s1", dev.restore_path())
        with patch.object(dev, "jm", return_value=""), patch.object(dev, "compose") as compose:
            compose.return_value = "\n".join(f"{dev.stack.DELTA}:{p}:0" for p in range(3))
            self.assertIsNone(dev.restore_path())
            compose.return_value = compose.return_value.replace(":1:0", ":1:40")
            with self.assertRaisesRegex(RuntimeError, "Refusing"):
                dev.restore_path()

    def test_each_table_has_one_source_and_is_safe_to_revisit(self):
        self.assertEqual(14, len(set(dev.TARGETS)))
        for database, table in dev.TARGETS:
            with self.subTest(database=database, table=table):
                cursor = MagicMock()
                columns = project.RAW_NAMES if table == "raw" else [
                    *project.TABLES[table]["key"], *project.SOURCES, *project.peaks(table)]
                cursor.fetchall.return_value = [{"Field": col} for col in columns]
                cursor.fetchone.return_value = None
                dev.ensure_table(cursor, database, table, {})
                sql = cursor.execute.call_args.args[0]
                topic = dev.stack.DELTA if database == dev.FLINK else dev.stack.RAW
                self.assertIn(f'"kafka_topic" = \'{topic}\'', sql)
                self.assertIn('"desired_concurrent_number" = \'1\'', sql)
                self.assertIn("read_committed", sql)
                cursor.reset_mock()
                dev.ensure_table(cursor, database, table, {loader.job_name(database, table): {}})
                self.assertFalse(any("CREATE ROUTINE LOAD" in call.args[0]
                                     for call in cursor.execute.call_args_list))
                cursor.fetchone.return_value = (1,)
                with self.assertRaisesRegex(RuntimeError, "populated"):
                    dev.ensure_table(cursor, database, table, {})

    def test_development_never_invokes_experiment_compose(self):
        with patch.object(dev.subprocess, "run") as run:
            dev.compose("down")
            args = run.call_args.args[0]
            self.assertIn("streaming-playground-dev", args)
            self.assertIn("compose.yaml", args)
            self.assertNotIn("compose.usage.yaml", args)
            self.assertNotIn("--volumes", args)


class LifecycleTest(unittest.TestCase):
    hashes = "kafka k\nregistry r\nkafka-init i\ncheckpoint-init c\njobmanager j\nstarrocks s"
    ready = "kafka running healthy 0 k\nregistry running healthy 0 r\nkafka-init exited  0 i"

    def test_warm_start_skips_the_broker_registry_and_topic_initializer(self):
        with patch.object(dev, "compose", side_effect=[self.hashes, self.ready, None]) as compose, \
                patch.object(dev, "bootstrap") as bootstrap:
            dev.startup()
        compose.assert_called_with("up", "-d", "--wait", "--wait-timeout", "240", "--no-deps",
                                   "checkpoint-init", "jobmanager", "starrocks")
        bootstrap.assert_called_once_with(install=True)

    def test_cold_or_changed_services_use_full_dependency_chain(self):
        for state in ("", self.ready.replace("healthy", "starting"), self.ready.replace("0 r", "0 old"),
                      self.ready.replace("0 i", "1 i"), self.ready.splitlines()[0]):
            with self.subTest(state=state), patch.object(dev, "bootstrap"), \
                    patch.object(dev, "compose", side_effect=[self.hashes, state, None]) as compose:
                dev.startup()
                compose.assert_called_with("up", "-d", "--wait", "--wait-timeout", "240")

    def test_down_saves_flink_and_leaves_only_kafka_and_registry_running(self):
        running = "kafka\nregistry\ngenerator\njobmanager\ntaskmanager\nstarrocks\notel-collector\nobservability\nkafka-ui"
        job = dict(name=dev.JOB, state="RUNNING", jid="current")
        with patch.object(dev, "compose", return_value=running) as compose, patch.object(dev, "port"), \
                patch.object(dev.stack, "http", return_value={"jobs": [job]}), patch.object(dev, "jm") as jm:
            dev.shutdown()
        jm.assert_called_once_with("flink", "stop", "-p", "file:///opt/flink/checkpoints/dev/savepoints", "current")
        self.assertEqual(compose.call_args_list[1:], [
            call("stop", "generator"),
            call("stop", "--timeout", "30", "jobmanager", "taskmanager", "starrocks", "otel-collector",
                 "observability", "kafka-ui"),
        ])

    def test_repeated_down_is_a_noop_and_down_all_retains_volumes(self):
        with patch.object(dev, "compose", return_value="kafka\nregistry") as compose:
            dev.shutdown()
            compose.assert_called_once_with("ps", "--services", "--filter", "status=running", capture=True)
            dev.shutdown(all_services=True)
            compose.assert_called_with("down", "--timeout", "30")

    def test_urls_after_down_only_look_up_the_two_running_services(self):
        with patch.object(dev, "running_services", return_value=["kafka", "registry"]), \
                patch.object(dev, "port", side_effect=[8085, 9092]) as port:
            dev.show_urls()
        self.assertEqual(port.call_args_list, [call("registry", 8080), call("kafka", 9092)])


class ClearTest(unittest.TestCase):
    def setUp(self):
        self.marker = Path(self.enterContext(TemporaryDirectory())) / "clear-in-progress.json"
        self.ends = {"0": 5, "1": 0, "2": 3}
        self.rows = [
            {"Name": loader.job_name(db, name), "State": "RUNNING", "Id": i, "CreateTime": "today",
             "Progress": json.dumps({"0": "4", "1": "OFFSET_ZERO", "2": "2"})}
            for i, (db, name) in enumerate(dev.TARGETS) if db == dev.DIRECT
        ]
        self.cursor = MagicMock()
        self.status = self.enterContext(patch.object(dev, "generator_status", return_value={"phase": "IDLE"}))
        self.compose = self.enterContext(patch.object(dev, "compose"))
        self.offsets = self.enterContext(patch.object(dev, "end_offsets", return_value=self.ends))

    def drain(self, *totals):
        self.cursor.fetchall.side_effect = [self.rows, [{"events": n} for n in totals]]
        return dev.drained(self.cursor, self.ends, self.marker)

    def test_busy_generator_prevents_any_sql(self):
        for phase in ("RUNNING", "STOPPING"):
            self.status.return_value = {"phase": phase}
            with self.assertRaisesRegex(RuntimeError, "Stop generation"):
                dev.clear()
        self.compose.assert_not_called()

    def test_wait_for_every_partition_and_committed_flink_totals(self):
        self.assertIsNone(self.drain(*([8] * 13), 7))
        self.assertIsNone(self.drain(*([8] * 13), 0))
        self.assertEqual(8, self.drain(*([8] * 14))["events"])
        self.rows[-1]["Progress"] = '{"0": "4", "2": "1"}'
        self.assertFalse(self.drain(*([8] * 14)))
        self.compose.assert_not_called()

    def test_clear_only_managed_tables_and_check_they_are_empty(self):
        proof = self.drain(*([8] * 14))
        self.cursor.reset_mock()
        self.cursor.fetchall.side_effect = [[{"events": 0}] * 14]
        dev.clear_tables(self.cursor, proof, self.marker)
        sql = [c.args[0] for c in self.cursor.execute.call_args_list]
        self.assertEqual([f"TRUNCATE TABLE {project.table_name(db, name)}" for db, name in dev.TARGETS], sql[:-1])
        self.assertIn("COUNT(*)", sql[-1])
        self.assertEqual(13, sql[-1].count("SUM(event_count)"))
        self.assertEqual([call("pause", "generator"), call("unpause", "generator")], self.compose.call_args_list)
        self.assertFalse(self.marker.exists())

    def test_new_input_cancels_before_first_truncate(self):
        proof = self.drain(*([8] * 14))
        self.cursor.reset_mock()
        self.offsets.return_value = self.ends | {"2": 4}
        with self.assertRaisesRegex(RuntimeError, "input changed"):
            dev.clear_tables(self.cursor, proof, self.marker)
        self.cursor.execute.assert_not_called()
        self.compose.assert_called_with("unpause", "generator")

    def test_partial_failure_resumes_only_for_same_input_and_loader(self):
        proof = self.drain(*([8] * 14))
        self.cursor.execute.side_effect = [None, dev.pymysql.OperationalError("unavailable")]
        with self.assertRaises(dev.pymysql.OperationalError):
            dev.clear_tables(self.cursor, proof, self.marker)
        self.compose.assert_called_with("unpause", "generator")
        self.cursor.execute.side_effect = None
        self.assertEqual(proof, self.drain(0, *([8] * 13)))
        self.rows[0]["Id"] += 1
        self.assertIsNone(self.drain(0, *([8] * 13)))

    def test_dry_run_and_empty_tables_do_not_truncate(self):
        with patch.object(dev, "ensure_job"), patch.object(dev, "ensure_loaders"), \
                patch.object(dev, "port"), patch.object(dev.pymysql, "connect"), \
                patch.object(dev, "BIN", self.marker.parent), patch.object(dev, "clear_tables") as truncate, \
                patch.object(dev, "drained", side_effect=[{"events": 12}, {"events": 0}]):
            dev.clear(dry_run=True)
            dev.clear()
            truncate.assert_not_called()


if __name__ == "__main__":
    unittest.main()

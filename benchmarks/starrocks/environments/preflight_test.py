import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from benchmarks.starrocks.environments import preflight


PROJECT = "usage-a1234567a1234567"
VERSION = "4.1.4-4a9848e"
CONFIG = dict(sql_host="fe.test", sql_port=9030, user="pilot", password_env="TEST_SQL_PASSWORD",
              brokers="kafka.test:9092", registry="http://registry.test:8080/apis/ccompat/v7",
              replicas=1, kafka_replicas=1, metric_urls={"fe": "http://fe.test:8030/metrics",
                                                        "be": "http://worker.test:8040/metrics"})


class PreflightTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.config = Path(temp.name) / "nvme.json"
        self.inventory = Path(temp.name) / "inventory.json"
        self.sample = dict(captured_at=int(time.time()), hosts=["worker.test"], path="/data",
                           mount="/data", disks=[dict(tran="nvme", model="test", size=999)],
                           cpu_cores=8, memory_bytes=16000000000, network_mbps=10000)
        self.inventory.write_text(json.dumps([self.sample]))
        self.state = dict(CONFIG, profile="nvme", inventory=str(self.inventory))
        self.config.write_text(json.dumps(dict(CONFIG, inventory=str(self.inventory))))
        self.enterContext(patch.dict(os.environ, USAGE_NVME_CONFIG=str(self.config), TEST_SQL_PASSWORD="private"))
        conn = self.enterContext(patch.object(preflight.database, "connect"))
        self.cur = conn.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
        self.enterContext(patch.object(preflight, "_metrics", return_value={}))

    def configure(self, role, limit="30GB", default="true"):
        worker = dict(Version=VERSION, Alive="true", IP="worker.test", BackendId="1", ComputeNodeId="1",
                      DataCacheMetrics=f"Status: Normal, DiskUsage: 23MB/{limit}, MemUsage: 100MB/2GB")
        self.cur.fetchall.side_effect = [
            [dict(Version=VERSION, Alive="true")], [worker] if role == "BE" else [],
            [worker] if role == "CN" else [], [dict(BE_ID=1, VALUE="/data")],
            [dict(Enabled="true", IsDefault=default, Type="S3", Params="secret")],
        ]

    def test_local_disk_evidence_and_rejection(self):
        self.configure("BE")
        self.assertTrue(preflight.inspect(self.state)["nvme"])
        for invalid in ({"path": "/different"}, {"captured_at": 0}, {"disks": [dict(tran="sata")]}):
            self.configure("BE")
            self.inventory.write_text(json.dumps([self.sample | invalid]))
            with self.assertRaises(ValueError):
                preflight.inspect(self.state)

    def test_shared_data_checks_default_volume_and_cache(self):
        self.state.update(profile="hybrid", volume="benchmark")
        self.configure("CN")
        proof = preflight.inspect(self.state)
        self.assertEqual(30 * 1024 ** 3, proof["cache_bytes"])
        self.assertTrue(proof["volume_active"])
        self.assertNotIn("secret", json.dumps(proof))
        for role, limit, default in (("CN", "0B", "true"), ("BE", "30GB", "true"), ("CN", "30GB", "false")):
            self.configure(role, limit, default)
            with self.assertRaises(ValueError):
                preflight.inspect(self.state)

    def test_no_topic_on_interrupted_setup(self):
        preflight.cleanup({"profile": "nvme", "project": PROJECT})

    def test_no_inline_credential_config(self):
        self.config.write_text(json.dumps({**CONFIG, "password": "do-not-use", "inventory": "/local"}))
        with self.assertRaises(ValueError):
            preflight._config("nvme")

    @patch("kafka.admin.KafkaAdminClient")
    @patch.object(preflight.stack, "http")
    @patch.object(preflight.urllib.request, "urlopen")
    def test_cleanup_only_exact_owned_topic_and_subject(self, request, subjects, admin):
        self.configure("BE")
        subjects.return_value = ["other-value"]
        state = preflight.prepare("nvme", PROJECT, 3)
        self.assertNotIn("private", json.dumps(state))
        topic = PROJECT + ".events.v1"
        self.assertEqual(topic, state["topic"])
        state.update(project=PROJECT)
        admin.return_value.list_topics.return_value = ["other", topic]
        subjects.return_value.append(topic + "-value")
        with self.assertRaises(ValueError):
            preflight.cleanup(dict(state, topic="other"))
        admin.return_value.delete_topics.assert_not_called()
        request.assert_not_called()
        preflight.cleanup(state)
        admin.return_value.delete_topics.assert_called_once_with([topic])
        self.assertEqual(CONFIG["registry"] + "/subjects/" + topic + "-value", request.call_args.args[0].full_url)
        self.assertEqual("DELETE", request.call_args.args[0].method)
        self.configure("BE")
        with self.assertRaises(ValueError):
            preflight.prepare("nvme", PROJECT, 3)


if __name__ == "__main__":
    unittest.main()

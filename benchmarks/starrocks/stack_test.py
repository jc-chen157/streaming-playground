import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from benchmarks.starrocks import stack


class OwnershipTest(unittest.TestCase):
    def test_scoped_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(stack, "ROOT", Path(tmp)), \
             patch.object(stack, "compose") as run, patch.object(stack, "http", return_value=[]):
            state = stack.up("test", "kafka")
            self.assertEqual(stack.read("test"), state)
            with self.assertRaises(FileExistsError):
                stack.up("test", "kafka")
            stack.cleanup("test")
            stack.cleanup("test")
            self.assertEqual(run.call_count, 2)
            self.assertEqual(run.call_args.args[0], state)
            self.assertIn("down", run.call_args.args)

    def test_refuse_unowned_project(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(stack, "ROOT", Path(tmp)):
            folder = stack.workspace("test")
            folder.mkdir(parents=True)
            (folder / "owner.json").write_text(json.dumps({"project": "streaming-playground"}))
            with self.assertRaises(ValueError):
                stack.cleanup("test")
            with self.assertRaises(ValueError):
                stack.workspace("../order")


if __name__ == "__main__":
    unittest.main()

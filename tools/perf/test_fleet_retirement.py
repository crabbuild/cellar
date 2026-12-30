# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location("retire", Path(__file__).parents[1] / "fleet_retire.py")
retire = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(retire)


class Retirement(unittest.TestCase):
    def test_supervisor_requires_clean_exit_and_refuses_restart_after_lost_response(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            disk = "a" * 32
            (root / "fleet-disk").write_text(disk)
            status = dict(step="Drained", disk=disk, generation="current", dependencies=[],
                          retirement=dict(generation="current", digest="f" * 64, stop_receipt="proof"))
            with self.assertRaises(OSError):
                retire.exclude(root, status)
            self.assertEqual(retire.supervise(root, root, [sys.executable, "-c", "exit(1)"]), 1)
            with self.assertRaises(ValueError):
                retire.exclude(root, status)
            self.assertEqual(retire.supervise(root, root, [sys.executable, "-c", "pass"]), 0)
            with retire.lock(root, disk), self.assertRaises(BlockingIOError):
                retire.exclude(root, status)
            for change in [dict(generation="old"), dict(dependencies=["a"]), dict(step="Frozen")]:
                with self.assertRaises(ValueError):
                    retire.exclude(root, dict(status, **change))
            retire.exclude(root, status)
            retire.exclude(root, status)
            with self.assertRaises(ValueError):
                retire.supervise(root, root, [sys.executable, "-c", "pass"])
            self.assertEqual((root / "fleet-disk").read_text(), disk)
            self.assertEqual((root / (disk + ".excluded")).read_text(), "f" * 64)

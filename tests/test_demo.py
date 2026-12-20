"""demo.py exit codes: 0 when all scenarios pass, non-zero on any failure."""

import os
import subprocess
import sys
import unittest

from tests.helpers import SLOW_DISK_SKIP_DEMO, disk_is_fast

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def run_demo(*args):
    return subprocess.run([sys.executable, "demo.py"] + list(args), cwd=ROOT,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          universal_newlines=True, timeout=300)


class DemoExitCodeTest(unittest.TestCase):
    def test_forced_failure_exits_non_zero(self):
        # A 5-failure budget cannot survive 21 forced failures: the client
        # gives up, scenario 1 must FAIL and the process must exit 1. Holds
        # on any disk (giving up early never needs timing margins).
        p = run_demo("--max-failures", "5")
        self.assertEqual(p.returncode, 1, p.stdout)
        self.assertIn("1 chaos purchase   FAIL", p.stdout)
        self.assertIn("FAILED 1 chaos purchase: final 201", p.stdout)
        self.assertIn("RESULT: FAIL", p.stdout)
        # Local-disk timing: the client gave up, yet the delayed request had
        # committed server-side. Giving up never means "not charged".
        if disk_is_fast():
            self.assertNotIn("FAILED 1 chaos purchase: charges == 1", p.stdout)

    def test_full_demo_exits_zero(self):
        if not disk_is_fast():
            self.skipTest(SLOW_DISK_SKIP_DEMO)
        p = run_demo()
        self.assertEqual(p.returncode, 0, p.stdout)
        self.assertIn("RESULT: PASS", p.stdout)
        self.assertNotIn("FAIL", p.stdout)


if __name__ == "__main__":
    unittest.main()

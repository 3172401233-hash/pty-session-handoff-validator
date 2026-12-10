import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pty_handoff_validator.process_lab import run_process_lab


class ProcessLabTests(unittest.TestCase):
    def test_two_real_processes_transfer_pty_and_preserve_bytes(self):
        result = run_process_lab(
            records=240,
            record_size=64,
            rate_seconds=0.0002,
            timeout_seconds=20,
        )
        self.assertTrue(result.ok, result.errors)
        self.assertTrue(result.exact_match)
        self.assertEqual(result.collected_length, result.expected_length)
        self.assertEqual(result.old_pty, result.new_pty)
        self.assertEqual(result.old_child_pid, result.new_child_pid)
        self.assertEqual(result.old_fg_pgrp, result.new_fg_pgrp)
        self.assertIsNotNone(result.handoff_seconds)
        self.assertLess(result.handoff_seconds or 99, 2.0)
        self.assertLess(
            float(result.handoff_metrics.get("total_seconds", 99)), 2.0
        )


if __name__ == "__main__":
    unittest.main()

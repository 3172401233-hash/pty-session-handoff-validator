import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pty_handoff_validator.scenarios import (
    run_acked_output_handoff_scenario,
    run_control_signal_scenario,
    run_echo_handoff_scenario,
    run_foreground_job_handoff_scenario,
    run_memory_bound_scenario,
    run_output_handoff_scenario,
)


class HandoffScenarioTests(unittest.TestCase):
    def test_output_stream_exact_after_handoff(self):
        result = run_output_handoff_scenario(records=240, record_size=64, rate_seconds=0.0002)
        self.assertTrue(result["ok"], result["errors"])
        self.assertEqual(result["received_bytes"], result["expected_bytes"])
        self.assertGreater(result["duplicate_bytes_deduped"], 0)
        self.assertLess(result["handoff"]["total_seconds"], 2.0)

    def test_acknowledged_output_is_not_replayed(self):
        result = run_acked_output_handoff_scenario()
        self.assertTrue(result["ok"], result["errors"])
        self.assertEqual(result["unacked_bytes_at_freeze"], 0)
        self.assertEqual(result["duplicate_bytes"], 0)
        self.assertEqual(result["received_bytes"], result["expected_bytes"])

    def test_echo_stream_exact_across_handoff(self):
        result = run_echo_handoff_scenario()
        self.assertTrue(result["ok"], result["errors"])
        self.assertEqual(result["received_echo_bytes"], result["expected_echo_bytes"])
        self.assertLess(result["input_submit_p99_milliseconds"], 20.0)

    def test_control_signals_and_window_continuity(self):
        result = run_control_signal_scenario()
        self.assertTrue(result["ok"], result["errors"])
        self.assertEqual(result["event_counts"].get("sighup", 0), 0)
        self.assertGreaterEqual(result["event_counts"].get("sigint", 0), 2)
        self.assertLess(result["handoff"]["total_seconds"], 2.0)

    def test_foreground_process_group_signals_survive_handoff(self):
        result = run_foreground_job_handoff_scenario()
        self.assertTrue(result["ok"], result["errors"])
        self.assertGreaterEqual(result["event_counts"].get("child_sigint", 0), 2)
        self.assertGreaterEqual(result["event_counts"].get("child_sigwinch", 0), 4)
        self.assertEqual(result["event_counts"].get("child_sighup", 0), 0)
        self.assertLess(result["handoff"]["total_seconds"], 2.0)

    def test_memory_bounds_enforced(self):
        result = run_memory_bound_scenario()
        self.assertTrue(result["ok"], result["errors"])
        self.assertLessEqual(result["output_queue_bytes"], result["limits"]["max_pending_output_bytes"])
        self.assertLessEqual(result["control_events"], result["limits"]["max_control_events"])


if __name__ == "__main__":
    unittest.main()

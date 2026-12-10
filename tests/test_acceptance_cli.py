import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class AcceptanceCliTests(unittest.TestCase):
    def test_quick_acceptance_report_passes_without_process_or_bench(self):
        with tempfile.TemporaryDirectory(prefix="pty-cli-") as tmp:
            output = Path(tmp) / "report.json"
            command = [
                sys.executable,
                "-m",
                "pty_handoff_validator",
                "acceptance",
                "--quick",
                "--skip-process",
                "--skip-benchmarks",
                "--output",
                str(output),
            ]
            completed = subprocess.run(
                command,
                cwd=str(ROOT),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr + completed.stdout)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(report["ok"], [c for c in report["checks"] if not c["ok"]])

    def test_lab_cli_writes_report(self):
        with tempfile.TemporaryDirectory(prefix="pty-lab-cli-") as tmp:
            output = Path(tmp) / "lab.json"
            command = [
                sys.executable,
                "-m",
                "pty_handoff_validator",
                "lab",
                "--records",
                "120",
                "--record-size",
                "64",
                "--rate-seconds",
                "0.0001",
                "--output",
                str(output),
            ]
            completed = subprocess.run(
                command,
                cwd=str(ROOT),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=30,
                check=False,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr + completed.stdout)
            data = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(data["ok"], data["errors"])


if __name__ == "__main__":
    unittest.main()

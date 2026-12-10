"""Command-line entry point for the PTY handoff validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from .acceptance import run_acceptance
from .benchmark import run_all_benchmarks
from .process_lab import run_process_lab


def _print_json(value: object) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m pty_handoff_validator",
        description="Validate bounded, fenced PTY session handoff.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="run all acceptance checks")
    acceptance.add_argument("--output", default="artifacts/pty-handoff-report.json")
    acceptance.add_argument("--strict", action="store_true", help="exit nonzero on any failed check")
    acceptance.add_argument("--skip-process", action="store_true")
    acceptance.add_argument("--skip-benchmarks", action="store_true")
    acceptance.add_argument("--quick", action="store_true")

    lab = subparsers.add_parser("lab", help="run the separate-process handoff lab")
    lab.add_argument("--output", default="artifacts/process-lab-report.json")
    lab.add_argument("--records", type=int, default=900)
    lab.add_argument("--record-size", type=int, default=64)
    lab.add_argument("--rate-seconds", type=float, default=0.0007)

    bench = subparsers.add_parser("benchmark", help="run performance benchmarks")
    bench.add_argument("--output", default="artifacts/pty-handoff-benchmark.json")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "acceptance":
        report = run_acceptance(
            output_path=args.output,
            include_process=not args.skip_process,
            include_benchmarks=not args.skip_benchmarks,
            quick=args.quick,
        )
        _print_json(
            {
                "ok": report["ok"],
                "elapsed_seconds": report["elapsed_seconds"],
                "output": args.output,
                "failed_checks": [
                    check["name"] for check in report["checks"] if not check["ok"]
                ],
            }
        )
        if args.strict and not report["ok"]:
            return 1
        return 0

    if args.command == "lab":
        result = run_process_lab(
            records=args.records,
            record_size=args.record_size,
            rate_seconds=args.rate_seconds,
        )
        data = result.to_dict()
        if args.output:
            path = Path(args.output)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
        _print_json(data)
        return 0 if result.ok else 1

    if args.command == "benchmark":
        data = run_all_benchmarks()
        if args.output:
            path = Path(args.output)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
        _print_json(data)
        return 0

    parser.error(f"unknown command {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())

"""Aggregate deterministic checks, real PTY scenarios and SLO metrics."""

from __future__ import annotations

import json
import platform
import sys
import time
from pathlib import Path
from typing import Any

from .benchmark import run_all_benchmarks
from .process_lab import run_process_lab
from .scenarios import (
    run_acked_output_handoff_scenario,
    run_control_signal_scenario,
    run_echo_handoff_scenario,
    run_foreground_job_handoff_scenario,
    run_memory_bound_scenario,
    run_output_handoff_scenario,
)


def _check_from_scenario(result: dict[str, Any]) -> dict[str, Any]:
    return {
        "name": result.get("name", "scenario"),
        "ok": bool(result.get("ok")),
        "errors": result.get("errors", []),
        "details": {
            key: value
            for key, value in result.items()
            if key not in {"name", "ok", "errors"}
        },
    }


def _process_check(result: Any) -> dict[str, Any]:
    data = result.to_dict()
    return {
        "name": "separate_process_pty_fd_handoff",
        "ok": bool(result.ok),
        "errors": result.errors,
        "details": data,
    }


def run_acceptance(
    *,
    output_path: str | Path | None = None,
    include_process: bool = True,
    include_benchmarks: bool = True,
    quick: bool = False,
    progress: Any = None,
) -> dict[str, Any]:
    started = time.time()
    checks: list[dict[str, Any]] = []
    benchmarks: dict[str, Any] = {}

    def emit(message: str) -> None:
        if progress is not None:
            progress(message)
        else:
            print(message, flush=True)

    scenario_specs = [
        (
            "output",
            lambda: run_output_handoff_scenario(
                records=260 if quick else 500,
                record_size=64,
                rate_seconds=0.0002 if quick else 0.0005,
            ),
        ),
        ("acked-output", run_acked_output_handoff_scenario),
        ("echo", run_echo_handoff_scenario),
        ("control", run_control_signal_scenario),
        ("foreground-job", run_foreground_job_handoff_scenario),
        ("memory", run_memory_bound_scenario),
    ]
    for label, factory in scenario_specs:
        emit(f"running scenario {label}")
        try:
            result = factory()
        except Exception as exc:  # noqa: BLE001 - report as failed check
            result = {
                "name": f"{label}_scenario",
                "ok": False,
                "errors": [f"{type(exc).__name__}: {exc!r}"],
            }
        check = _check_from_scenario(result)
        checks.append(check)
        emit(f"  {label}: ok={check['ok']} errors={len(check['errors'])}")

    process_result = None
    if include_process:
        emit("running separate-process lab")
        try:
            process_result = run_process_lab(
                records=500 if quick else 900,
                record_size=64,
                rate_seconds=0.0004 if quick else 0.0007,
                timeout_seconds=20,
            )
            checks.append(_process_check(process_result))
            emit(f"  process: ok={process_result.ok} match={process_result.exact_match}")
        except Exception as exc:  # noqa: BLE001
            checks.append(
                {
                    "name": "separate_process_pty_fd_handoff",
                    "ok": False,
                    "errors": [f"{type(exc).__name__}: {exc!r}"],
                    "details": {},
                }
            )

    if include_benchmarks:
        emit("running benchmarks")
        try:
            benchmarks = run_all_benchmarks(progress=emit)
            input_p99 = float(
                benchmarks["input_latency"]["submit_p99_milliseconds"]
            )
            handoff_p99 = float(
                benchmarks["handoff_latency"]["p99_milliseconds"]
            )
            throughput_mib = float(
                benchmarks["pty_throughput"]["throughput_mib_per_second"]
            )
            checks.extend(
                [
                    {
                        "name": "interactive_input_p99_within_20ms",
                        "ok": input_p99 <= 20.0,
                        "errors": [] if input_p99 <= 20.0 else [
                            f"input submit P99 {input_p99:.3f}ms > 20ms"
                        ],
                        "details": {"p99_milliseconds": input_p99, "budget_ms": 20.0},
                    },
                    {
                        "name": "handoff_operation_p99_within_20ms",
                        "ok": handoff_p99 <= 20.0,
                        "errors": [] if handoff_p99 <= 20.0 else [
                            f"handoff P99 {handoff_p99:.3f}ms > 20ms"
                        ],
                        "details": {
                            "p99_milliseconds": handoff_p99,
                            "budget_ms": 20.0,
                            "iterations": benchmarks["handoff_latency"]["iterations"],
                        },
                    },
                    {
                        "name": "real_pty_throughput_above_20MiB_s",
                        "ok": throughput_mib >= 20.0,
                        "errors": [] if throughput_mib >= 20.0 else [
                            f"throughput {throughput_mib:.2f} MiB/s < 20 MiB/s"
                        ],
                        "details": {
                            "throughput_mib_per_second": throughput_mib,
                            "budget_mib_per_second": 20.0,
                        },
                    },
                ]
            )
        except Exception as exc:  # noqa: BLE001
            checks.append(
                {
                    "name": "performance_benchmarks",
                    "ok": False,
                    "errors": [f"{type(exc).__name__}: {exc!r}"],
                    "details": {},
                }
            )

    ok = all(bool(check["ok"]) for check in checks)
    report = {
        "tool": "pty-session-handoff-validator",
        "generated_at_unix": time.time(),
        "elapsed_seconds": time.time() - started,
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "slo": {
            "handoff_max_seconds": 2.0,
            "interactive_extra_p99_max_milliseconds": 20.0,
            "throughput_floor_mib_per_second": 20.0,
            "memory": "every output/input/control buffer has explicit byte or count cap",
        },
        "ok": ok,
        "checks": checks,
        "benchmarks": benchmarks,
    }

    if output_path is not None:
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    emit(f"acceptance ok={ok} elapsed={report['elapsed_seconds']:.2f}s")
    return report

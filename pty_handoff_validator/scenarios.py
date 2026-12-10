"""High-level acceptance scenarios using real Linux PTYs."""

from __future__ import annotations

import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any

from .benchmark import CollectingSink, percentile
from .errors import BufferLimitError, LeaseFencedError
from .guest import expected_stream
from .handoff import handoff_in_process
from .limits import Limits
from .pty_core import guest_command
from .sequence import ByteReassembler, ChunkQueue, InputLedger, OutputFrame
from .state import ControlEventLog
from .session import TerminalSession


def _wait_for_length(sink: CollectingSink, length: int, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if len(sink.buffer) >= length:
            return True
        time.sleep(0.01)
    return len(sink.buffer) >= length


def run_output_handoff_scenario(
    *, records: int = 500, record_size: int = 64, rate_seconds: float = 0.0005
) -> dict[str, Any]:
    sink = CollectingSink()
    argv = guest_command(
        mode="stream",
        records=records,
        record_size=record_size,
        rate_seconds=rate_seconds,
    )
    limits = Limits(
        max_pending_output_bytes=8 * 1024 * 1024,
        max_output_chunks=max(4096, records * 2),
    )
    old = TerminalSession.create(
        session_id="output-handoff",
        argv=argv,
        limits=limits,
        publisher=sink,
        raw=True,
    )
    new: TerminalSession | None = None
    errors: list[str] = []
    metrics_dict: dict[str, Any] = {}
    try:
        if not _wait_for_length(sink, 4096, timeout=5):
            errors.append(f"initial output stalled at {len(sink.buffer)}")

        old.resize(30, 100)
        time.sleep(0.05)
        new, metrics = handoff_in_process(
            old,
            new_generation="g-new",
            new_epoch=2,
            publisher=sink,
        )
        metrics_dict = metrics.to_dict()
        expected = expected_stream(records, record_size)
        if not _wait_for_length(sink, len(expected), timeout=15):
            errors.append(
                f"output did not complete: {len(sink.buffer)}/{len(expected)}"
            )
        actual = bytes(sink.buffer)
        exact = actual == expected
        if not exact:
            first_diff = next(
                (index for index, (a, b) in enumerate(zip(actual, expected)) if a != b),
                min(len(actual), len(expected)),
            )
            errors.append(
                f"output mismatch at byte {first_diff}: "
                f"got {len(actual)} expected {len(expected)}"
            )

        fenced = False
        try:
            old.submit_input(b"stale-generation")
        except LeaseFencedError:
            fenced = True
        except Exception as exc:  # noqa: BLE001
            errors.append(f"old owner raised wrong error: {exc!r}")
        if not fenced:
            errors.append("old generation accepted input after handoff")
        if old.terminal.master >= 0:
            errors.append("old master descriptor was not closed")
        if new.state.pty_name != old.state.pty_name:
            errors.append("PTY name changed")
        if new.state.child_pid != old.state.child_pid:
            errors.append("guest PID changed")
        if (new.state.window.rows, new.state.window.cols) != (30, 100):
            errors.append(
                f"window did not persist: {new.state.window}"
            )
        new.resize(40, 120)
        refreshed = new.refresh_terminal_state()
        if (refreshed.window.rows, refreshed.window.cols) != (40, 120):
            errors.append("post-handoff resize failed")
        if metrics.total_seconds > 2.0:
            errors.append(f"handoff too slow: {metrics.total_seconds:.3f}s")
        if new.relay_error is not None:
            errors.append(f"new relay error: {new.relay_error!r}")

        return {
            "name": "output_exact_once_with_replay_dedup",
            "ok": not errors and exact and fenced,
            "errors": errors,
            "expected_bytes": len(expected),
            "received_bytes": len(actual),
            "output_frames": sink.frames,
            "duplicate_bytes_deduped": sink.reassembler.duplicate_bytes,
            "handoff": metrics_dict,
            "pty": new.state.pty_name,
            "child_pid": new.state.child_pid,
            "foreground_pgid": new.state.foreground_pgid,
            "window_after_handoff": new.state.window.to_dict(),
            "memory": new.memory_usage(),
        }
    finally:
        if new is not None:
            new.close_and_kill_guest()
        old.close()


def run_echo_handoff_scenario() -> dict[str, Any]:
    sink = CollectingSink()
    argv = guest_command(mode="echo")
    limits = Limits(
        max_pending_output_bytes=8 * 1024 * 1024,
        max_output_chunks=8192,
    )
    old = TerminalSession.create(
        session_id="echo-handoff",
        argv=argv,
        limits=limits,
        publisher=sink,
        raw=True,
    )
    new: TerminalSession | None = None
    errors: list[str] = []
    write_latencies: list[float] = []
    try:
        if not _wait_for_length(sink, len(b"ECHO_READY\n"), timeout=5):
            errors.append("echo guest did not emit ready marker")

        first_payloads = [
            f"BEFORE-{index:04d}-".encode() + bytes([65 + index % 26]) * 96
            for index in range(24)
        ]
        for payload in first_payloads:
            began = time.perf_counter()
            old.submit_input(payload)
            write_latencies.append(time.perf_counter() - began)
        first_expected = b"ECHO_READY\n" + b"".join(first_payloads)
        if not _wait_for_length(sink, len(first_expected), timeout=10):
            errors.append("pre-handoff echo did not complete")

        new, metrics = handoff_in_process(
            old,
            new_generation="g-new",
            new_epoch=2,
            publisher=sink,
        )
        second_payloads = [
            f"AFTER-{index:04d}-".encode() + bytes([97 + index % 26]) * 128
            for index in range(32)
        ]
        for payload in second_payloads:
            began = time.perf_counter()
            new.submit_input(payload)
            write_latencies.append(time.perf_counter() - began)

        expected = first_expected + b"".join(second_payloads)
        if not _wait_for_length(sink, len(expected), timeout=15):
            errors.append(
                f"post-handoff echo incomplete: {len(sink.buffer)}/{len(expected)}"
            )
        actual = bytes(sink.buffer)
        exact = actual == expected
        if not exact:
            errors.append(
                f"echo byte sequence mismatch: got {len(actual)} expected {len(expected)}"
            )
        try:
            old.submit_input(b"late")
            errors.append("old owner accepted post-handoff input")
        except LeaseFencedError:
            pass
        if metrics.total_seconds > 2.0:
            errors.append("echo scenario handoff exceeded 2 seconds")
        if new.relay_error is not None:
            errors.append(f"new relay error: {new.relay_error!r}")

        return {
            "name": "input_output_bytes_continuous_across_handoff",
            "ok": not errors and exact,
            "errors": errors,
            "input_bytes": len(b"".join(first_payloads + second_payloads)),
            "expected_echo_bytes": len(expected),
            "received_echo_bytes": len(actual),
            "duplicate_bytes_deduped": sink.reassembler.duplicate_bytes,
            "input_submit_p99_milliseconds": percentile(write_latencies, 99) * 1000,
            "input_submit_max_milliseconds": max(write_latencies) * 1000,
            "handoff": metrics.to_dict(),
        }
    finally:
        if new is not None:
            new.close_and_kill_guest()
        old.close()


class AckingOutputCollector:
    """Collects contiguous output and acknowledges every contiguous offset."""

    def __init__(self) -> None:
        self.reassembler = ByteReassembler()
        self.buffer = bytearray()
        self.frames = 0
        self.active_session: TerminalSession | None = None
        self.ack_count = 0

    def __call__(self, frame: OutputFrame) -> None:
        self.frames += 1
        self.buffer.extend(self.reassembler.accept(frame.start, frame.data))
        if self.active_session is not None:
            self.active_session.ack_output(self.reassembler.next_offset)
            self.ack_count += 1


def run_acked_output_handoff_scenario(
    *, records: int = 300, record_size: int = 64, rate_seconds: float = 0.0002
) -> dict[str, Any]:
    collector = AckingOutputCollector()
    argv = guest_command(
        mode="stream",
        records=records,
        record_size=record_size,
        rate_seconds=rate_seconds,
    )
    limits = Limits(
        max_pending_output_bytes=8 * 1024 * 1024,
        max_output_chunks=max(4096, records * 2),
    )
    old = TerminalSession.create(
        session_id="acked-output-handoff",
        argv=argv,
        limits=limits,
        publisher=collector,
        raw=True,
    )
    collector.active_session = old
    new: TerminalSession | None = None
    errors: list[str] = []
    try:
        if not _wait_for_length(collector, 4096, timeout=5):
            errors.append(f"acked output stalled at {len(collector.buffer)}")

        new, metrics = handoff_in_process(
            old,
            new_generation="g-new",
            new_epoch=2,
            publisher=collector,
        )
        collector.active_session = new
        expected = expected_stream(records, record_size)
        if not _wait_for_length(collector, len(expected), timeout=15):
            errors.append(
                f"acked output incomplete: {len(collector.buffer)}/{len(expected)}"
            )
        exact = bytes(collector.buffer) == expected
        if not exact:
            errors.append("acked output byte sequence mismatch")
        if metrics.unacked_bytes_at_freeze != 0:
            errors.append(
                f"confirmed output remained queued at freeze: "
                f"{metrics.unacked_bytes_at_freeze} bytes"
            )
        if collector.reassembler.duplicate_bytes != 0:
            errors.append(
                f"acknowledged output was replayed: "
                f"{collector.reassembler.duplicate_bytes} duplicate bytes"
            )
        if new.output_queue.byte_count != 0:
            errors.append("new session did not prune acknowledged output")
        if metrics.total_seconds > 2.0:
            errors.append("acked handoff exceeded 2 seconds")

        return {
            "name": "acknowledged_output_is_not_replayed",
            "ok": not errors and exact,
            "errors": errors,
            "expected_bytes": len(expected),
            "received_bytes": len(collector.buffer),
            "ack_count": collector.ack_count,
            "unacked_bytes_at_freeze": metrics.unacked_bytes_at_freeze,
            "duplicate_bytes": collector.reassembler.duplicate_bytes,
            "handoff": metrics.to_dict(),
        }
    finally:
        if new is not None:
            new.close_and_kill_guest()
        old.close()


def _read_jsonl(path: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    if not os.path.exists(path):
        return events
    with open(path, "r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return events


def run_control_signal_scenario() -> dict[str, Any]:
    temporary = tempfile.TemporaryDirectory(prefix="pty-control-")
    event_path = os.path.join(temporary.name, "guest-events.jsonl")
    argv = [
        os.sys.executable,
        str(Path(__file__).with_name("guest.py")),
        "--mode",
        "control",
        "--event-file",
        event_path,
    ]
    sink = CollectingSink()
    old = TerminalSession.create(
        session_id="control-handoff",
        argv=argv,
        limits=Limits(),
        publisher=sink,
        raw=False,
        rows=24,
        cols=80,
    )
    new: TerminalSession | None = None
    errors: list[str] = []
    try:
        deadline = time.monotonic() + 5
        while not os.path.exists(event_path) and time.monotonic() < deadline:
            time.sleep(0.02)
        time.sleep(0.2)
        events = _read_jsonl(event_path)
        if not any(event.get("kind") == "control_ready" for event in events):
            errors.append("control guest did not become ready")

        before_sizes = [(30, 100), (40, 120), (35, 110)]
        for rows, cols in before_sizes:
            old.resize(rows, cols)
            time.sleep(0.12)
        old.submit_input(b"\x03")
        time.sleep(0.3)

        new, metrics = handoff_in_process(
            old,
            new_generation="g-new",
            new_epoch=2,
            publisher=sink,
        )
        after_sizes = [(29, 90), (33, 101)]
        for rows, cols in after_sizes:
            new.resize(rows, cols)
            time.sleep(0.12)
        new.submit_input(b"\x03")
        time.sleep(0.35)

        events = _read_jsonl(event_path)
        counts: dict[str, int] = {}
        windows: list[Any] = []
        for event in events:
            kind = str(event.get("kind", ""))
            counts[kind] = counts.get(kind, 0) + 1
            if kind == "sigwinch":
                windows.append(event.get("window"))

        expected_winch = len(before_sizes) + len(after_sizes)
        winch_count = counts.get("sigwinch", 0)
        int_count = counts.get("sigint", 0)
        hup_count = counts.get("sighup", 0)
        final_state = new.refresh_terminal_state()
        if winch_count < expected_winch - 1:
            errors.append(
                f"only {winch_count} SIGWINCH events for {expected_winch} resizes"
            )
        if int_count < 2:
            errors.append(f"expected SIGINT before/after handoff, got {int_count}")
        if hup_count != 0:
            errors.append(f"unexpected SIGHUP events during handoff: {hup_count}")
        if final_state.foreground_pgid != old.state.child_pid:
            errors.append(
                f"foreground pgid changed: {final_state.foreground_pgid} != {old.state.child_pid}"
            )
        if (final_state.window.rows, final_state.window.cols) != after_sizes[-1]:
            errors.append(f"final window mismatch: {final_state.window}")
        if metrics.total_seconds > 2.0:
            errors.append("control handoff exceeded 2 seconds")
        if new.relay_error is not None:
            errors.append(f"control relay error: {new.relay_error!r}")

        return {
            "name": "window_foreground_and_signals_continue",
            "ok": not errors,
            "errors": errors,
            "event_counts": counts,
            "sigwinch_windows": windows[-10:],
            "expected_resizes": expected_winch,
            "handoff": metrics.to_dict(),
            "child_pid": old.state.child_pid,
            "foreground_pgid": final_state.foreground_pgid,
            "final_window": final_state.window.to_dict(),
        }
    finally:
        if new is not None:
            new.close_and_kill_guest()
        old.close()
        temporary.cleanup()


def run_memory_bound_scenario() -> dict[str, Any]:
    errors: list[str] = []
    limits = Limits(
        max_pending_output_bytes=64 * 1024,
        max_output_chunks=64,
        max_pending_input_bytes=32 * 1024,
        max_control_events=32,
    ).validated()

    queue = ChunkQueue(limits.max_pending_output_bytes, limits.max_output_chunks)
    rejected_output = 0
    for index in range(10_000):
        try:
            queue.add(index * 1024, b"x" * 1024)
        except BufferLimitError:
            rejected_output += 1
    if queue.byte_count > limits.max_pending_output_bytes:
        errors.append("output queue exceeded byte cap")
    if len(queue) > limits.max_output_chunks:
        errors.append("output chunk count exceeded cap")
    if rejected_output == 0:
        errors.append("output buffer limit was never enforced")

    ledger = InputLedger(limits.max_pending_input_bytes)
    input_rejected = False
    try:
        ledger.accept(0, b"y" * (limits.max_pending_input_bytes + 1))
    except BufferLimitError:
        input_rejected = True
    if not input_rejected:
        errors.append("input buffer limit was never enforced")

    log = ControlEventLog(limits.max_control_events)
    for index in range(1000):
        log.record("test", time.monotonic(), index=index)
    if len(log) != limits.max_control_events:
        errors.append("control event log did not stay bounded")

    reassembler = ByteReassembler(max_gap_bytes=64)
    reassembler.accept(0, b"a" * 100)
    gap_rejected = False
    try:
        reassembler.accept(10_000, b"b" * 100)
    except BufferLimitError:
        gap_rejected = True
    if not gap_rejected:
        errors.append("reassembly gap limit was not enforced")

    return {
        "name": "all_buffers_have_real_upper_bounds",
        "ok": not errors,
        "errors": errors,
        "output_queue_bytes": queue.byte_count,
        "output_queue_chunks": len(queue),
        "control_events": len(log),
        "limits": {
            "max_pending_output_bytes": limits.max_pending_output_bytes,
            "max_output_chunks": limits.max_output_chunks,
            "max_pending_input_bytes": limits.max_pending_input_bytes,
            "max_control_events": limits.max_control_events,
        },
    }


def run_foreground_job_handoff_scenario() -> dict[str, Any]:
    """Verify a spawned foreground process group keeps receiving signals."""
    temporary = tempfile.TemporaryDirectory(prefix="pty-foreground-job-")
    event_path = os.path.join(temporary.name, "guest-events.jsonl")
    argv = [
        os.sys.executable,
        str(Path(__file__).with_name("guest.py")),
        "--mode",
        "control",
        "--event-file",
        event_path,
        "--job-child",
    ]
    sink = CollectingSink()
    old = TerminalSession.create(
        session_id="foreground-job-handoff",
        argv=argv,
        limits=Limits(),
        publisher=sink,
        raw=False,
        rows=24,
        cols=80,
    )
    new: TerminalSession | None = None
    errors: list[str] = []
    try:
        child_pid = 0
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            for event in _read_jsonl(event_path):
                if event.get("kind") == "foreground_child":
                    child_pid = int(event["pid"])
            if child_pid:
                break
            time.sleep(0.02)
        if not child_pid:
            errors.append("foreground child was not created")

        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            state = old.refresh_terminal_state()
            if state.foreground_pgid == child_pid:
                break
            time.sleep(0.02)
        if old.state.foreground_pgid != child_pid:
            errors.append(
                f"old foreground pgid {old.state.foreground_pgid} != child {child_pid}"
            )

        before_sizes = [(31, 97), (43, 129), (36, 112)]
        for rows, cols in before_sizes:
            old.resize(rows, cols)
            time.sleep(0.16)
        old.submit_input(b"\x03")
        time.sleep(0.4)

        new, metrics = handoff_in_process(
            old,
            new_generation="g-new",
            new_epoch=2,
            publisher=sink,
        )
        new_state = new.refresh_terminal_state()
        if new_state.foreground_pgid != child_pid:
            errors.append(
                f"post-handoff foreground pgid {new_state.foreground_pgid} != child {child_pid}"
            )
        if new.state.child_pid != old.state.child_pid:
            errors.append("guest parent PID changed across handoff")

        after_sizes = [(28, 91), (34, 103)]
        for rows, cols in after_sizes:
            new.resize(rows, cols)
            time.sleep(0.16)
        new.submit_input(b"\x03")
        time.sleep(0.45)

        events = _read_jsonl(event_path)
        counts: dict[str, int] = {}
        for event in events:
            kind = str(event.get("kind", ""))
            counts[kind] = counts.get(kind, 0) + 1

        expected_resizes = len(before_sizes) + len(after_sizes)
        child_winch = counts.get("child_sigwinch", 0)
        child_int = counts.get("child_sigint", 0)
        hup = counts.get("child_sighup", 0) + counts.get("sighup", 0)
        if child_winch < expected_resizes - 1:
            errors.append(
                f"foreground child saw {child_winch} SIGWINCH for {expected_resizes} resizes"
            )
        if child_int < 2:
            errors.append(f"foreground child saw {child_int} SIGINT events")
        if hup != 0:
            errors.append(f"foreground group received unexpected SIGHUP: {hup}")
        if metrics.total_seconds > 2.0:
            errors.append("foreground-job handoff exceeded 2 seconds")
        if new.relay_error is not None:
            errors.append(f"new relay error: {new.relay_error!r}")

        return {
            "name": "foreground_process_group_signals_survive_handoff",
            "ok": not errors,
            "errors": errors,
            "event_counts": counts,
            "foreground_child_pid": child_pid,
            "guest_parent_pid": old.state.child_pid,
            "post_handoff_pgid": new_state.foreground_pgid,
            "expected_resizes": expected_resizes,
            "handoff": metrics.to_dict(),
        }
    finally:
        if new is not None:
            new.close_and_kill_guest()
        old.close()
        temporary.cleanup()


def run_latency_bound_check(samples_ms: list[float]) -> dict[str, Any]:
    p99 = percentile(samples_ms, 99)
    return {
        "name": "interactive_p99_within_20ms",
        "ok": p99 <= 20.0,
        "p99_milliseconds": p99,
        "budget_milliseconds": 20.0,
        "samples": len(samples_ms),
    }

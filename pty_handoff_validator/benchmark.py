"""Deterministic and real-PTY performance measurements."""

from __future__ import annotations

import time
from typing import Callable

from .handoff import handoff_in_process
from .limits import Limits
from .pty_core import guest_command
from .sequence import ByteReassembler
from .session import TerminalSession


def percentile(values: list[float], percent: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = int(round((percent / 100.0) * (len(ordered) - 1)))
    return ordered[max(0, min(len(ordered) - 1, index))]


class CollectingSink:
    def __init__(self, max_gap_bytes: int = 64 * 1024 * 1024):
        self.reassembler = ByteReassembler(max_gap_bytes=max_gap_bytes)
        self.buffer = bytearray()
        self.frames = 0

    def __call__(self, frame) -> None:
        self.frames += 1
        self.buffer.extend(self.reassembler.accept(frame.start, frame.data))


def benchmark_sequence_pipeline(frames: int = 20_000, chunk_size: int = 1024) -> dict:
    reassembler = ByteReassembler(max_gap_bytes=64 * 1024 * 1024)
    sink = bytearray()
    chunk = b"x" * chunk_size
    latencies_ns: list[int] = []
    started = time.perf_counter()
    for index in range(frames):
        begin = time.perf_counter_ns()
        sink.extend(reassembler.accept(index * chunk_size, chunk))
        latencies_ns.append(time.perf_counter_ns() - begin)
    elapsed = time.perf_counter() - started
    bytes_total = frames * chunk_size
    return {
        "frames": frames,
        "bytes": bytes_total,
        "elapsed_seconds": elapsed,
        "throughput_mib_per_second": bytes_total / elapsed / (1024 * 1024),
        "accept_p99_microseconds": percentile([x / 1000 for x in latencies_ns], 99),
        "accept_max_microseconds": max(latencies_ns) / 1000,
        "duplicate_bytes": reassembler.duplicate_bytes,
    }


def benchmark_handoff_latency(iterations: int = 15) -> dict:
    samples: list[float] = []
    for index in range(iterations):
        old = TerminalSession.create(
            session_id=f"handoff-bench-{index}",
            argv=["/bin/sleep", "30"],
            limits=Limits(),
            publisher=lambda _frame: None,
            generation=f"g-old-{index}",
            raw=True,
        )
        try:
            new, metrics = handoff_in_process(
                old,
                new_generation=f"g-new-{index}",
                new_epoch=2,
                publisher=lambda _frame: None,
            )
            samples.append(metrics.total_seconds)
            new.close_and_kill_guest()
        finally:
            old.close()
    return {
        "iterations": iterations,
        "p50_milliseconds": percentile(samples, 50) * 1000,
        "p99_milliseconds": percentile(samples, 99) * 1000,
        "max_milliseconds": max(samples) * 1000 if samples else 0.0,
        "all_under_2_seconds": all(value < 2.0 for value in samples),
    }


def benchmark_input_latency(chunks: int = 300) -> dict:
    sink = CollectingSink()
    argv = guest_command(mode="echo")
    session = TerminalSession.create(
        session_id="input-latency",
        argv=argv,
        limits=Limits(max_pending_output_bytes=8 * 1024 * 1024, max_output_chunks=8192),
        publisher=sink,
        raw=True,
    )
    try:
        deadline = time.monotonic() + 5
        while b"ECHO_READY\n" not in bytes(sink.buffer) and time.monotonic() < deadline:
            time.sleep(0.01)
        if b"ECHO_READY\n" not in bytes(sink.buffer):
            raise RuntimeError("echo guest did not become ready")

        payloads: list[bytes] = []
        write_latencies: list[float] = []
        for index in range(chunks):
            payload = f"LAT-{index:04d}-".encode("ascii") + b"q" * 64
            payloads.append(payload)
            began = time.perf_counter()
            session.submit_input(payload)
            write_latencies.append(time.perf_counter() - began)

        expected = b"ECHO_READY\n" + b"".join(payloads)
        deadline = time.monotonic() + 10
        while len(sink.buffer) < len(expected) and time.monotonic() < deadline:
            if session.relay_error is not None:
                raise RuntimeError(f"relay failed: {session.relay_error!r}")
            time.sleep(0.01)
        actual = bytes(sink.buffer)
        if actual != expected:
            raise RuntimeError(
                f"echo mismatch: got {len(actual)} bytes, expected {len(expected)}"
            )
        return {
            "chunks": chunks,
            "bytes": len(b"".join(payloads)),
            "submit_p50_milliseconds": percentile(write_latencies, 50) * 1000,
            "submit_p99_milliseconds": percentile(write_latencies, 99) * 1000,
            "submit_max_milliseconds": max(write_latencies) * 1000,
            "echo_exact": True,
        }
    finally:
        session.close_and_kill_guest()


def benchmark_pty_throughput(records: int = 8_000, record_size: int = 1024) -> dict:
    from .guest import expected_stream

    sink = CollectingSink()
    argv = guest_command(
        mode="stream",
        records=records,
        record_size=record_size,
        rate_seconds=0.0,
    )
    limits = Limits(
        max_pending_output_bytes=16 * 1024 * 1024,
        max_output_chunks=records + 16,
    )
    session = TerminalSession.create(
        session_id="throughput",
        argv=argv,
        limits=limits,
        publisher=sink,
        raw=True,
    )
    expected = expected_stream(records, record_size)
    started = time.perf_counter()
    try:
        deadline = time.monotonic() + 20
        while len(sink.buffer) < len(expected) and time.monotonic() < deadline:
            if session.relay_error is not None:
                raise RuntimeError(f"relay failed: {session.relay_error!r}")
            time.sleep(0.01)
        elapsed = time.perf_counter() - started
        actual = bytes(sink.buffer)
        if actual != expected:
            raise RuntimeError(
                f"throughput stream mismatch: {len(actual)} != {len(expected)}"
            )
        usage = session.memory_usage()
        return {
            "records": records,
            "record_size": record_size,
            "bytes": len(expected),
            "elapsed_seconds": elapsed,
            "throughput_mib_per_second": len(expected) / elapsed / (1024 * 1024),
            "frames": sink.frames,
            "duplicate_bytes": sink.reassembler.duplicate_bytes,
            "memory": usage,
        }
    finally:
        session.close_and_kill_guest()


def run_all_benchmarks(progress: Callable[[str], None] | None = None) -> dict:
    def emit(name: str, value: dict) -> None:
        if progress:
            progress(f"{name}: {value}")

    sequence = benchmark_sequence_pipeline()
    emit("sequence", sequence)
    handoff = benchmark_handoff_latency()
    emit("handoff", handoff)
    input_latency = benchmark_input_latency()
    emit("input_latency", input_latency)
    throughput = benchmark_pty_throughput()
    emit("throughput", throughput)
    return {
        "sequence_pipeline": sequence,
        "handoff_latency": handoff,
        "input_latency": input_latency,
        "pty_throughput": throughput,
    }

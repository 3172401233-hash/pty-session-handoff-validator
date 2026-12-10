"""Multi-process acceptance lab for real PTY descriptor handoff."""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import base64
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .framing import listen_unix, recv_frame, send_frame
from .guest import expected_stream
from .sequence import ByteReassembler

REPO_ROOT = Path(__file__).resolve().parent.parent


class BrokerChannel:
    def __init__(self, conn: socket.socket):
        self.conn = conn
        self.send_lock = threading.Lock()
        self.role = ""
        self.hello = threading.Event()
        self.ready = threading.Event()
        self.ready_message: dict[str, Any] = {}

    def send(self, message: dict[str, Any]) -> None:
        with self.send_lock:
            send_frame(self.conn, message)


class ProcessBroker:
    def __init__(self, path: str, max_frame_bytes: int = 8 * 1024 * 1024):
        self.path = path
        self.max_frame_bytes = max_frame_bytes
        self.server = listen_unix(path)
        self.server.settimeout(0.2)
        self.stop_event = threading.Event()
        self.channels: dict[str, BrokerChannel] = {}
        self._channels_lock = threading.Lock()
        self.reassembler = ByteReassembler()
        self.collected = bytearray()
        self._collect_lock = threading.Lock()
        self.output_frames = 0
        self.output_bytes = 0
        self.logs: list[dict[str, Any]] = []
        self.old_handoff_done = threading.Event()
        self.old_handoff_message: dict[str, Any] = {}
        self.new_active = threading.Event()
        self.new_active_message: dict[str, Any] = {}
        self.errors: list[str] = []
        self._thread = threading.Thread(target=self._accept_loop, name="lab-broker", daemon=True)

    def start(self) -> "ProcessBroker":
        self._thread.start()
        return self

    def close(self) -> None:
        self.stop_event.set()
        try:
            self.server.close()
        except OSError:
            pass
        with self._channels_lock:
            for channel in self.channels.values():
                try:
                    channel.conn.close()
                except OSError:
                    pass

    def send_to(self, role: str, message: dict[str, Any]) -> None:
        with self._channels_lock:
            channel = self.channels.get(role)
        if channel is None:
            raise KeyError(f"no broker channel for {role}")
        channel.send(message)

    def wait_for_hello(self, role: str, timeout: float = 8.0) -> BrokerChannel:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._channels_lock:
                channel = self.channels.get(role)
            if channel is not None and channel.hello.is_set():
                return channel
            time.sleep(0.01)
        raise TimeoutError(f"timed out waiting for {role} hello")

    def _accept_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                conn, _ = self.server.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            thread = threading.Thread(
                target=self._handle_worker,
                args=(conn,),
                name="broker-worker-reader",
                daemon=True,
            )
            thread.start()

    def _handle_worker(self, conn: socket.socket) -> None:
        channel = BrokerChannel(conn)
        try:
            while not self.stop_event.is_set():
                try:
                    message, _ = recv_frame(conn, self.max_frame_bytes)
                except (OSError, ConnectionError):
                    return
                self._dispatch(channel, message)
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _dispatch(self, channel: BrokerChannel, message: dict[str, Any]) -> None:
        kind = message.get("type")
        if kind == "hello":
            channel.role = str(message.get("role", ""))
            with self._channels_lock:
                self.channels[channel.role] = channel
            channel.hello.set()
        elif kind == "ready":
            channel.ready_message = message
            channel.ready.set()
        elif kind == "output":
            import base64

            data = base64.b64decode(message["data_b64"])
            with self._collect_lock:
                self.output_frames += 1
                self.output_bytes += len(data)
                contiguous = self.reassembler.accept(int(message["start"]), data)
                self.collected.extend(contiguous)
        elif kind in ("log", "worker-log"):
            self.logs.append(message)
        elif kind == "handoff-result":
            self.old_handoff_message = message
            self.old_handoff_done.set()
            if not message.get("ok"):
                self.errors.append(f"old handoff failed: {message.get('error')}")
        elif kind == "handoff-activated":
            self.new_active_message = message
            self.new_active.set()
            if not message.get("ok"):
                self.errors.append(f"new handoff failed: {message.get('error')}")
        elif kind in ("worker-error", "command-error", "worker-fatal"):
            self.errors.append(f"{kind}: {message.get('error')}")

    def collected_length(self) -> int:
        with self._collect_lock:
            return len(self.collected)

    def collected_bytes(self) -> bytes:
        with self._collect_lock:
            return bytes(self.collected)


@dataclass
class ProcessLabResult:
    ok: bool
    expected_length: int
    collected_length: int
    exact_match: bool
    handoff_seconds: float | None
    handoff_metrics: dict[str, Any] = field(default_factory=dict)
    output_frames: int = 0
    output_bytes: int = 0
    duplicate_bytes: int = 0
    old_pty: str = ""
    new_pty: str = ""
    old_child_pid: int = 0
    new_child_pid: int = 0
    old_fg_pgrp: int = 0
    new_fg_pgrp: int = 0
    errors: list[str] = field(default_factory=list)
    worker_logs: dict[str, str] = field(default_factory=dict)
    workdir: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "expected_length": self.expected_length,
            "collected_length": self.collected_length,
            "exact_match": self.exact_match,
            "handoff_seconds": self.handoff_seconds,
            "handoff_metrics": self.handoff_metrics,
            "output_frames": self.output_frames,
            "output_bytes": self.output_bytes,
            "duplicate_bytes": self.duplicate_bytes,
            "terminal_continuity": {
                "old_pty": self.old_pty,
                "new_pty": self.new_pty,
                "old_child_pid": self.old_child_pid,
                "new_child_pid": self.new_child_pid,
                "old_fg_pgrp": self.old_fg_pgrp,
                "new_fg_pgrp": self.new_fg_pgrp,
            },
            "errors": self.errors,
            "worker_logs": self.worker_logs,
            "workdir": self.workdir,
        }


def _start_worker(
    role: str,
    *,
    workdir: Path,
    broker_path: str,
    handoff_path: str,
    token: str,
    records: int,
    record_size: int,
    rate_seconds: float,
    event_file: str,
    log_path: Path,
) -> subprocess.Popen:
    command = [
        sys.executable,
        "-m",
        "pty_handoff_validator.lab_worker",
        "--broker",
        broker_path,
        "--role",
        role,
        "--session",
        "process-demo",
        "--token",
        token,
        "--records",
        str(records),
        "--record-size",
        str(record_size),
        "--rate-seconds",
        str(rate_seconds),
        "--event-file",
        event_file,
    ]
    if role == "new":
        command.extend(["--handoff-listen", handoff_path])
    log_handle = log_path.open("wb")
    process = subprocess.Popen(
        command,
        cwd=str(REPO_ROOT),
        stdin=subprocess.DEVNULL,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        env=os.environ.copy(),
        close_fds=True,
    )
    process._log_handle = log_handle  # type: ignore[attr-defined]
    return process


def run_process_lab(
    *,
    records: int = 1000,
    record_size: int = 64,
    rate_seconds: float = 0.0008,
    timeout_seconds: float = 20.0,
    keep_workdir: bool = False,
) -> ProcessLabResult:
    workdir = Path(tempfile.mkdtemp(prefix="pty-handoff-process-"))
    broker_path = str(workdir / "broker.sock")
    new_handoff_path = str(workdir / "new-handoff.sock")
    old_log = workdir / "old-worker.log"
    new_log = workdir / "new-worker.log"
    event_file = str(workdir / "guest-events.jsonl")
    token = os.urandom(16).hex()
    broker = ProcessBroker(broker_path).start()
    old_process: subprocess.Popen | None = None
    new_process: subprocess.Popen | None = None
    errors: list[str] = []
    handoff_seconds: float | None = None
    handoff_metrics: dict[str, Any] = {}
    old_state: dict[str, Any] = {}
    new_state: dict[str, Any] = {}

    try:
        old_process = _start_worker(
            "old",
            workdir=workdir,
            broker_path=broker_path,
            handoff_path=new_handoff_path,
            token=token,
            records=records,
            record_size=record_size,
            rate_seconds=rate_seconds,
            event_file=event_file,
            log_path=old_log,
        )
        new_process = _start_worker(
            "new",
            workdir=workdir,
            broker_path=broker_path,
            handoff_path=new_handoff_path,
            token=token,
            records=records,
            record_size=record_size,
            rate_seconds=rate_seconds,
            event_file=event_file,
            log_path=new_log,
        )

        old_channel = broker.wait_for_hello("old")
        new_channel = broker.wait_for_hello("new")
        if not old_channel.ready.wait(timeout=8.0):
            errors.append("old worker did not become ready")
        if not new_channel.ready.wait(timeout=8.0):
            errors.append("new worker did not become ready")
        old_state = old_channel.ready_message.get("state") or {}

        target_bytes = min(record_size * 24, record_size * records)
        deadline = time.monotonic() + 8.0
        while broker.collected_length() < target_bytes and time.monotonic() < deadline:
            if old_process.poll() is not None:
                errors.append(f"old worker exited early with {old_process.returncode}")
                break
            time.sleep(0.02)

        # A small amount of input is routed before and after the switch.  The
        # stream guest does not consume stdin, so keep these frames tiny; the
        # echo scenario in unit tests proves input byte continuity.
        try:
            broker.send_to("old", {
                "type": "input",
                "data_b64": base64.b64encode(b"pre-handoff\n").decode("ascii"),
            })
        except Exception as exc:  # noqa: BLE001
            errors.append(f"pre-handoff input send failed: {exc!r}")

        started = time.monotonic()
        broker.send_to(
            "old",
            {
                "type": "handoff",
                "target_path": new_handoff_path,
                "token": token,
                "new_generation": "g-new",
                "new_epoch": 2,
            },
        )
        if not broker.old_handoff_done.wait(timeout=3.0):
            errors.append("old handoff result timed out")
        if not broker.new_active.wait(timeout=3.0):
            errors.append("new worker did not activate")
        handoff_seconds = time.monotonic() - started
        handoff_metrics = broker.old_handoff_message.get("metrics", {}) or {}
        new_state = broker.new_active_message.get("state") or {}
        errors.extend(broker.errors)

        try:
            broker.send_to("new", {
                "type": "input",
                "data_b64": base64.b64encode(b"post-handoff\n").decode("ascii"),
            })
            broker.send_to("new", {"type": "resize", "rows": 37, "cols": 118})
        except Exception as exc:  # noqa: BLE001
            errors.append(f"post-handoff control send failed: {exc!r}")

        expected = expected_stream(records, record_size)
        deadline = time.monotonic() + timeout_seconds
        while broker.collected_length() < len(expected) and time.monotonic() < deadline:
            if new_process.poll() is not None and not broker.new_active.is_set():
                errors.append(f"new worker exited early with {new_process.returncode}")
                break
            time.sleep(0.05)

        collected = broker.collected_bytes()
        exact_match = collected == expected
        if not exact_match and len(collected) > len(expected):
            errors.append(
                f"collected stream is longer than expected: {len(collected)} > {len(expected)}"
            )

        for role, process in (("old", old_process), ("new", new_process)):
            try:
                broker.send_to(role, {"type": "shutdown"})
            except Exception:
                pass
        for process in (old_process, new_process):
            if process is not None:
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.terminate()
                    try:
                        process.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        process.kill()

        old_log_text = old_log.read_text(errors="replace") if old_log.exists() else ""
        new_log_text = new_log.read_text(errors="replace") if new_log.exists() else ""
        for process in (old_process, new_process):
            log_handle = getattr(process, "_log_handle", None)
            if log_handle is not None:
                try:
                    log_handle.close()
                except OSError:
                    pass
        for label, text in (("old", old_log_text), ("new", new_log_text)):
            if "Traceback" in text or "worker fatal" in text:
                errors.append(f"{label} worker log contains traceback")

        continuity = (
            old_state.get("pty_name") == new_state.get("pty_name")
            and old_state.get("child_pid") == new_state.get("child_pid")
            and old_state.get("session_pid") == new_state.get("session_pid")
            and bool(new_state)
        )
        if not continuity:
            errors.append("PTY/session identity did not remain continuous")
        if handoff_metrics.get("total_seconds", handoff_seconds or 99) > 2.0:
            errors.append("cross-process handoff exceeded 2 seconds")

        ok = not errors and exact_match and continuity and broker.new_active.is_set()
        return ProcessLabResult(
            ok=ok,
            expected_length=len(expected),
            collected_length=len(collected),
            exact_match=exact_match,
            handoff_seconds=handoff_seconds,
            handoff_metrics=handoff_metrics,
            output_frames=broker.output_frames,
            output_bytes=broker.output_bytes,
            duplicate_bytes=broker.reassembler.duplicate_bytes,
            old_pty=str(old_state.get("pty_name", "")),
            new_pty=str(new_state.get("pty_name", "")),
            old_child_pid=int(old_state.get("child_pid", 0) or 0),
            new_child_pid=int(new_state.get("child_pid", 0) or 0),
            old_fg_pgrp=int(old_state.get("foreground_pgid", 0) or 0),
            new_fg_pgrp=int(new_state.get("foreground_pgid", 0) or 0),
            errors=errors,
            worker_logs={"old": old_log_text[-12000:], "new": new_log_text[-12000:]},
            workdir=str(workdir),
        )
    finally:
        broker.close()
        for process in (old_process, new_process):
            if process is not None and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
        if not keep_workdir:
            shutil.rmtree(workdir, ignore_errors=True)

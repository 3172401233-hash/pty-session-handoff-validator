"""Deterministic guest process used by real-PTY acceptance scenarios."""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import signal
import struct
import sys
import termios
import time


PATTERN = b"0123456789ABCDEF"


def record_for(index: int, record_size: int) -> bytes:
    prefix = f"R{index:010d}|".encode("ascii")
    newline = b"\n"
    body_size = max(0, record_size - len(prefix) - len(newline))
    body = (PATTERN * ((body_size // len(PATTERN)) + 1))[:body_size]
    return prefix + body + newline


def expected_stream(records: int, record_size: int) -> bytes:
    return b"".join(record_for(i, record_size) for i in range(records))


def _write_stdout(data: bytes, *, flush: bool = True) -> None:
    view = sys.stdout.buffer
    view.write(data)
    if flush:
        view.flush()


def _emit_event(event_fd: int | None, kind: str, **details: object) -> None:
    if event_fd is None:
        return
    payload = {
        "time": time.time(),
        "pid": os.getpid(),
        "kind": kind,
        **details,
    }
    line = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode() + b"\n"
    os.write(event_fd, line)


def run_stream(args: argparse.Namespace, event_fd: int | None) -> int:
    _emit_event(event_fd, "guest_start", mode="stream", records=args.records)
    for index in range(args.records):
        _write_stdout(
            record_for(index, args.record_size),
            flush=bool(args.rate_seconds),
        )
        if args.rate_seconds:
            time.sleep(args.rate_seconds)
    sys.stdout.buffer.flush()
    _emit_event(event_fd, "guest_done", records=args.records)
    return 0


def run_echo(args: argparse.Namespace, event_fd: int | None) -> int:
    _emit_event(event_fd, "guest_start", mode="echo")
    _write_stdout(b"ECHO_READY\n")
    while True:
        try:
            data = os.read(0, 65536)
        except OSError as exc:
            _emit_event(event_fd, "echo_read_error", error=repr(exc))
            return 0
        if not data:
            _emit_event(event_fd, "echo_eof")
            return 0
        _emit_event(event_fd, "echo_input", length=len(data), sha256=__import__("hashlib").sha256(data).hexdigest())
        _write_stdout(data)


def run_control(args: argparse.Namespace, event_fd: int | None) -> int:
    window = struct.unpack(
        "HHHH", fcntl.ioctl(0, termios.TIOCGWINSZ, b"\0" * 8)
    )
    _write_stdout(f"CONTROL_READY pid={os.getpid()} rows={window[0]} cols={window[1]}\n".encode())
    _emit_event(event_fd, "control_ready", pid=os.getpid(), window=list(window))

    child_pid = -1
    if args.job_child:
        child_pid = os.fork()
        if child_pid == 0:
            os.setpgid(0, 0)
            _run_foreground_job_child(event_fd)
            os._exit(0)
        try:
            os.setpgid(child_pid, child_pid)
            fcntl.ioctl(
                0, termios.TIOCSPGRP, struct.pack("i", child_pid)
            )
        except OSError as exc:
            _emit_event(event_fd, "foreground_set_error", error=repr(exc))
        marker = (
            f"FG_SET child={child_pid} parent_pgid={os.getpgrp()}\n"
        ).encode("ascii")
        try:
            os.write(1, marker)
        except OSError:
            pass
        _emit_event(
            event_fd,
            "foreground_child",
            pid=child_pid,
            parent_pgid=os.getpgrp(),
        )

    stopping = False

    def handle_winch(signum: int, frame: object) -> None:
        try:
            raw = fcntl.ioctl(0, termios.TIOCGWINSZ, b"\0" * 8)
            size = list(struct.unpack("HHHH", raw[:8]))
        except OSError as exc:
            size = {"error": repr(exc)}
        _emit_event(event_fd, "sigwinch", window=size)

    def handle_int(signum: int, frame: object) -> None:
        _emit_event(event_fd, "sigint")

    def handle_hup(signum: int, frame: object) -> None:
        _emit_event(event_fd, "sighup")

    def handle_term(signum: int, frame: object) -> None:
        nonlocal stopping
        if stopping:
            return
        stopping = True
        _emit_event(event_fd, "sigterm")
        if child_pid > 0:
            try:
                os.kill(child_pid, signal.SIGTERM)
            except ProcessLookupError:
                pass

    signal.signal(signal.SIGWINCH, handle_winch)
    signal.signal(signal.SIGINT, handle_int)
    signal.signal(signal.SIGHUP, handle_hup)
    signal.signal(signal.SIGTERM, handle_term)

    while not stopping:
        signal.pause()

    if child_pid > 0:
        try:
            os.waitpid(child_pid, 0)
        except ChildProcessError:
            pass
    _emit_event(event_fd, "control_exit")
    return 0


def _run_foreground_job_child(event_fd: int | None) -> None:
    os.setpgid(0, 0)

    def child_winch(signum: int, frame: object) -> None:
        try:
            raw = fcntl.ioctl(0, termios.TIOCGWINSZ, b"\0" * 8)
            window = list(struct.unpack("HHHH", raw[:8]))
        except OSError as exc:
            window = {"error": repr(exc)}
        _emit_event(
            event_fd,
            "child_sigwinch",
            pid=os.getpid(),
            pgrp=os.getpgrp(),
            window=window,
        )
        try:
            os.write(
                1,
                (
                    f"GUEST_WINCH rows={window[0]} cols={window[1]} "
                    f"pid={os.getpid()} pgid={os.getpgrp()}\n"
                ).encode("ascii"),
            )
        except (OSError, IndexError, TypeError):
            pass

    def child_int(signum: int, frame: object) -> None:
        _emit_event(
            event_fd,
            "child_sigint",
            pid=os.getpid(),
            pgrp=os.getpgrp(),
        )
        try:
            os.write(
                1,
                f"GUEST_SIGNAL sig=2 pid={os.getpid()} pgid={os.getpgrp()}\n".encode("ascii"),
            )
        except OSError:
            pass

    def child_hup(signum: int, frame: object) -> None:
        _emit_event(
            event_fd,
            "child_sighup",
            pid=os.getpid(),
            pgrp=os.getpgrp(),
        )

    signal.signal(signal.SIGWINCH, child_winch)
    signal.signal(signal.SIGINT, child_int)
    signal.signal(signal.SIGHUP, child_hup)
    _emit_event(
        event_fd,
        "child_ready",
        pid=os.getpid(),
        pgrp=os.getpgrp(),
    )
    try:
        os.write(
            1,
            f"CHILD_READY pid={os.getpid()} pgrp={os.getpgrp()}\n".encode("ascii"),
        )
    except OSError:
        pass
    while True:
        signal.pause()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="PTY handoff deterministic guest")
    parser.add_argument("--mode", choices=["stream", "echo", "control"], default="stream")
    parser.add_argument("--records", type=int, default=1000)
    parser.add_argument("--record-size", type=int, default=64)
    parser.add_argument("--rate-seconds", type=float, default=0.0)
    parser.add_argument("--event-file", default="")
    parser.add_argument("--job-child", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.record_size < 32:
        raise SystemExit("record-size must be at least 32")
    event_fd = None
    if args.event_file:
        event_fd = os.open(
            args.event_file,
            os.O_WRONLY | os.O_CREAT | os.O_APPEND,
            0o600,
        )
    try:
        if args.mode == "stream":
            return run_stream(args, event_fd)
        if args.mode == "echo":
            return run_echo(args, event_fd)
        return run_control(args, event_fd)
    finally:
        if event_fd is not None:
            os.close(event_fd)


if __name__ == "__main__":
    raise SystemExit(main())

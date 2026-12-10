"""Small Linux PTY wrapper and controlled guest-process spawner."""

from __future__ import annotations

import errno
import fcntl
import os
import pty
import struct
import termios
import time
import tty
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

from .errors import PtyStateError
from .state import WindowSize


def configure_raw(fd: int) -> None:
    tty.setraw(fd, when=termios.TCSANOW)


@dataclass(slots=True)
class PtyTerminal:
    master: int
    slave: int
    name: str

    @classmethod
    def open(
        cls,
        rows: int = 24,
        cols: int = 80,
        *,
        raw: bool = False,
    ) -> "PtyTerminal":
        master, slave = pty.openpty()
        name = os.ptsname(master)
        terminal = cls(master=master, slave=slave, name=name)
        try:
            terminal.set_window(WindowSize(rows=rows, cols=cols))
            if raw:
                configure_raw(slave)
        except BaseException:
            terminal.close()
            raise
        os.set_blocking(master, False)
        return terminal

    def set_window(self, size: WindowSize) -> None:
        fcntl.ioctl(self.master, termios.TIOCSWINSZ, size.ioctl_bytes())

    def get_window(self) -> WindowSize:
        raw = fcntl.ioctl(self.master, termios.TIOCGWINSZ, b"\0" * 8)
        return WindowSize.from_ioctl(raw)

    def foreground_pgrp(self) -> int:
        raw = fcntl.ioctl(
            self.master, termios.TIOCGPGRP, struct.pack("i", 0)
        )
        return struct.unpack("i", raw[:4])[0]

    def set_foreground_pgrp(self, pgid: int) -> None:
        fcntl.ioctl(
            self.master, termios.TIOCSPGRP, struct.pack("i", int(pgid))
        )

    def write(self, data: bytes) -> int:
        return os.write(self.master, data)

    def read(self, size: int = 65536) -> bytes:
        return os.read(self.master, size)

    def close_master(self) -> None:
        if self.master >= 0:
            os.close(self.master)
            self.master = -1

    def close_slave(self) -> None:
        if self.slave >= 0:
            os.close(self.slave)
            self.slave = -1

    def close(self) -> None:
        self.close_master()
        self.close_slave()


def guest_command(
    *,
    mode: str = "stream",
    records: int = 1000,
    record_size: int = 64,
    event_file: str | None = None,
    rate_seconds: float = 0.0,
) -> list[str]:
    guest_path = Path(__file__).with_name("guest.py")
    command = [
        os.sys.executable,
        str(guest_path),
        "--mode",
        mode,
        "--records",
        str(records),
        "--record-size",
        str(record_size),
        "--rate-seconds",
        str(rate_seconds),
    ]
    if event_file:
        command.extend(["--event-file", event_file])
    return command


def spawn_controlling_guest(
    terminal: PtyTerminal,
    argv: Sequence[str],
    *,
    env: dict[str, str] | None = None,
) -> int:
    """Fork/exec a guest in a new session with the PTY as controlling tty."""
    if terminal.slave < 0:
        raise PtyStateError("cannot spawn guest without a slave descriptor")

    pid = os.fork()
    if pid == 0:
        try:
            os.setsid()
            fcntl.ioctl(terminal.slave, termios.TIOCSCTTY, 0)
            if terminal.slave != 0:
                os.dup2(terminal.slave, 0)
            if terminal.slave != 1:
                os.dup2(terminal.slave, 1)
            if terminal.slave != 2:
                os.dup2(terminal.slave, 2)
            if terminal.master > 2:
                os.close(terminal.master)
            if terminal.slave > 2:
                os.close(terminal.slave)
            child_env = os.environ.copy()
            child_env["TERM"] = "xterm-256color"
            child_env["PYTHONUNBUFFERED"] = "1"
            if env:
                child_env.update(env)
            os.execvpe(argv[0], list(argv), child_env)
        except BaseException:
            os._exit(127)

    terminal.close_slave()
    return pid


def wait_for_foreground(
    terminal: PtyTerminal,
    child_pid: int,
    *,
    timeout: float = 1.0,
) -> int:
    deadline = time.monotonic() + timeout
    last = 0
    while time.monotonic() < deadline:
        try:
            last = terminal.foreground_pgrp()
        except OSError as exc:
            if exc.errno != errno.EIO:
                raise
        if last in (child_pid, os.getpgid(child_pid)):
            return last
        time.sleep(0.005)
    if last:
        return last
    raise PtyStateError(f"PTY foreground group did not become child {child_pid}")


def terminate_child(pid: int, *, timeout: float = 2.0) -> None:
    if pid <= 0:
        return
    try:
        os.kill(pid, 15)  # SIGTERM
    except ProcessLookupError:
        return
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            done_pid, status = os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            return
        if done_pid == pid:
            return
        time.sleep(0.01)
    try:
        os.kill(pid, 9)  # SIGKILL
        os.waitpid(pid, 0)
    except (ProcessLookupError, ChildProcessError):
        pass

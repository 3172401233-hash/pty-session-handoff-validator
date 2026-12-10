"""A live PTY session with sequenced output and fenced handoff state."""

from __future__ import annotations

import json
import os
import select
import threading
import time
from dataclasses import dataclass
from typing import Callable

from .errors import HandoffInProgress, LeaseFencedError
from .limits import Limits
from .pty_core import PtyTerminal, spawn_controlling_guest, terminate_child, wait_for_foreground
from .sequence import ChunkQueue, InputLedger, OutputFrame
from .state import (
    PHASE_ACTIVE,
    PHASE_CLOSED,
    PHASE_FREEZE,
    PHASE_HANDED_OFF,
    ControlEventLog,
    TerminalState,
    WindowSize,
)

Publisher = Callable[[OutputFrame], None]


@dataclass(slots=True)
class HandoffMetrics:
    started_monotonic: float
    frozen_monotonic: float = 0.0
    transferred_monotonic: float = 0.0
    active_monotonic: float = 0.0
    output_bytes_at_freeze: int = 0
    unacked_bytes_at_freeze: int = 0
    input_pending_at_freeze: int = 0

    @property
    def total_seconds(self) -> float:
        end = self.active_monotonic or self.transferred_monotonic or self.frozen_monotonic
        return max(0.0, end - self.started_monotonic)

    @property
    def freeze_seconds(self) -> float:
        return max(0.0, self.frozen_monotonic - self.started_monotonic)

    def to_dict(self) -> dict[str, float | int]:
        return {
            "total_seconds": self.total_seconds,
            "freeze_seconds": self.freeze_seconds,
            "output_bytes_at_freeze": self.output_bytes_at_freeze,
            "unacked_bytes_at_freeze": self.unacked_bytes_at_freeze,
            "input_pending_at_freeze": self.input_pending_at_freeze,
        }


class TerminalSession:
    """Owns exactly one active master descriptor and its sequence state."""

    def __init__(
        self,
        state: TerminalState,
        terminal: PtyTerminal,
        limits: Limits,
        publisher: Publisher | None = None,
    ):
        self.state = state
        self.terminal = terminal
        self.limits = limits.validated()
        self.publisher = publisher
        self.output_queue = ChunkQueue(
            limits.max_pending_output_bytes, limits.max_output_chunks
        )
        self.input_ledger = InputLedger(limits.max_pending_input_bytes)
        self.events = ControlEventLog(limits.max_control_events)
        self._lock = threading.RLock()
        self._stop_relay = threading.Event()
        self._relay_thread: threading.Thread | None = None
        self._frame_seq = 0
        self.relay_error: BaseException | None = None
        self.eof = False
        self.handoff_metrics: HandoffMetrics | None = None

    @classmethod
    def create(
        cls,
        *,
        session_id: str,
        argv: list[str],
        limits: Limits | None = None,
        publisher: Publisher | None = None,
        generation: str = "g-old",
        epoch: int = 1,
        rows: int = 24,
        cols: int = 80,
        raw: bool = True,
    ) -> "TerminalSession":
        limits = limits or Limits()
        terminal = PtyTerminal.open(rows=rows, cols=cols, raw=raw)
        child_pid = 0
        try:
            child_pid = spawn_controlling_guest(terminal, argv)
            foreground = wait_for_foreground(terminal, child_pid)
            window = terminal.get_window()
            state = TerminalState(
                session_id=session_id,
                generation=generation,
                epoch=epoch,
                pty_name=terminal.name,
                child_pid=child_pid,
                session_pid=os.getsid(child_pid),
                foreground_pgid=foreground,
                window=window,
                created_monotonic=time.monotonic(),
            )
            session = cls(state, terminal, limits, publisher)
            session.events.record(
                "session_create",
                time.monotonic(),
                child_pid=child_pid,
                pty=terminal.name,
                raw=raw,
            )
            session.start_relay()
            return session
        except BaseException:
            if child_pid > 0:
                terminate_child(child_pid)
            terminal.close()
            raise

    @classmethod
    def from_snapshot(
        cls,
        snapshot: dict,
        master_fd: int,
        *,
        limits: Limits | None = None,
        publisher: Publisher | None = None,
    ) -> "TerminalSession":
        limits = limits or Limits()
        state = TerminalState.from_dict(snapshot["state"])
        state.phase = PHASE_ACTIVE
        terminal = PtyTerminal(
            master=master_fd,
            slave=-1,
            name=state.pty_name,
        )
        if not os.isatty(master_fd):
            terminal.close_master()
            raise ValueError("received descriptor is not a terminal")
        os.set_blocking(master_fd, False)
        session = cls(state, terminal, limits, publisher)
        session.output_queue.restore(snapshot.get("output_chunks", []))
        session.input_ledger.restore(snapshot.get("input", {}))
        if "events" in snapshot:
            for event in snapshot["events"][-limits.max_control_events :]:
                session.events.record(
                    event["kind"],
                    float(event["timestamp"]),
                    **event.get("details", {}),
                )
        session.events.record(
            "snapshot_received",
            time.monotonic(),
            previous_generation=snapshot.get("previous_generation", ""),
            output_chunks=len(session.output_queue),
            input_pending=session.input_ledger.pending_bytes(),
        )
        return session

    def set_publisher(self, publisher: Publisher | None) -> None:
        with self._lock:
            self.publisher = publisher

    def start_relay(self) -> None:
        with self._lock:
            if self._relay_thread is not None and self._relay_thread.is_alive():
                return
            self._stop_relay.clear()
            self.relay_error = None
            self.eof = False
            thread = threading.Thread(
                target=self._relay_loop,
                name=f"pty-relay-{self.state.session_id}-{self.state.generation}",
                daemon=True,
            )
            self._relay_thread = thread
        thread.start()

    def _relay_loop(self) -> None:
        while not self._stop_relay.is_set():
            try:
                if (
                    self.output_queue.byte_count
                    + self.limits.read_chunk_size
                    >= self.limits.max_pending_output_bytes
                ):
                    time.sleep(self.limits.relay_poll_seconds)
                    continue

                readable, _, _ = select.select(
                    [self.terminal.master],
                    [],
                    [],
                    self.limits.relay_poll_seconds,
                )
                if not readable or self._stop_relay.is_set():
                    continue
                try:
                    data = self.terminal.read(self.limits.read_chunk_size)
                except BlockingIOError:
                    continue
                except OSError as exc:
                    if exc.errno in (5, 9):  # EIO, EBADF after controlled close
                        self.eof = True
                        return
                    raise
                if not data:
                    self.eof = True
                    return
                self._handle_output(data)
            except BaseException as exc:  # relay must not silently vanish
                self.relay_error = exc
                return

    def _handle_output(self, data: bytes) -> None:
        with self._lock:
            if self.state.phase != PHASE_ACTIVE:
                return
            start = self.state.output_next_offset
            self.state.output_next_offset += len(data)
            self.output_queue.add(start, data)
            self._frame_seq += 1
            frame = OutputFrame(
                start=start,
                data=data,
                generation=self.state.generation,
                frame_seq=self._frame_seq,
            )
        if self.publisher is not None:
            self.publisher(frame)

    def ack_output(self, ack_offset: int) -> int:
        with self._lock:
            removed = self.output_queue.acknowledge(int(ack_offset))
            if ack_offset > self.state.output_ack_offset:
                self.state.output_ack_offset = int(ack_offset)
            return removed

    def submit_input(self, data: bytes, *, offset: int | None = None) -> int:
        with self._lock:
            if self.state.phase == PHASE_HANDED_OFF:
                raise LeaseFencedError(
                    f"generation {self.state.generation} no longer owns session"
                )
            if self.state.phase == PHASE_CLOSED:
                raise LeaseFencedError("session is closed")
            if self.state.phase == PHASE_FREEZE:
                raise HandoffInProgress("session is frozen for handoff")
            start = (
                self.input_ledger.accepted_offset
                if offset is None
                else int(offset)
            )
            accepted = self.input_ledger.accept(start, data)
            self.state.input_accepted_offset = self.input_ledger.accepted_offset
            self.input_ledger.pump(
                self.terminal.master,
                write_wait_seconds=self.limits.write_wait_seconds,
            )
            self.state.input_written_offset = self.input_ledger.written_offset
            return accepted

    def resize(
        self,
        rows: int,
        cols: int,
        *,
        xpixels: int = 0,
        ypixels: int = 0,
    ) -> tuple[WindowSize, WindowSize]:
        size = WindowSize(rows, cols, xpixels, ypixels)
        with self._lock:
            if self.state.phase != PHASE_ACTIVE:
                raise LeaseFencedError("only active generation may resize")
            previous = self.state.window
            if not previous.same_dimensions(size):
                self.terminal.set_window(size)
            self.state.window = size
            self.state.control_seq += 1
            self.events.record(
                "resize",
                time.monotonic(),
                previous=previous.to_dict(),
                current=size.to_dict(),
                applied=not previous.same_dimensions(size),
            )
            return previous, size

    def refresh_terminal_state(self) -> TerminalState:
        with self._lock:
            self.state.window = self.terminal.get_window()
            self.state.foreground_pgid = self.terminal.foreground_pgrp()
            return self.state

    def freeze_for_handoff(
        self,
        new_generation: str,
        new_epoch: int,
    ) -> tuple[dict, HandoffMetrics]:
        started = self.state.handoff_started_monotonic or time.monotonic()
        metrics = HandoffMetrics(started_monotonic=started)
        with self._lock:
            if self.state.phase == PHASE_HANDED_OFF:
                raise LeaseFencedError("session already handed off")
            self.state.phase = PHASE_FREEZE
            self.state.handoff_started_monotonic = started
            self._stop_relay.set()

        thread = self._relay_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)
            if thread.is_alive():
                raise TimeoutError("PTY relay did not stop during handoff freeze")
        if self.relay_error is not None:
            raise RuntimeError(f"PTY relay failed before handoff: {self.relay_error!r}")

        with self._lock:
            metrics.frozen_monotonic = time.monotonic()
            self.state.window = self.terminal.get_window()
            self.state.foreground_pgid = self.terminal.foreground_pgrp()
            previous_generation = self.state.generation
            self.state.generation = new_generation
            self.state.epoch = int(new_epoch)
            snapshot = self.export_snapshot_locked()
            snapshot["previous_generation"] = previous_generation
            metrics.output_bytes_at_freeze = self.state.output_next_offset
            metrics.unacked_bytes_at_freeze = self.output_queue.byte_count
            metrics.input_pending_at_freeze = self.input_ledger.pending_bytes()
            self.handoff_metrics = metrics
            self.events.record(
                "handoff_freeze",
                time.monotonic(),
                from_generation=previous_generation,
                to_generation=new_generation,
            )
            return snapshot, metrics

    def export_snapshot_locked(self) -> dict:
        return {
            "version": 1,
            "state": self.state.to_dict(),
            "output_chunks": self.output_queue.snapshot(),
            "input": self.input_ledger.snapshot(),
            "events": self.events.snapshot(),
        }

    def activate_after_handoff(self, *, replay_unacked: bool = True) -> None:
        with self._lock:
            self.state.phase = PHASE_ACTIVE
            self._stop_relay.clear()
            if self.handoff_metrics is not None:
                self.handoff_metrics.active_monotonic = time.monotonic()

        if replay_unacked:
            for frame in self.output_queue.iter_frames(
                self.state.generation, replay=True
            ):
                if self.publisher is not None:
                    self.publisher(frame)

        with self._lock:
            self.input_ledger.pump(
                self.terminal.master,
                write_wait_seconds=self.limits.write_wait_seconds,
            )
            self.state.input_written_offset = self.input_ledger.written_offset
        self.start_relay()
        self.events.record("handoff_active", time.monotonic())

    def mark_handed_off(self, *, transferred_at: float | None = None) -> HandoffMetrics:
        with self._lock:
            self.state.phase = PHASE_HANDED_OFF
            self._stop_relay.set()
            if self.handoff_metrics is not None:
                self.handoff_metrics.transferred_monotonic = (
                    transferred_at or time.monotonic()
                )
            self.terminal.close_master()
            self.events.record("handoff_commit", time.monotonic())
            metrics = self.handoff_metrics
        return metrics or HandoffMetrics(started_monotonic=time.monotonic())

    def memory_usage(self) -> dict[str, int]:
        with self._lock:
            state_bytes = len(
                json.dumps(self.state.to_dict(), sort_keys=True).encode("utf-8")
            )
            return {
                "output_payload_bytes": self.output_queue.byte_count,
                "output_chunks": len(self.output_queue),
                "output_queue_estimated_bytes": self.output_queue.memory_bytes(),
                "input_pending_bytes": self.input_ledger.pending_bytes(),
                "control_events": len(self.events),
                "state_json_bytes": state_bytes,
                "total_tracked_bytes_estimate": (
                    self.output_queue.memory_bytes()
                    + self.input_ledger.pending_bytes()
                    + state_bytes
                    + len(self.events) * 160
                ),
            }

    def stop_relay(self) -> None:
        self._stop_relay.set()
        thread = self._relay_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)

    def close(self) -> None:
        self.stop_relay()
        with self._lock:
            self.state.phase = PHASE_CLOSED
            self.terminal.close()

    def close_and_kill_guest(self) -> None:
        child_pid = self.state.child_pid
        self.close()
        if child_pid > 0:
            terminate_child(child_pid)

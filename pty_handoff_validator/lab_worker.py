"""Subprocess worker used by the real-process handoff acceptance lab."""

from __future__ import annotations

import argparse
import base64
import os
import socket
import threading
import time
from typing import Any

from .framing import connect_unix, listen_unix, recv_frame, send_frame
from .handoff import perform_source_handoff, receive_handoff_connection
from .limits import Limits
from .pty_core import guest_command
from .session import PHASE_ACTIVE, TerminalSession


class LabWorker:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.broker = connect_unix(args.broker, timeout=10.0)
        self.send_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.session: TerminalSession | None = None
        self.handoff_server = None
        self.handoff_threads: list[threading.Thread] = []
        self.limits = Limits()

    def send(self, message: dict[str, Any]) -> None:
        with self.send_lock:
            send_frame(self.broker, message)

    def publish_output(self, frame: Any) -> None:
        self.send(
            {
                "type": "output",
                "session_id": self.args.session_id,
                "generation": frame.generation,
                "start": frame.start,
                "data_b64": base64.b64encode(frame.data).decode("ascii"),
                "frame_seq": frame.frame_seq,
                "replay": frame.replay,
            }
        )

    def start_broker_reader(self) -> None:
        thread = threading.Thread(
            target=self._read_broker_loop,
            name="broker-reader",
            daemon=True,
        )
        thread.start()

    def _read_broker_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                message, _ = recv_frame(self.broker, self.limits.max_frame_bytes)
            except (OSError, ConnectionError):
                self.stop_event.set()
                return
            except Exception as exc:  # noqa: BLE001 - report and keep worker alive
                self.send({"type": "worker-error", "error": repr(exc)})
                self.stop_event.set()
                return
            try:
                self.handle_command(message)
            except Exception as exc:  # noqa: BLE001
                self.send({"type": "command-error", "command": message.get("type"), "error": repr(exc)})

    def handle_command(self, message: dict[str, Any]) -> None:
        kind = message.get("type")
        if kind == "input":
            if self.session is None:
                raise RuntimeError("session is not active")
            data = base64.b64decode(message["data_b64"])
            offset = int(message["start"]) if "start" in message else None
            self.session.submit_input(data, offset=offset)
        elif kind == "ack":
            if self.session is not None:
                self.session.ack_output(int(message["ack_offset"]))
        elif kind == "resize":
            if self.session is None:
                raise RuntimeError("session is not active")
            previous, current = self.session.resize(
                int(message["rows"]),
                int(message["cols"]),
                int(message.get("xpixels", 0)),
                int(message.get("ypixels", 0)),
            )
            self.send(
                {
                    "type": "resize-result",
                    "previous": previous.to_dict(),
                    "current": current.to_dict(),
                }
            )
        elif kind == "query-state":
            if self.session is not None:
                state = self.session.refresh_terminal_state()
                self.send({"type": "state", "state": state.to_dict()})
        elif kind == "handoff":
            self._handle_handoff_command(message)
        elif kind == "shutdown":
            self._shutdown()

    def _handle_handoff_command(self, message: dict[str, Any]) -> None:
        if self.args.role != "old" or self.session is None:
            raise RuntimeError("only the old worker can source a handoff")
        metrics = perform_source_handoff(
            self.session,
            str(message["target_path"]),
            str(message["token"]),
            new_generation=str(message.get("new_generation", "g-new")),
            new_epoch=int(message.get("new_epoch", 2)),
            timeout_seconds=self.limits.handoff_timeout_seconds,
        )
        self.send(
            {
                "type": "handoff-result",
                "ok": True,
                "metrics": metrics.to_dict(),
                "old_phase": self.session.state.phase,
            }
        )

    def start_handoff_listener(self) -> None:
        if not self.args.handoff_listen:
            raise ValueError("new worker requires --handoff-listen")
        self.handoff_server = listen_unix(self.args.handoff_listen)
        self.handoff_server.settimeout(0.2)
        thread = threading.Thread(
            target=self._accept_handoffs,
            name="handoff-accept",
            daemon=True,
        )
        thread.start()
        self.handoff_threads.append(thread)

    def _accept_handoffs(self) -> None:
        assert self.handoff_server is not None
        while not self.stop_event.is_set():
            try:
                conn, _ = self.handoff_server.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            thread = threading.Thread(
                target=self._handle_handoff_connection,
                args=(conn,),
                name="handoff-connection",
                daemon=True,
            )
            thread.start()
            self.handoff_threads.append(thread)

    def _handle_handoff_connection(self, conn: Any) -> None:
        try:
            session = receive_handoff_connection(
                conn,
                expected_token=self.args.token,
                expected_session_id=self.args.session_id,
                limits=self.limits,
                publisher=self.publish_output,
                timeout_seconds=self.limits.handoff_timeout_seconds,
            )
            self.session = session
            self.send(
                {
                    "type": "handoff-activated",
                    "ok": True,
                    "state": session.state.to_dict(),
                    "metrics": session.handoff_metrics.to_dict()
                    if session.handoff_metrics
                    else None,
                    "memory": session.memory_usage(),
                }
            )
        except Exception as exc:  # noqa: BLE001
            self.send({"type": "handoff-activated", "ok": False, "error": repr(exc)})

    def start_old_session(self) -> None:
        argv = guest_command(
            mode=self.args.guest_mode,
            records=self.args.records,
            record_size=self.args.record_size,
            event_file=self.args.event_file or None,
            rate_seconds=self.args.rate_seconds,
        )
        self.session = TerminalSession.create(
            session_id=self.args.session_id,
            argv=argv,
            limits=self.limits,
            publisher=self.publish_output,
            generation="g-old",
            epoch=1,
            raw=not self.args.cooked,
        )

    def send_hello(self) -> None:
        self.send(
            {
                "type": "hello",
                "role": self.args.role,
                "pid": os.getpid(),
                "session_id": self.args.session_id,
                "handoff_listen": self.args.handoff_listen or "",
                "started_at": time.time(),
            }
        )

    def send_ready(self, *, waiting: bool = False) -> None:
        state = self.session.state.to_dict() if self.session else None
        self.send(
            {
                "type": "ready",
                "role": self.args.role,
                "waiting_for_handoff": waiting,
                "state": state,
            }
        )

    def run(self) -> int:
        self.start_broker_reader()
        if self.args.role == "new":
            self.start_handoff_listener()
            self.send_hello()
            self.send_ready(waiting=True)
        else:
            self.send_hello()
            self.start_old_session()
            self.send_ready()

        while not self.stop_event.wait(0.2):
            pass
        self._shutdown()
        return 0

    def _shutdown(self) -> None:
        if self.stop_event.is_set() and getattr(self, "_cleaned", False):
            return
        self._cleaned = True
        self.stop_event.set()
        try:
            if self.session is not None:
                if self.session.state.phase == PHASE_ACTIVE:
                    self.session.close_and_kill_guest()
                else:
                    self.session.close()
        except Exception:
            pass
        if self.handoff_server is not None:
            try:
                self.handoff_server.close()
            except OSError:
                pass
        try:
            self.broker.close()
        except OSError:
            pass
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="PTY handoff lab worker")
    parser.add_argument("--broker", required=True)
    parser.add_argument("--role", choices=["old", "new"], required=True)
    parser.add_argument("--session", dest="session_id", required=True)
    parser.add_argument("--token", default="")
    parser.add_argument("--handoff-listen", default="")
    parser.add_argument("--guest-mode", default="stream", choices=["stream", "echo", "control"])
    parser.add_argument("--records", type=int, default=1200)
    parser.add_argument("--record-size", type=int, default=64)
    parser.add_argument("--rate-seconds", type=float, default=0.0008)
    parser.add_argument("--event-file", default="")
    parser.add_argument("--cooked", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    worker = LabWorker(args)
    try:
        return worker.run()
    except Exception as exc:  # noqa: BLE001 - print to worker log
        print(f"worker fatal: {exc!r}", flush=True)
        try:
            worker.send({"type": "worker-fatal", "error": repr(exc)})
        except Exception:
            pass
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

"""Handoff protocol and descriptor-transfer orchestration."""

from __future__ import annotations

import socket
import time

from .errors import HandoffTimeoutError, ProtocolError
from .framing import connect_unix, recv_frame, send_frame
from .limits import Limits
from .session import HandoffMetrics, TerminalSession


def handoff_in_process(
    old_session: TerminalSession,
    *,
    new_generation: str = "g-new",
    new_epoch: int = 2,
    publisher=None,
    timeout_seconds: float = 2.0,
) -> tuple[TerminalSession, HandoffMetrics]:
    """Perform a real PTY descriptor transfer over a ``socketpair``.

    The receiving side is constructed in this process.  This exercises the same
    ``SCM_RIGHTS`` and freeze/commit ordering used by separate worker
    processes while making deterministic concurrency tests easy to run.
    """
    deadline = time.monotonic() + timeout_seconds
    sender, receiver = socket.socketpair()
    new_session: TerminalSession | None = None
    try:
        snapshot, metrics = old_session.freeze_for_handoff(
            new_generation, new_epoch
        )
        if time.monotonic() > deadline:
            raise HandoffTimeoutError("freeze exceeded handoff deadline")

        send_frame(
            sender,
            {"type": "handoff-snapshot", "snapshot": snapshot},
            fds=[old_session.terminal.master],
        )
        message, fds = recv_frame(
            receiver, old_session.limits.max_frame_bytes
        )
        if message.get("type") != "handoff-snapshot":
            raise ProtocolError(f"unexpected receiver frame {message.get('type')}")
        if len(fds) != 1:
            raise ProtocolError(f"expected one PTY fd, got {len(fds)}")

        new_session = TerminalSession.from_snapshot(
            message["snapshot"],
            fds[0],
            limits=old_session.limits,
            publisher=publisher,
        )
        new_session.handoff_metrics = metrics
        new_session.refresh_terminal_state()
        send_frame(
            receiver,
            {
                "type": "handoff-ready",
                "session_id": new_session.state.session_id,
                "generation": new_session.state.generation,
                "pty": new_session.state.pty_name,
                "window": new_session.state.window.to_dict(),
                "foreground_pgid": new_session.state.foreground_pgid,
            },
        )
        old_session.mark_handed_off()
        new_session.activate_after_handoff()
        metrics.active_monotonic = time.monotonic()
        if metrics.total_seconds > old_session.limits.handoff_budget_seconds:
            raise HandoffTimeoutError(
                f"in-process handoff took {metrics.total_seconds:.3f}s"
            )
        return new_session, metrics
    except BaseException:
        if new_session is not None:
            new_session.close()
        raise
    finally:
        sender.close()
        receiver.close()
def perform_source_handoff(
    old_session: TerminalSession,
    target_path: str,
    token: str,
    *,
    new_generation: str,
    new_epoch: int,
    timeout_seconds: float = 2.0,
) -> HandoffMetrics:
    """Old worker side: freeze, export state, pass master, await readiness."""
    sock = connect_unix(target_path, timeout=timeout_seconds)
    sock.settimeout(timeout_seconds)
    try:
        send_frame(
            sock,
            {
                "type": "handoff-hello",
                "role": "source",
                "session_id": old_session.state.session_id,
                "token": token,
                "from_generation": old_session.state.generation,
                "to_generation": new_generation,
                "to_epoch": new_epoch,
            },
        )
        hello_reply, _ = recv_frame(sock, old_session.limits.max_frame_bytes)
        if hello_reply.get("type") != "handoff-accept":
            raise ProtocolError("receiver did not accept handoff")

        snapshot, metrics = old_session.freeze_for_handoff(
            new_generation, new_epoch
        )
        send_frame(
            sock,
            {"type": "handoff-snapshot", "snapshot": snapshot, "token": token},
            fds=[old_session.terminal.master],
        )
        ready, _ = recv_frame(sock, old_session.limits.max_frame_bytes)
        if ready.get("type") != "handoff-ready":
            raise ProtocolError("receiver did not report handoff-ready")
        if ready.get("session_id") != old_session.state.session_id:
            raise ProtocolError("session id mismatch in handoff-ready")

        metrics.transferred_monotonic = time.monotonic()
        old_session.mark_handed_off(transferred_at=metrics.transferred_monotonic)
        send_frame(sock, {"type": "handoff-commit", "token": token})
        if metrics.total_seconds > old_session.limits.handoff_budget_seconds:
            raise HandoffTimeoutError(
                f"cross-process handoff took {metrics.total_seconds:.3f}s"
            )
        return metrics
    except (socket.timeout, TimeoutError) as exc:
        raise HandoffTimeoutError("cross-process handoff timed out") from exc
    finally:
        sock.close()


def receive_handoff_connection(
    conn: socket.socket,
    *,
    expected_token: str,
    expected_session_id: str,
    limits: Limits,
    publisher=None,
    timeout_seconds: float = 2.0,
) -> TerminalSession:
    """New worker side: receive snapshot and PTY fd, then become active."""
    conn.settimeout(timeout_seconds)
    new_session: TerminalSession | None = None
    try:
        hello, _ = recv_frame(conn, limits.max_frame_bytes)
        if hello.get("type") != "handoff-hello" or hello.get("role") != "source":
            raise ProtocolError("invalid handoff hello")
        if hello.get("token") != expected_token:
            raise ProtocolError("handoff token mismatch")
        if hello.get("session_id") != expected_session_id:
            raise ProtocolError("handoff session mismatch")

        send_frame(conn, {"type": "handoff-accept"})
        message, fds = recv_frame(conn, limits.max_frame_bytes)
        if message.get("type") != "handoff-snapshot":
            raise ProtocolError("expected handoff snapshot")
        if message.get("token") != expected_token:
            raise ProtocolError("snapshot token mismatch")
        if len(fds) != 1:
            raise ProtocolError(f"expected one PTY fd, received {len(fds)}")

        new_session = TerminalSession.from_snapshot(
            message["snapshot"],
            fds[0],
            limits=limits,
            publisher=publisher,
        )
        if new_session.state.session_id != expected_session_id:
            raise ProtocolError("restored session id mismatch")
        new_session.refresh_terminal_state()
        send_frame(
            conn,
            {
                "type": "handoff-ready",
                "session_id": new_session.state.session_id,
                "generation": new_session.state.generation,
                "pty": new_session.state.pty_name,
                "window": new_session.state.window.to_dict(),
                "foreground_pgid": new_session.state.foreground_pgid,
            },
        )
        try:
            conn.settimeout(0.25)
            commit, _ = recv_frame(conn, limits.max_frame_bytes)
            if commit.get("type") not in ("handoff-commit", None):
                pass
        except (socket.timeout, TimeoutError, OSError):
            pass

        new_session.activate_after_handoff()
        return new_session
    except (socket.timeout, TimeoutError) as exc:
        if new_session is not None:
            new_session.close()
        raise HandoffTimeoutError("receiver handoff timed out") from exc
    except BaseException:
        if new_session is not None:
            new_session.close()
        raise
    finally:
        try:
            conn.close()
        except OSError:
            pass

"""Length-prefixed JSON frames with optional ``SCM_RIGHTS`` descriptors."""

from __future__ import annotations

import json
import socket
import struct
from typing import Any, Iterable

from .errors import ProtocolError


def encode_message(message: dict[str, Any]) -> bytes:
    return json.dumps(
        message,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def _recvn(sock: socket.socket, length: int) -> bytes:
    chunks: list[bytes] = []
    remaining = length
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("control connection closed before frame")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def send_frame(
    sock: socket.socket,
    message: dict[str, Any],
    fds: Iterable[int] = (),
) -> None:
    """Send one JSON frame; file descriptors travel as ancillary data."""
    payload = encode_message(message)
    fd_list = list(fds)
    sock.sendall(struct.pack(">I", len(payload)))
    if not fd_list:
        sock.sendall(payload)
        return
    ancillary = [
        (
            socket.SOL_SOCKET,
            socket.SCM_RIGHTS,
            struct.pack(f"{len(fd_list)}i", *fd_list),
        )
    ]
    sent = sock.sendmsg([payload], ancillary)
    if sent != len(payload):
        # Unix stream sendmsg normally accepts the whole small frame.  Keep
        # the protocol correct for a short write by sending the remainder.
        sock.sendall(payload[sent:])


def recv_frame(
    sock: socket.socket,
    max_frame_bytes: int = 8 * 1024 * 1024,
) -> tuple[dict[str, Any], list[int]]:
    header = _recvn(sock, 4)
    length = struct.unpack(">I", header)[0]
    if length == 0:
        raise ProtocolError("empty control frame")
    if length > max_frame_bytes:
        raise ProtocolError(f"frame too large: {length} > {max_frame_bytes}")

    # Always use recvmsg for the payload so SCM_RIGHTS is not left in the
    # socket's ancillary queue when the frame carries a PTY descriptor.
    anc_size = socket.CMSG_SPACE(64 * 4)
    data, ancdata, flags, _ = sock.recvmsg(length, anc_size)
    if flags & socket.MSG_CTRUNC:
        raise ProtocolError("truncated ancillary file-descriptor data")
    if len(data) < length:
        data += _recvn(sock, length - len(data))

    fds: list[int] = []
    for level, kind, buffer in ancdata:
        if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
            count = len(buffer) // 4
            fds.extend(struct.unpack(f"{count}i", buffer))

    try:
        message = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("invalid JSON control frame") from exc
    if not isinstance(message, dict):
        raise ProtocolError("control frame must be a JSON object")
    return message, fds


def connect_unix(path: str, timeout: float = 2.0) -> socket.socket:
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect(path)
    except OSError:
        sock.close()
        raise
    sock.settimeout(None)
    return sock


def listen_unix(path: str, *, backlog: int = 32) -> socket.socket:
    import os

    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.bind(path)
        os.chmod(path, 0o700)
        sock.listen(backlog)
    except OSError:
        sock.close()
        raise
    return sock

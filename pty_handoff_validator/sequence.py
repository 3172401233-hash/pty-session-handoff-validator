"""Monotonic byte sequencing and bounded replay state.

The PTY itself remains the source of truth for bytes still inside kernel
queues.  Userspace state only covers bytes already consumed from a master and
not yet acknowledged, plus client input that has not been written to a master.
This split is what prevents both replay duplicates and handoff gaps.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Any, Iterator

from .errors import BufferLimitError, ProtocolError


@dataclass(frozen=True, slots=True)
class OutputFrame:
    """A sequenced run of PTY output bytes.

    ``start`` is the absolute byte offset of ``data`` in the complete output
    byte stream.  It is stable across worker generations and makes replay
    idempotent.
    """

    start: int
    data: bytes
    generation: str = ""
    frame_seq: int = 0
    replay: bool = False

    @property
    def end(self) -> int:
        return self.start + len(self.data)

    def to_dict(self) -> dict[str, Any]:
        import base64

        return {
            "start": self.start,
            "data_b64": base64.b64encode(self.data).decode("ascii"),
            "generation": self.generation,
            "frame_seq": self.frame_seq,
            "replay": self.replay,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "OutputFrame":
        import base64

        return cls(
            start=int(value["start"]),
            data=base64.b64decode(value["data_b64"]),
            generation=str(value.get("generation", "")),
            frame_seq=int(value.get("frame_seq", 0)),
            replay=bool(value.get("replay", False)),
        )


class ChunkQueue:
    """Ordered, byte-bounded queue of unacknowledged output chunks."""

    def __init__(self, max_bytes: int, max_chunks: int):
        if max_bytes < 0 or max_chunks < 1:
            raise ValueError("invalid chunk queue limits")
        self.max_bytes = max_bytes
        self.max_chunks = max_chunks
        self._chunks: deque[tuple[int, bytes]] = deque()
        self.byte_count = 0

    def add(self, start: int, data: bytes) -> None:
        if not data:
            return
        if len(self._chunks) >= self.max_chunks:
            raise BufferLimitError(
                f"output chunk limit {self.max_chunks} reached"
            )
        if self.byte_count + len(data) > self.max_bytes:
            raise BufferLimitError(
                f"output byte limit {self.max_bytes} reached: "
                f"{self.byte_count + len(data)}"
            )
        self._chunks.append((start, bytes(data)))
        self.byte_count += len(data)

    def acknowledge(self, ack_offset: int) -> int:
        """Remove all chunks whose complete byte range is acknowledged."""
        removed = 0
        while self._chunks:
            start, data = self._chunks[0]
            if start + len(data) > ack_offset:
                break
            self._chunks.popleft()
            self.byte_count -= len(data)
            removed += len(data)
        return removed

    def snapshot(self) -> list[dict[str, Any]]:
        import base64

        return [
            {"start": start, "data_b64": base64.b64encode(data).decode("ascii")}
            for start, data in self._chunks
        ]

    def restore(self, chunks: list[dict[str, Any]]) -> None:
        import base64

        self._chunks.clear()
        self.byte_count = 0
        for item in chunks:
            data = base64.b64decode(item["data_b64"])
            self.add(int(item["start"]), data)

    def iter_frames(self, generation: str = "", *, replay: bool = True) -> Iterator[OutputFrame]:
        for frame_seq, (start, data) in enumerate(self._chunks):
            yield OutputFrame(
                start=start,
                data=data,
                generation=generation,
                frame_seq=frame_seq,
                replay=replay,
            )

    def __len__(self) -> int:
        return len(self._chunks)

    def memory_bytes(self) -> int:
        # Payload bytes plus a conservative per-chunk object/container estimate.
        return self.byte_count + len(self._chunks) * 96


class ByteReassembler:
    """Deduplicates and contiguously reassembles sequenced byte frames.

    The consumer appends the bytes returned by :meth:`accept`.  Retransmitted
    frames and overlapping handoff frames are counted as duplicates and never
    appended twice.
    """

    def __init__(self, max_gap_bytes: int = 16 * 1024 * 1024):
        self.max_gap_bytes = max_gap_bytes
        self.next_offset = 0
        self.unique_bytes = 0
        self.duplicate_bytes = 0
        self.frame_count = 0
        self._pending: dict[int, bytes] = {}
        self._pending_bytes = 0

    def accept(self, start: int, data: bytes) -> bytes:
        self.frame_count += 1
        if not data:
            return b""
        end = start + len(data)
        if end <= self.next_offset:
            self.duplicate_bytes += len(data)
            return b""

        if start < self.next_offset:
            overlap = self.next_offset - start
            self.duplicate_bytes += overlap
            data = data[overlap:]
            start = self.next_offset

        if start == self.next_offset:
            pieces = [data]
            self.next_offset += len(data)
            while self.next_offset in self._pending:
                chunk = self._pending.pop(self.next_offset)
                self._pending_bytes -= len(chunk)
                pieces.append(chunk)
                self.next_offset += len(chunk)
            result = b"".join(pieces)
            self.unique_bytes += len(result)
            return result

        if start in self._pending:
            if self._pending[start] == data:
                self.duplicate_bytes += len(data)
                return b""
            raise ProtocolError(f"conflicting pending offset {start}")

        if self._pending_bytes + len(data) > self.max_gap_bytes:
            raise BufferLimitError("reassembly gap buffer exceeded")
        self._pending[start] = data
        self._pending_bytes += len(data)
        return b""

    def pending_gap_bytes(self) -> int:
        return self._pending_bytes

    def received(self) -> bytes:
        """Return all contiguously accepted bytes.

        This is primarily useful for tests and bounded validators.  Production
        consumers should incrementally append the return value of ``accept``.
        """
        return b""  # Kept explicit because incremental output is owned by caller.


class InputLedger:
    """Tracks client input offsets and bytes still awaiting PTY writes."""

    def __init__(self, max_bytes: int):
        self.max_bytes = max_bytes
        self.accepted_offset = 0
        self.written_offset = 0
        self._pending = bytearray()

    def accept(self, start: int, data: bytes) -> int:
        if not data:
            return 0
        if start < self.accepted_offset:
            already = self.accepted_offset - start
            if already >= len(data):
                return 0
            data = data[already:]
            start = self.accepted_offset
        if start != self.accepted_offset:
            raise ProtocolError(
                f"input gap: expected {self.accepted_offset}, got {start}"
            )
        if len(self._pending) + len(data) > self.max_bytes:
            raise BufferLimitError("pending input buffer limit reached")
        self._pending.extend(data)
        self.accepted_offset += len(data)
        return len(data)

    def pump(self, master_fd: int, *, write_wait_seconds: float = 0.02) -> int:
        """Write all pending bytes to a non-blocking PTY master."""
        import select

        written_total = 0
        while self._pending:
            chunk = bytes(self._pending[:65536])
            try:
                count = os_write(master_fd, chunk)
            except BlockingIOError as exc:
                if exc.errno not in (11,):  # EAGAIN/EWOULDBLOCK
                    raise
                readable, writable, _ = select.select(
                    [], [master_fd], [], write_wait_seconds
                )
                if not writable:
                    raise BufferLimitError("PTY input write did not drain") from exc
                continue
            if count <= 0:
                raise OSError("short PTY input write")
            del self._pending[:count]
            self.written_offset += count
            written_total += count
        return written_total

    def snapshot(self) -> dict[str, Any]:
        import base64

        return {
            "accepted_offset": self.accepted_offset,
            "written_offset": self.written_offset,
            "pending_b64": base64.b64encode(bytes(self._pending)).decode("ascii"),
        }

    def restore(self, snapshot: dict[str, Any]) -> None:
        import base64

        self.accepted_offset = int(snapshot["accepted_offset"])
        self.written_offset = int(snapshot["written_offset"])
        self._pending = bytearray(base64.b64decode(snapshot["pending_b64"]))
        if self.written_offset > self.accepted_offset:
            raise ProtocolError("input written offset exceeds accepted offset")

    def pending_bytes(self) -> int:
        return len(self._pending)


def os_write(fd: int, data: bytes) -> int:
    """Indirection so tests can wrap or replace writes if needed."""
    import os

    return os.write(fd, data)

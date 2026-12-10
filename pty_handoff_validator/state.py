"""Serializable terminal and session control state."""

from __future__ import annotations

from collections import deque
from dataclasses import asdict, dataclass, field
from typing import Any


PHASE_ACTIVE = "active"
PHASE_FREEZE = "freeze"
PHASE_HANDED_OFF = "handed_off"
PHASE_CLOSED = "closed"


@dataclass(frozen=True, slots=True)
class WindowSize:
    rows: int = 24
    cols: int = 80
    xpixels: int = 0
    ypixels: int = 0

    @classmethod
    def from_ioctl(cls, raw: bytes) -> "WindowSize":
        import struct

        rows, cols, xpixels, ypixels = struct.unpack("HHHH", raw[:8])
        return cls(rows, cols, xpixels, ypixels)

    def ioctl_bytes(self) -> bytes:
        import struct

        return struct.pack(
            "HHHH",
            max(0, min(65535, self.rows)),
            max(0, min(65535, self.cols)),
            max(0, min(65535, self.xpixels)),
            max(0, min(65535, self.ypixels)),
        )

    def same_dimensions(self, other: "WindowSize") -> bool:
        return (self.rows, self.cols, self.xpixels, self.ypixels) == (
            other.rows,
            other.cols,
            other.xpixels,
            other.ypixels,
        )

    def to_dict(self) -> dict[str, int]:
        return asdict(self)

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "WindowSize":
        return cls(
            rows=int(value["rows"]),
            cols=int(value["cols"]),
            xpixels=int(value.get("xpixels", 0)),
            ypixels=int(value.get("ypixels", 0)),
        )


@dataclass(slots=True)
class TerminalState:
    session_id: str
    generation: str
    epoch: int
    pty_name: str
    child_pid: int
    session_pid: int
    foreground_pgid: int
    window: WindowSize
    phase: str = PHASE_ACTIVE
    output_next_offset: int = 0
    output_ack_offset: int = 0
    input_accepted_offset: int = 0
    input_written_offset: int = 0
    control_seq: int = 0
    created_monotonic: float = 0.0
    handoff_started_monotonic: float | None = None

    def to_dict(self) -> dict[str, Any]:
        result = asdict(self)
        result["window"] = self.window.to_dict()
        return result

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "TerminalState":
        data = dict(value)
        data["window"] = WindowSize.from_dict(data["window"])
        return cls(**data)


@dataclass(frozen=True, slots=True)
class ControlEvent:
    seq: int
    kind: str
    timestamp: float
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "kind": self.kind,
            "timestamp": self.timestamp,
            "details": self.details,
        }


class ControlEventLog:
    """Bounded audit ring for resize, foreground-group and fence events."""

    def __init__(self, max_events: int):
        if max_events < 1:
            raise ValueError("max_events must be positive")
        self.max_events = max_events
        self._events: deque[ControlEvent] = deque(maxlen=max_events)
        self._next_seq = 1

    def record(self, kind: str, timestamp: float, **details: Any) -> ControlEvent:
        event = ControlEvent(self._next_seq, kind, timestamp, details)
        self._next_seq += 1
        self._events.append(event)
        return event

    def snapshot(self) -> list[dict[str, Any]]:
        return [event.to_dict() for event in self._events]

    def __len__(self) -> int:
        return len(self._events)

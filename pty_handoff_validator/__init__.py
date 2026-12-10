"""Bounded, fenced PTY session handoff validator.

The package implements the control-plane and byte-sequence rules required to
move a live pseudo-terminal master endpoint between terminal-service
generations without duplicating or losing confirmed bytes.
"""

from .errors import (
    BufferLimitError,
    HandoffError,
    HandoffTimeoutError,
    LeaseFencedError,
    ProtocolError,
)
from .limits import Limits
from .sequence import ByteReassembler, ChunkQueue, InputLedger, OutputFrame
from .state import ControlEventLog, TerminalState, WindowSize

__version__ = "1.0.0"

__all__ = [
    "BufferLimitError",
    "ByteReassembler",
    "ChunkQueue",
    "ControlEventLog",
    "HandoffError",
    "HandoffTimeoutError",
    "InputLedger",
    "LeaseFencedError",
    "Limits",
    "OutputFrame",
    "ProtocolError",
    "TerminalState",
    "WindowSize",
    "__version__",
]

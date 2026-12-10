"""Typed errors for PTY handoff validation and production adapters."""


class HandoffError(Exception):
    """Base class for handoff protocol and session-state failures."""


class ProtocolError(HandoffError):
    """A peer violated the framed handoff protocol."""


class BufferLimitError(HandoffError):
    """A bounded byte or event buffer reached its configured limit."""


class LeaseFencedError(HandoffError):
    """A stale generation attempted to control a fenced session."""


class HandoffTimeoutError(HandoffError):
    """The handoff did not complete within its deadline."""


class HandoffInProgress(HandoffError):
    """The old controller is frozen and a caller should retry the new owner."""


class PtyStateError(HandoffError):
    """The kernel PTY state could not be read or restored."""

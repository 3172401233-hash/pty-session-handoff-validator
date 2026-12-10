"""Resource budgets and latency targets for one terminal session."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Limits:
    """Explicit upper bounds for every buffered session artifact.

    Byte limits count payload bytes. Chunk and event limits bound the number
    of Python objects retained by the sequence and control logs.
    """

    max_pending_output_bytes: int = 4 * 1024 * 1024
    max_output_chunks: int = 4096
    max_pending_input_bytes: int = 1024 * 1024
    max_input_chunks: int = 1024
    max_control_events: int = 256
    max_frame_bytes: int = 8 * 1024 * 1024
    read_chunk_size: int = 65536
    handoff_timeout_seconds: float = 2.0
    relay_poll_seconds: float = 0.002
    write_wait_seconds: float = 0.020
    handoff_budget_seconds: float = 2.0
    interactive_p99_extra_seconds: float = 0.020
    throughput_floor_bytes_per_second: int = 20 * 1024 * 1024

    def validated(self) -> "Limits":
        if self.max_pending_output_bytes < self.read_chunk_size:
            raise ValueError("output byte limit must fit one read chunk")
        if self.max_pending_input_bytes < 1:
            raise ValueError("input byte limit must be positive")
        if self.max_output_chunks < 1 or self.max_input_chunks < 1:
            raise ValueError("chunk limits must be positive")
        if self.max_control_events < 1:
            raise ValueError("control event limit must be positive")
        if self.handoff_timeout_seconds <= 0:
            raise ValueError("handoff timeout must be positive")
        return self

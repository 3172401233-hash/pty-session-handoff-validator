import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pty_handoff_validator.errors import BufferLimitError, ProtocolError
from pty_handoff_validator.sequence import ByteReassembler, ChunkQueue, InputLedger


class SequenceTests(unittest.TestCase):
    def test_reassembler_emits_contiguous_bytes_and_dedups_replays(self):
        reassembler = ByteReassembler()
        self.assertEqual(reassembler.accept(0, b"hello"), b"hello")
        self.assertEqual(reassembler.accept(5, b" world"), b" world")
        # Full replay of the first chunk is ignored.
        self.assertEqual(reassembler.accept(0, b"hello"), b"")
        self.assertEqual(reassembler.next_offset, 11)
        self.assertEqual(reassembler.unique_bytes, 11)
        self.assertEqual(reassembler.duplicate_bytes, 5)

    def test_reassembler_buffers_gap_then_flushes_contiguous_range(self):
        reassembler = ByteReassembler()
        self.assertEqual(reassembler.accept(10, b"gap"), b"")
        self.assertEqual(reassembler.accept(0, b"start"), b"start")
        flushed = reassembler.accept(5, b"-----")
        self.assertEqual(flushed, b"-----gap")
        self.assertEqual(reassembler.next_offset, 13)
        self.assertEqual(reassembler.pending_gap_bytes(), 0)

    def test_reassembler_enforces_gap_memory_cap(self):
        reassembler = ByteReassembler(max_gap_bytes=16)
        with self.assertRaises(BufferLimitError):
            reassembler.accept(1000, b"x" * 32)

    def test_chunk_queue_ack_and_hard_bounds(self):
        queue = ChunkQueue(max_bytes=100, max_chunks=4)
        queue.add(0, b"a" * 30)
        queue.add(30, b"b" * 30)
        queue.add(60, b"c" * 30)
        self.assertEqual(queue.acknowledge(60), 60)
        self.assertEqual(queue.byte_count, 30)
        self.assertEqual(len(queue), 1)
        with self.assertRaises(BufferLimitError):
            queue.add(90, b"d" * 80)

    def test_chunk_count_limit_is_enforced(self):
        queue = ChunkQueue(max_bytes=1024, max_chunks=2)
        queue.add(0, b"a")
        queue.add(1, b"b")
        with self.assertRaises(BufferLimitError):
            queue.add(2, b"c")

    def test_input_ledger_accepts_ordered_and_restores_pending(self):
        ledger = InputLedger(max_bytes=1024)
        ledger.accept(0, b"abc")
        ledger.accept(3, b"def")
        self.assertEqual(ledger.accepted_offset, 6)
        snapshot = ledger.snapshot()
        restored = InputLedger(max_bytes=1024)
        restored.restore(snapshot)
        self.assertEqual(restored.accepted_offset, 6)
        self.assertEqual(restored.written_offset, 0)
        self.assertEqual(restored.pending_bytes(), 6)

    def test_input_ledger_rejects_gap_and_oversize(self):
        ledger = InputLedger(max_bytes=16)
        with self.assertRaises(ProtocolError):
            ledger.accept(4, b"abcd")
        with self.assertRaises(BufferLimitError):
            ledger.accept(0, b"x" * 32)

    def test_input_ledger_pumps_to_pipe(self):
        read_fd, write_fd = os.pipe()
        os.set_blocking(write_fd, False)
        try:
            ledger = InputLedger(max_bytes=1024)
            ledger.accept(0, b"pty-input-bytes")
            written = ledger.pump(write_fd, write_wait_seconds=0.1)
            self.assertEqual(written, 15)
            self.assertEqual(ledger.written_offset, 15)
            self.assertEqual(os.read(read_fd, 64), b"pty-input-bytes")
        finally:
            os.close(read_fd)
            os.close(write_fd)


if __name__ == "__main__":
    unittest.main()

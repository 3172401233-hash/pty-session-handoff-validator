import os
import socket
import struct
import sys
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pty_handoff_validator.framing import recv_frame, send_frame
from pty_handoff_validator.pty_core import (
    PtyTerminal,
    spawn_controlling_guest,
    terminate_child,
    wait_for_foreground,
)
from pty_handoff_validator.state import WindowSize


class PtyCoreTests(unittest.TestCase):
    def test_window_and_foreground_state_survives_descriptor_duplication(self):
        terminal = PtyTerminal.open(rows=24, cols=80, raw=True)
        child_pid = 0
        sender = receiver = None
        try:
            terminal.set_window(WindowSize(rows=37, cols=119))
            child_pid = spawn_controlling_guest(terminal, ["/bin/sleep", "30"])
            foreground = wait_for_foreground(terminal, child_pid)
            self.assertEqual(foreground, child_pid)
            self.assertEqual(terminal.get_window(), WindowSize(37, 119))

            sender, receiver = socket.socketpair()
            send_frame(sender, {"type": "fd"}, fds=[terminal.master])
            message, fds = recv_frame(receiver)
            self.assertEqual(message["type"], "fd")
            self.assertEqual(len(fds), 1)
            transferred = PtyTerminal(master=fds[0], slave=-1, name=terminal.name)
            self.assertTrue(os.isatty(transferred.master))
            self.assertEqual(transferred.get_window(), WindowSize(37, 119))
            self.assertEqual(transferred.foreground_pgrp(), child_pid)

            terminal.close_master()
            time.sleep(0.05)
            self.assertEqual(transferred.foreground_pgrp(), child_pid)
            transferred.close_master()
        finally:
            if sender is not None:
                sender.close()
            if receiver is not None:
                receiver.close()
            if child_pid:
                terminate_child(child_pid)
            terminal.close()

    def test_resize_ioctl_changes_kernel_window(self):
        terminal = PtyTerminal.open(rows=10, cols=20)
        try:
            terminal.set_window(WindowSize(rows=44, cols=132, xpixels=7, ypixels=9))
            self.assertEqual(
                terminal.get_window(), WindowSize(44, 132, 7, 9)
            )
        finally:
            terminal.close()


if __name__ == "__main__":
    unittest.main()

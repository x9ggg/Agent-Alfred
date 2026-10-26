"""Atomic stdout acknowledgements for fixtures driven by multiple threads."""

import sys
import threading

_output_lock = threading.Lock()


def control_line(message):
    # print writes its text and newline separately. A worker notification must
    # not splice itself into the stdin command loop's exact-line receipt.
    with _output_lock:
        sys.stdout.write(message + "\n")
        sys.stdout.flush()

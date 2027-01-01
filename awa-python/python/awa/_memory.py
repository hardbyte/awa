"""Return the memory that large inserts free to the operating system.

glibc keeps freed memory in a separate pool for each thread, and the inserts of
one program run on many threads. Each pool keeps the memory of the largest batch
it has held, so without this a program's memory grows with its number of CPUs.
"""

from __future__ import annotations

import sys
from typing import Callable


def _find_malloc_trim() -> Callable[[int], int] | None:
    """glibc's ``malloc_trim``, or ``None`` on systems without it."""
    if sys.platform != "linux":
        return None
    try:
        import ctypes

        malloc_trim = ctypes.CDLL(None).malloc_trim
    except (ImportError, OSError, AttributeError):
        return None
    malloc_trim.argtypes = [ctypes.c_size_t]
    malloc_trim.restype = ctypes.c_int
    return malloc_trim


_malloc_trim = _find_malloc_trim()


def release_freed_memory() -> None:
    """Runs without the GIL, because ctypes releases it for the call."""
    if _malloc_trim is not None:
        _malloc_trim(0)

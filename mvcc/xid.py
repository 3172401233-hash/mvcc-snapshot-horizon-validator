"""Wraparound-safe transaction id allocation.

Raw transaction ids live in a small, wrapping id space (like PostgreSQL's
32-bit xids).  Every id handed out is paired with a monotonically
increasing epoch, producing an extended 64-bit id whose ordering is always
well-defined.  All visibility and horizon logic in this engine compares
only the extended id, never the raw id, so a wrap of the raw space can
never make an old committed version look like future data.
"""

from __future__ import annotations

import threading

INVALID_XID = 0


class XidAllocator:
    def __init__(self, modulus: int = 1 << 32, first: int = 1):
        if modulus < 2 or modulus & (modulus - 1):
            raise ValueError("modulus must be a power of two >= 2")
        if not 0 < first < modulus:
            raise ValueError("first must be in (0, modulus)")
        self.modulus = modulus
        self.first = first
        self._bits = modulus.bit_length() - 1
        self._raw = first
        self._epoch = 0
        self._lock = threading.Lock()

    def allocate(self) -> int:
        """Return the next extended xid; the raw space wraps at modulus."""
        with self._lock:
            if self._raw >= self.modulus:
                self._raw = self.first
                self._epoch += 1
            xid = (self._epoch << self._bits) | self._raw
            self._raw += 1
            return xid

    def peek_next(self) -> int:
        """Extended xid that the next allocate() would return."""
        with self._lock:
            raw, epoch = self._raw, self._epoch
            if raw >= self.modulus:
                raw, epoch = self.first, epoch + 1
            return (epoch << self._bits) | raw

    def raw(self, xid: int) -> int:
        """Raw (wrapping) component of an extended xid."""
        return xid & (self.modulus - 1)

"""Bounded transaction slot table and commit-status log.

Memory invariants:
  * at most ``max_slots`` concurrently active transactions;
  * the commit-status map only holds finished xids >= the vacuum horizon,
    everything older is folded into the ``committed_below`` watermark, so
    its size is bounded by throughput times snapshot lifetime, not by
    total transaction history.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field

from .errors import NotActive, SlotsExhausted
from .xid import XidAllocator

ACTIVE = "active"
COMMITTED = "committed"
ABORTED = "aborted"


@dataclass
class Transaction:
    xid: int
    state: str = ACTIVE
    writes: list = field(default_factory=list)  # (op, key, value) for replication


class TransactionManager:
    def __init__(self, allocator: XidAllocator, max_slots: int = 128):
        self.allocator = allocator
        self.max_slots = max_slots
        self._active: dict[int, Transaction] = {}
        self._status: dict[int, str] = {}
        self._committed_below = 0
        self._lock = threading.RLock()

    def begin(self) -> Transaction:
        with self._lock:
            if len(self._active) >= self.max_slots:
                raise SlotsExhausted(
                    f"transaction slot table full ({self.max_slots} slots)"
                )
            txn = Transaction(xid=self.allocator.allocate())
            self._active[txn.xid] = txn
            return txn

    def commit(self, txn: Transaction) -> None:
        with self._lock:
            self._finish(txn, COMMITTED)

    def abort(self, txn: Transaction) -> None:
        with self._lock:
            self._finish(txn, ABORTED)

    def _finish(self, txn: Transaction, state: str) -> None:
        current = self._active.get(txn.xid)
        if current is not txn or txn.state != ACTIVE:
            raise NotActive(f"transaction {txn.xid} is not active")
        txn.state = state
        del self._active[txn.xid]
        self._status[txn.xid] = state

    def is_active(self, txn: Transaction) -> bool:
        with self._lock:
            return txn.state == ACTIVE and self._active.get(txn.xid) is txn

    def status_of(self, xid: int) -> str:
        """Commit status used by visibility checks.

        Xids below the truncation watermark are reported COMMITTED: vacuum
        has already physically removed every aborted version below the
        horizon before the watermark is allowed to advance past them.
        """
        with self._lock:
            if xid in self._active:
                return ACTIVE
            status = self._status.get(xid)
            if status is not None:
                return status
            if xid < self._committed_below:
                return COMMITTED
            return ACTIVE

    def active_xids(self) -> list[int]:
        with self._lock:
            return sorted(self._active)

    def active_count(self) -> int:
        with self._lock:
            return len(self._active)

    def status_map_size(self) -> int:
        with self._lock:
            return len(self._status)

    @property
    def committed_below(self) -> int:
        return self._committed_below

    def next_xid(self) -> int:
        return self.allocator.peek_next()

    def record_committed(self, xid: int) -> None:
        """Record a foreign committed xid (used by replicas)."""
        with self._lock:
            self._status[xid] = COMMITTED

    def record_committed_batch(self, xids) -> None:
        with self._lock:
            for xid in xids:
                self._status[xid] = COMMITTED

    def truncate(self, horizon: int) -> None:
        """Fold all finished xids below ``horizon`` into the watermark."""
        with self._lock:
            doomed = [x for x in self._status if x < horizon]
            for x in doomed:
                del self._status[x]
            if horizon > self._committed_below:
                self._committed_below = horizon

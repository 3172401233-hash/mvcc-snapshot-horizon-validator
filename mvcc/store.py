"""MVCC store: version chains, visibility, bounded rollback memory.

Each key maps to a newest-first chain of versions.  A version records the
xid that created it (xmin) and the xid that deleted or superseded it
(xmax).  Visibility is decided exclusively by ``Snapshot.version_visible``
so every reader of the same snapshot sees the same rows.

Memory invariants:
  * total versions across all chains never exceed ``max_versions`` --
    writers run an inline vacuum when the budget is hit and get
    ``BudgetExhausted`` backpressure if the horizon is genuinely pinned;
  * replication retention slots are a bounded registry of (name -> xid).
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any, Callable

from .errors import BudgetExhausted, NotActive, WriteConflict
from .snapshot import Snapshot, SnapshotManager
from .txn import ACTIVE, Transaction, TransactionManager
from .xid import XidAllocator


@dataclass
class Version:
    xmin: int
    xmax: int | None
    value: Any


class MVCCStore:
    def __init__(
        self,
        max_slots: int = 128,
        max_snapshots: int = 64,
        max_versions: int = 100_000,
        max_replication_slots: int = 16,
        xid_modulus: int = 1 << 32,
        snapshot_max_age: float = 30.0,
        snapshot_hard_max_age: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.allocator = XidAllocator(xid_modulus)
        self.txns = TransactionManager(self.allocator, max_slots)
        self.lock = threading.RLock()
        self.snapshots = SnapshotManager(
            self.txns,
            max_snapshots=max_snapshots,
            max_age=snapshot_max_age,
            hard_max_age=snapshot_hard_max_age,
            clock=clock,
            lock=self.lock,
        )
        self.max_versions = max_versions
        self.max_replication_slots = max_replication_slots
        self._data: dict[Any, list[Version]] = {}
        self._version_count = 0
        self._retention_slots: dict[str, int] = {}
        self._commit_listeners: list[Callable[[int, list], None]] = []
        from .vacuum import Vacuum

        self.vacuum = Vacuum(self)

    # -- transactions ----------------------------------------------------

    def begin(self) -> Transaction:
        return self.txns.begin()

    def commit(self, txn: Transaction) -> None:
        with self.lock:
            self.txns.commit(txn)
            if txn.writes:
                for listener in self._commit_listeners:
                    listener(txn.xid, list(txn.writes))

    def abort(self, txn: Transaction) -> None:
        with self.lock:
            if not self.txns.is_active(txn):
                raise NotActive(f"transaction {txn.xid} is not active")
            for _, key, _ in txn.writes:
                chain = self._data.get(key)
                if not chain:
                    continue
                kept = [v for v in chain if v.xmin != txn.xid]
                self._version_count -= len(chain) - len(kept)
                for ver in kept:
                    if ver.xmax == txn.xid:
                        ver.xmax = None
                if kept:
                    self._data[key] = kept
                else:
                    del self._data[key]
            self.txns.abort(txn)

    # -- data operations ---------------------------------------------------

    def put(self, txn: Transaction, key, value) -> None:
        with self.lock:
            self._require_active(txn)
            self._ensure_version_budget()
            chain = self._data.setdefault(key, [])
            if chain:
                head = chain[0]
                if head.xmin == txn.xid:
                    if head.xmax is not None:
                        raise WriteConflict(f"own version of {key!r} was deleted")
                    head.value = value
                    txn.writes.append(("put", key, value))
                    return
                self._check_head_writable(head, txn, key)
                head.xmax = txn.xid
            chain.insert(0, Version(txn.xid, None, value))
            self._version_count += 1
            txn.writes.append(("put", key, value))

    def delete(self, txn: Transaction, key) -> None:
        with self.lock:
            self._require_active(txn)
            chain = self._data.get(key)
            if not chain:
                return
            head = chain[0]
            if head.xmin == txn.xid and head.xmax is None:
                chain.pop(0)
                self._version_count -= 1
                if not chain:
                    del self._data[key]
                txn.writes.append(("del", key, None))
                return
            self._check_head_writable(head, txn, key)
            head.xmax = txn.xid
            txn.writes.append(("del", key, None))

    def get(self, snapshot: Snapshot, key):
        with self.lock:
            self.snapshots.check_usable(snapshot)
            for ver in self._data.get(key, ()):
                if snapshot.version_visible(ver, self.txns.status_of):
                    return ver.value
            return None

    def scan(self, snapshot: Snapshot) -> dict:
        with self.lock:
            self.snapshots.check_usable(snapshot)
            result = {}
            for key, chain in self._data.items():
                for ver in chain:
                    if snapshot.version_visible(ver, self.txns.status_of):
                        result[key] = ver.value
                        break
            return result

    # -- replication hooks -------------------------------------------------

    def add_commit_listener(self, listener) -> None:
        self._commit_listeners.append(listener)

    def apply_committed(self, xid: int, writes: list) -> None:
        """Apply a committed transaction on a replica with its original xid."""
        with self.lock:
            self._ensure_version_budget()
            for op, key, value in writes:
                chain = self._data.setdefault(key, [])
                if op == "put":
                    if chain:
                        chain[0].xmax = xid
                    chain.insert(0, Version(xid, None, value))
                    self._version_count += 1
                else:
                    if chain:
                        chain[0].xmax = xid
            self.txns.record_committed(xid)

    def apply_committed_batch(self, records) -> None:
        """Apply many committed transactions under a single lock hold."""
        with self.lock:
            data = self._data
            count = self._version_count
            xids = []
            for xid, writes in records:
                xids.append(xid)
                for op, key, value in writes:
                    chain = data.get(key)
                    if chain is None:
                        chain = data[key] = []
                    if op == "put":
                        if chain:
                            chain[0].xmax = xid
                        chain.insert(0, Version(xid, None, value))
                        count += 1
                    elif chain:
                        chain[0].xmax = xid
            self._version_count = count
            self.txns.record_committed_batch(xids)
            self._ensure_version_budget()

    # -- replication retention slots (bounded) ------------------------------

    def register_retention_slot(self, name: str, xid: int) -> None:
        with self.lock:
            if (
                name not in self._retention_slots
                and len(self._retention_slots) >= self.max_replication_slots
            ):
                raise BudgetExhausted("replication retention slot registry full")
            self._retention_slots[name] = xid

    def release_retention_slot(self, name: str) -> None:
        with self.lock:
            self._retention_slots.pop(name, None)

    def retention_horizons(self) -> list[int]:
        with self.lock:
            return list(self._retention_slots.values())

    def retention_slot_count(self) -> int:
        with self.lock:
            return len(self._retention_slots)

    # -- introspection -------------------------------------------------------

    @property
    def version_count(self) -> int:
        return self._version_count

    def chain(self, key) -> list[Version]:
        return list(self._data.get(key, ()))

    def keys(self):
        return list(self._data.keys())

    # -- internals -----------------------------------------------------------

    def _require_active(self, txn: Transaction) -> None:
        if not self.txns.is_active(txn):
            raise NotActive(f"transaction {txn.xid} is not active")

    def _check_head_writable(self, head: Version, txn: Transaction, key) -> None:
        if self.txns.status_of(head.xmin) == ACTIVE:
            raise WriteConflict(f"{key!r} is locked by xid {head.xmin}")
        if head.xmax is not None and self.txns.status_of(head.xmax) == ACTIVE:
            raise WriteConflict(f"{key!r} is being deleted by xid {head.xmax}")

    def _ensure_version_budget(self) -> None:
        if self._version_count < self.max_versions:
            return
        self.vacuum.run()
        if self._version_count >= self.max_versions:
            raise BudgetExhausted(
                f"version budget {self.max_versions} exhausted; "
                "horizon is pinned by an active snapshot or replication slot"
            )

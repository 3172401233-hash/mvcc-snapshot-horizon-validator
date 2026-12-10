"""Snapshots: exactly one visibility interval per snapshot.

A snapshot is the triple (xmin, xmax, active):
  * xids >= xmax are future data and never visible;
  * xids in ``active`` were in flight when the snapshot was taken and are
    never visible, even if they commit later;
  * everything else is visible iff it committed.

That triple is fixed at creation time, so a snapshot can only ever
correspond to a single valid visibility interval.

Snapshots are reference counted (active queries pin them) and have a
bounded lifetime: past ``max_age`` new pins are rejected, past
``hard_max_age`` the snapshot is invalidated even if pinned.  This is
what guarantees a long transaction cannot pin the vacuum horizon
forever, while any still-referenced snapshot always keeps its horizon.
"""

from __future__ import annotations

import itertools
import threading
import time
from dataclasses import dataclass, field

from .errors import SnapshotExpired, SnapshotLimitExceeded
from .txn import COMMITTED, TransactionManager


@dataclass
class Snapshot:
    sid: int
    xmin: int
    xmax: int
    active: frozenset
    created_at: float
    valid: bool = True
    refs: int = 0

    def xid_visible(self, xid: int, status_of) -> bool:
        if xid >= self.xmax or xid in self.active:
            return False
        return status_of(xid) == COMMITTED

    def version_visible(self, version, status_of) -> bool:
        if not self.xid_visible(version.xmin, status_of):
            return False
        if version.xmax is None:
            return True
        if version.xmax >= self.xmax or version.xmax in self.active:
            return True
        return status_of(version.xmax) != COMMITTED


class SnapshotManager:
    def __init__(
        self,
        txns: TransactionManager,
        max_snapshots: int = 64,
        max_age: float = 30.0,
        hard_max_age: float = 60.0,
        clock=time.monotonic,
        lock=None,
    ):
        if not 0 < max_age <= hard_max_age:
            raise ValueError("require 0 < max_age <= hard_max_age")
        self.txns = txns
        self.max_snapshots = max_snapshots
        self.max_age = max_age
        self.hard_max_age = hard_max_age
        self.clock = clock
        self._snapshots: dict[int, Snapshot] = {}
        self._sids = itertools.count(1)
        # shared with the store so that take() is atomic with commits and
        # vacuum: a commit observed by a new snapshot has fully published
        # itself (status, version chains, replication stream) first.
        self._lock = lock if lock is not None else threading.RLock()

    def take(self) -> Snapshot:
        with self._lock:
            self._reap_locked()
            valid = [s for s in self._snapshots.values() if s.valid]
            if len(valid) >= self.max_snapshots:
                victim = self._oldest_invalidatable_locked()
                if victim is None:
                    raise SnapshotLimitExceeded(
                        f"snapshot registry full ({self.max_snapshots})"
                    )
                victim.valid = False
            active = self.txns.active_xids()
            xmax = self.txns.next_xid()
            xmin = min(active) if active else xmax
            snap = Snapshot(
                sid=next(self._sids),
                xmin=xmin,
                xmax=xmax,
                active=frozenset(active),
                created_at=self.clock(),
            )
            self._snapshots[snap.sid] = snap
            return snap

    def pin(self, snap: Snapshot) -> Snapshot:
        with self._lock:
            if not snap.valid:
                raise SnapshotExpired(f"snapshot {snap.sid} was invalidated")
            if self.clock() - snap.created_at > self.max_age:
                raise SnapshotExpired(f"snapshot {snap.sid} exceeded max_age")
            snap.refs += 1
            return snap

    def unpin(self, snap: Snapshot) -> None:
        with self._lock:
            if snap.refs > 0:
                snap.refs -= 1

    def release(self, snap: Snapshot) -> None:
        with self._lock:
            snap.valid = False
            self._snapshots.pop(snap.sid, None)

    def check_usable(self, snap: Snapshot) -> None:
        with self._lock:
            self._check_usable_locked(snap)

    def _check_usable_locked(self, snap: Snapshot) -> None:
        if not snap.valid:
            raise SnapshotExpired(f"snapshot {snap.sid} was invalidated")

    def _oldest_invalidatable_locked(self):
        candidates = [
            s
            for s in self._snapshots.values()
            if s.valid and s.refs == 0
        ]
        return min(candidates, key=lambda s: s.created_at, default=None)

    def _reap_locked(self) -> None:
        now = self.clock()
        for snap in self._snapshots.values():
            if not snap.valid:
                continue
            age = now - snap.created_at
            if age > self.hard_max_age or (age > self.max_age and snap.refs == 0):
                snap.valid = False

    def reap(self) -> None:
        with self._lock:
            self._reap_locked()

    def valid_snapshots(self) -> list:
        with self._lock:
            self._reap_locked()
            return [s for s in self._snapshots.values() if s.valid]

    def valid_count(self) -> int:
        return len(self.valid_snapshots())

    def horizon(self):
        """Oldest xmin still referenced by a valid snapshot, or None."""
        valid = self.valid_snapshots()
        if not valid:
            return None
        return min(s.xmin for s in valid)

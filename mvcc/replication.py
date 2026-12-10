"""Replication: commit stream, replica, consistent snapshot export.

The primary ships committed transactions (xid, writes) in commit order.
The replica applies them with their original xids, so version chains and
visibility decisions are bit-for-bit identical to the primary's.

Snapshot export uses one shared horizon: the primary takes a real
snapshot, pins it, and registers a replication retention slot at the
snapshot's xmin.  The replica serves the *same* snapshot object once it
has applied every commit below the snapshot's xmax.  Because the
visibility interval (xmin, xmax, active) travels with the snapshot, the
primary and the replica are guaranteed to return identical rows for the
same query -- there is no second, divergent horizon on the replica.

Retention state is bounded: at most ``max_replication_slots`` slots on
the primary, and the replica truncates its own commit log at the same
vacuum horizon.
"""

from __future__ import annotations

import itertools
import threading
from dataclasses import dataclass

from .snapshot import Snapshot
from .store import MVCCStore


@dataclass
class CommitRecord:
    xid: int
    writes: list


class LogStream:
    """Bounded in-order commit stream from primary to replica."""

    def __init__(self, max_records: int = 100_000):
        self.max_records = max_records
        self._records: list[CommitRecord] = []
        self._lock = threading.Lock()

    def append(self, xid: int, writes: list) -> None:
        with self._lock:
            if len(self._records) >= self.max_records:
                raise OverflowError("replication stream buffer full")
            self._records.append(CommitRecord(xid, writes))

    def drain(self) -> list[CommitRecord]:
        with self._lock:
            records, self._records = self._records, []
            return records

    def __len__(self) -> int:
        with self._lock:
            return len(self._records)


@dataclass
class ExportedSnapshot:
    snapshot: Snapshot
    slot_name: str
    required_through: int


class Primary:
    def __init__(self, store: MVCCStore, stream: LogStream):
        self.store = store
        self.stream = stream
        self._slot_ids = itertools.count(1)
        store.add_commit_listener(stream.append)

    def export_snapshot(self) -> ExportedSnapshot:
        snap = self.store.snapshots.pin(self.store.snapshots.take())
        slot = f"export_{next(self._slot_ids)}"
        self.store.register_retention_slot(slot, snap.xmin)
        return ExportedSnapshot(
            snapshot=snap, slot_name=slot, required_through=snap.xmax
        )

    def close_export(self, exported: ExportedSnapshot) -> None:
        self.store.snapshots.unpin(exported.snapshot)
        self.store.snapshots.release(exported.snapshot)
        self.store.release_retention_slot(exported.slot_name)


class Replica:
    def __init__(self, store: MVCCStore, stream: LogStream, primary_vacuum=None):
        self.store = store
        self.stream = stream
        self.applied_through = 0
        # serializes drain+apply so that no catch_up() can return while
        # another caller holds drained-but-not-yet-applied records
        self._apply_lock = threading.Lock()
        if primary_vacuum is not None:
            # the replica never reclaims past its primary's horizon; its
            # own allocator never advances, so local tracking is off
            store.vacuum.track_local = False
            store.vacuum.extra_horizons.append(primary_vacuum.horizon)

    def catch_up(self) -> int:
        with self._apply_lock:
            records = self.stream.drain()
            if not records:
                return 0
            self.store.apply_committed_batch(
                [(r.xid, r.writes) for r in records]
            )
            self.applied_through = max(
                self.applied_through, max(r.xid for r in records)
            )
            return len(records)

    def open_exported(self, exported: ExportedSnapshot) -> Snapshot:
        """Serve the exported snapshot locally once caught up."""
        self.catch_up()
        return exported.snapshot

    def get(self, snapshot: Snapshot, key):
        return self.store.get(snapshot, key)

    def scan(self, snapshot: Snapshot) -> dict:
        return self.store.scan(snapshot)

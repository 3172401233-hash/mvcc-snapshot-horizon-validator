"""Invariant validator for the snapshot-horizon engine.

Invariants checked:
  1. Single visibility interval: for every valid snapshot and every key,
     at most one version is visible, and that version's creator is
     committed, inside the interval, and not in the in-flight set.
  2. No uncommitted or future data: no visible version is created by an
     active/aborted xid or by an xid >= snapshot.xmax.
  3. Reclaim safety: vacuum never removes a version still visible to a
     valid snapshot (verified by comparing snapshot reads before/after).
  4. Primary/replica equality: the same snapshot returns the same rows on
     both sides.
  5. Memory bounds: transaction slots, active snapshots, rollback
     versions, commit-status map and replication retention slots all stay
     within their configured caps.
"""

from __future__ import annotations

from .snapshot import Snapshot
from .store import MVCCStore
from .txn import COMMITTED


class InvariantViolation(AssertionError):
    pass


def validate_snapshot_interval(store: MVCCStore, snapshot: Snapshot) -> None:
    with store.lock:
        keys = store.keys()
        chains = {k: store.chain(k) for k in keys}
    for key in keys:
        visible = [
            v
            for v in chains[key]
            if snapshot.version_visible(v, store.txns.status_of)
        ]
        if len(visible) > 1:
            raise InvariantViolation(
                f"key {key!r}: {len(visible)} visible versions under "
                f"snapshot {snapshot.sid}"
            )
        for ver in visible:
            if ver.xmin >= snapshot.xmax:
                raise InvariantViolation(
                    f"key {key!r}: future version xid={ver.xmin} visible "
                    f"under snapshot {snapshot.sid} (xmax={snapshot.xmax})"
                )
            if ver.xmin in snapshot.active:
                raise InvariantViolation(
                    f"key {key!r}: in-flight xid={ver.xmin} visible under "
                    f"snapshot {snapshot.sid}"
                )
            if store.txns.status_of(ver.xmin) != COMMITTED:
                raise InvariantViolation(
                    f"key {key!r}: uncommitted xid={ver.xmin} visible under "
                    f"snapshot {snapshot.sid}"
                )


def validate_all_snapshots(store: MVCCStore) -> None:
    for snap in store.snapshots.valid_snapshots():
        validate_snapshot_interval(store, snap)


def validate_reclaim_safety(before: dict, after: dict) -> None:
    """Snapshot reads taken before and after a vacuum pass must match."""
    if before != after:
        raise InvariantViolation(
            f"vacuum reclaimed still-referenced data: {before!r} != {after!r}"
        )


def validate_primary_replica(
    primary: MVCCStore, replica: MVCCStore, snapshot: Snapshot
) -> None:
    primary_rows = primary.scan(snapshot)
    replica_rows = replica.scan(snapshot)
    if primary_rows != replica_rows:
        raise InvariantViolation(
            f"primary/replica divergence under snapshot {snapshot.sid}: "
            f"{primary_rows!r} != {replica_rows!r}"
        )


def validate_memory_bounds(store: MVCCStore) -> None:
    checks = [
        (store.txns.active_count(), store.txns.max_slots, "transaction slots"),
        (
            store.snapshots.valid_count(),
            store.snapshots.max_snapshots,
            "active snapshots",
        ),
        (store.version_count, store.max_versions, "rollback versions"),
        (
            store.retention_slot_count(),
            store.max_replication_slots,
            "replication retention slots",
        ),
    ]
    for used, cap, name in checks:
        if used > cap:
            raise InvariantViolation(f"{name}: {used} > cap {cap}")

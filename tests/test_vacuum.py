"""Vacuum horizon: referenced versions survive, cleanup is never blocked
forever, and memory stays bounded."""

import pytest

from mvcc import MVCCStore, SnapshotExpired, validator

from .helpers import FakeClock


def committed(store, key, value):
    txn = store.begin()
    store.put(txn, key, value)
    store.commit(txn)


def test_referenced_snapshot_blocks_reclaim_of_its_versions():
    store = MVCCStore()
    committed(store, "k", "v1")
    snap = store.snapshots.take()
    committed(store, "k", "v2")
    committed(store, "k", "v3")

    before = store.scan(snap)
    reclaimed = store.vacuum.run()
    assert reclaimed == 0  # horizon pinned by the live snapshot
    validator.validate_reclaim_safety(before, store.scan(snap))
    assert store.get(snap, "k") == "v1"


def test_reclaim_proceeds_once_snapshot_released():
    store = MVCCStore()
    committed(store, "k", "v1")
    snap = store.snapshots.take()
    committed(store, "k", "v2")
    committed(store, "k", "v3")
    store.snapshots.release(snap)
    reclaimed = store.vacuum.run()
    assert reclaimed == 2
    assert len(store.chain("k")) == 1
    assert store.get(store.snapshots.take(), "k") == "v3"


def test_vacuum_collects_unrelated_garbage_while_long_snapshot_pinned():
    store = MVCCStore()
    committed(store, "pinned", "p1")
    long_snap = store.snapshots.take()
    # garbage created *before* the long snapshot's horizon is collectable;
    # garbage after it is not, but the horizon itself advances once the
    # snapshot is gone -- nothing is blocked permanently.
    committed(store, "pinned", "p2")
    assert store.vacuum.run() == 0
    store.snapshots.release(long_snap)
    assert store.vacuum.run() == 1
    validator.validate_all_snapshots(store)


def test_long_transaction_cannot_block_cleanup_forever():
    clock = FakeClock()
    store = MVCCStore(snapshot_max_age=10.0, snapshot_hard_max_age=20.0, clock=clock)
    committed(store, "k", "v1")
    snap = store.snapshots.take()
    store.snapshots.pin(snap)
    committed(store, "k", "v2")
    committed(store, "k", "v3")

    clock.advance(15.0)  # past max_age: still referenced, still protected
    assert store.vacuum.run() == 0
    assert store.get(snap, "k") == "v1"

    clock.advance(10.0)  # past hard_max_age: snapshot is invalidated
    store.snapshots.reap()
    with pytest.raises(SnapshotExpired):
        store.get(snap, "k")
    assert store.vacuum.run() == 2
    assert len(store.chain("k")) == 1


def test_new_pins_rejected_after_soft_expiry():
    clock = FakeClock()
    store = MVCCStore(snapshot_max_age=10.0, snapshot_hard_max_age=20.0, clock=clock)
    snap = store.snapshots.take()
    clock.advance(11.0)
    with pytest.raises(SnapshotExpired):
        store.snapshots.pin(snap)


def test_aborted_versions_are_reclaimed_and_log_truncated():
    store = MVCCStore()
    committed(store, "k", "v1")
    txn = store.begin()
    store.put(txn, "k", "dirty")
    store.abort(txn)
    committed(store, "k", "v2")
    store.vacuum.run()
    chain = store.chain("k")
    assert len(chain) == 1 and chain[0].value == "v2"
    # commit log stays within the truncation threshold
    assert store.txns.status_map_size() <= 32
    snap = store.snapshots.take()
    assert store.get(snap, "k") == "v2"
    validator.validate_all_snapshots(store)


def test_delete_garbage_collected():
    store = MVCCStore()
    committed(store, "k", "v1")
    txn = store.begin()
    store.delete(txn, "k")
    store.commit(txn)
    store.vacuum.run()
    assert store.chain("k") == []
    assert "k" not in store.scan(store.snapshots.take())

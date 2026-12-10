"""Real memory bounds on slots, snapshots, versions and retention state."""

import pytest

from mvcc import (
    BudgetExhausted,
    MVCCStore,
    SlotsExhausted,
    SnapshotLimitExceeded,
    validator,
)

from .helpers import FakeClock


def test_transaction_slots_are_bounded():
    store = MVCCStore(max_slots=4)
    txns = [store.begin() for _ in range(4)]
    with pytest.raises(SlotsExhausted):
        store.begin()
    store.commit(txns[0])
    store.begin()  # slot freed
    validator.validate_memory_bounds(store)


def test_snapshot_registry_is_bounded():
    clock = FakeClock()
    store = MVCCStore(max_snapshots=2, snapshot_max_age=1e9,
                      snapshot_hard_max_age=1e9, clock=clock)
    s1 = store.snapshots.take()
    s2 = store.snapshots.take()
    store.snapshots.pin(s1)
    store.snapshots.pin(s2)
    with pytest.raises(SnapshotLimitExceeded):
        store.snapshots.take()
    store.snapshots.unpin(s1)
    store.snapshots.take()  # oldest unpinned snapshot is invalidated
    assert store.snapshots.valid_count() <= 2
    validator.validate_memory_bounds(store)


def test_version_budget_enforced_with_backpressure():
    clock = FakeClock()
    store = MVCCStore(max_versions=8, snapshot_max_age=1e9,
                      snapshot_hard_max_age=1e9, clock=clock)
    txn = store.begin()
    store.put(txn, "k", "v0")
    store.commit(txn)
    snap = store.snapshots.take()  # pins the horizon
    store.snapshots.pin(snap)

    with pytest.raises(BudgetExhausted):
        for i in range(1, 40):
            t = store.begin()
            store.put(t, "k", f"v{i}")
            store.commit(t)
    assert store.version_count <= store.max_versions
    validator.validate_memory_bounds(store)


def test_version_budget_stays_bounded_under_vacuum():
    store = MVCCStore(max_versions=64)
    for i in range(500):
        txn = store.begin()
        store.put(txn, f"k{i % 4}", i)
        store.commit(txn)
        if i % 10 == 0:
            store.vacuum.run()
        assert store.version_count <= store.max_versions
    validator.validate_memory_bounds(store)


def test_replication_retention_slots_are_bounded():
    store = MVCCStore(max_replication_slots=2)
    store.register_retention_slot("a", 1)
    store.register_retention_slot("b", 2)
    with pytest.raises(BudgetExhausted):
        store.register_retention_slot("c", 3)
    store.release_retention_slot("a")
    store.register_retention_slot("c", 3)
    validator.validate_memory_bounds(store)


def test_commit_status_map_is_bounded_by_horizon():
    store = MVCCStore()
    for i in range(1000):
        txn = store.begin()
        store.put(txn, f"k{i % 8}", i)
        store.commit(txn)
        if i % 50 == 0:
            store.vacuum.run()
    store.vacuum.run()
    # 1000 committed xids, but the status map was folded into the watermark
    assert store.txns.status_map_size() < 100
    validator.validate_memory_bounds(store)

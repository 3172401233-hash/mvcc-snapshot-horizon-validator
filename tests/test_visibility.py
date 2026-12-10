"""Visibility: one snapshot = exactly one visibility interval."""

from mvcc import MVCCStore, validator


def committed(store, key, value):
    txn = store.begin()
    store.put(txn, key, value)
    store.commit(txn)
    return txn


def test_committed_data_is_visible():
    store = MVCCStore()
    committed(store, "k1", "v1")
    snap = store.snapshots.take()
    assert store.get(snap, "k1") == "v1"
    validator.validate_all_snapshots(store)


def test_uncommitted_data_is_never_visible():
    store = MVCCStore()
    txn = store.begin()
    store.put(txn, "k2", "dirty")
    snap = store.snapshots.take()
    assert store.get(snap, "k2") is None
    store.commit(txn)
    # snapshot taken before the commit still must not see it
    assert store.get(snap, "k2") is None
    fresh = store.snapshots.take()
    assert store.get(fresh, "k2") == "dirty"
    validator.validate_all_snapshots(store)


def test_aborted_data_is_never_visible():
    store = MVCCStore()
    txn = store.begin()
    store.put(txn, "k3", "abortme")
    store.abort(txn)
    snap = store.snapshots.take()
    assert store.get(snap, "k3") is None
    validator.validate_all_snapshots(store)


def test_future_versions_are_invisible():
    store = MVCCStore()
    snap = store.snapshots.take()
    committed(store, "k4", "future")
    assert store.get(snap, "k4") is None
    fresh = store.snapshots.take()
    assert store.get(fresh, "k4") == "future"
    validator.validate_all_snapshots(store)


def test_in_flight_at_snapshot_time_stays_invisible_after_commit():
    store = MVCCStore()
    long_txn = store.begin()
    snap = store.snapshots.take()  # long_txn is in the active set
    store.put(long_txn, "k5", "late")
    store.commit(long_txn)
    assert store.get(snap, "k5") is None
    fresh = store.snapshots.take()
    assert store.get(fresh, "k5") == "late"
    validator.validate_all_snapshots(store)


def test_delete_visibility_across_snapshots():
    store = MVCCStore()
    committed(store, "k6", "v6")
    old_snap = store.snapshots.take()
    txn = store.begin()
    store.delete(txn, "k6")
    store.commit(txn)
    assert store.get(old_snap, "k6") == "v6"
    fresh = store.snapshots.take()
    assert store.get(fresh, "k6") is None
    validator.validate_all_snapshots(store)


def test_update_visibility_across_snapshots():
    store = MVCCStore()
    committed(store, "k7", "old")
    old_snap = store.snapshots.take()
    committed(store, "k7", "new")
    assert store.get(old_snap, "k7") == "old"
    fresh = store.snapshots.take()
    assert store.get(fresh, "k7") == "new"
    validator.validate_all_snapshots(store)


def test_snapshot_interval_is_fixed_at_creation():
    store = MVCCStore()
    committed(store, "a", 1)
    snap = store.snapshots.take()
    before = store.scan(snap)
    committed(store, "b", 2)
    committed(store, "a", 99)
    after = store.scan(snap)
    assert before == after == {"a": 1}
    validator.validate_all_snapshots(store)

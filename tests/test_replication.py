"""Replication: the same snapshot returns the same rows on both sides."""

from mvcc import LogStream, MVCCStore, Primary, Replica, validator


def make_pair(**kwargs):
    stream = LogStream()
    primary_store = MVCCStore(**kwargs)
    replica_store = MVCCStore(**kwargs)
    primary = Primary(primary_store, stream)
    replica = Replica(replica_store, stream, primary_vacuum=primary_store.vacuum)
    return primary, replica


def committed(store, key, value):
    txn = store.begin()
    store.put(txn, key, value)
    store.commit(txn)


def test_exported_snapshot_matches_on_primary_and_replica():
    primary, replica = make_pair()
    store = primary.store
    for i in range(10):
        committed(store, f"k{i}", f"v{i}")

    exported = primary.export_snapshot()
    replica_snap = replica.open_exported(exported)

    validator.validate_primary_replica(store, replica.store, replica_snap)
    assert replica.scan(replica_snap) == store.scan(exported.snapshot)
    primary.close_export(exported)


def test_export_uses_one_horizon_under_concurrent_long_txn():
    primary, replica = make_pair()
    store = primary.store
    committed(store, "a", 1)

    long_txn = store.begin()  # in flight when the snapshot is exported
    exported = primary.export_snapshot()

    store.put(long_txn, "b", 2)
    store.commit(long_txn)  # commits *after* the export
    committed(store, "c", 3)  # future relative to the snapshot

    replica_snap = replica.open_exported(exported)
    expected = {"a": 1}
    assert store.scan(exported.snapshot) == expected
    assert replica.scan(replica_snap) == expected
    validator.validate_primary_replica(store, replica.store, replica_snap)

    # a fresh snapshot sees everything, on both sides
    fresh_export = primary.export_snapshot()
    fresh_replica_snap = replica.open_exported(fresh_export)
    assert replica.scan(fresh_replica_snap) == {"a": 1, "b": 2, "c": 3}
    validator.validate_primary_replica(store, replica.store, fresh_replica_snap)
    primary.close_export(exported)
    primary.close_export(fresh_export)


def test_export_pins_vacuum_horizon_until_closed():
    primary, replica = make_pair()
    store = primary.store
    committed(store, "k", "v1")
    exported = primary.export_snapshot()
    committed(store, "k", "v2")
    committed(store, "k", "v3")

    assert store.vacuum.run() == 0  # retention slot pins the horizon
    replica_snap = replica.open_exported(exported)
    assert replica.get(replica_snap, "k") == "v1"
    validator.validate_primary_replica(store, replica.store, replica_snap)

    primary.close_export(exported)
    store.snapshots.reap()
    assert store.vacuum.run() == 2
    assert len(store.chain("k")) == 1


def test_replica_applies_updates_and_deletes_identically():
    primary, replica = make_pair()
    store = primary.store
    committed(store, "x", 1)
    committed(store, "y", 2)
    txn = store.begin()
    store.delete(txn, "x")
    store.commit(txn)
    committed(store, "y", 20)

    exported = primary.export_snapshot()
    replica_snap = replica.open_exported(exported)
    assert replica.scan(replica_snap) == {"y": 20}
    validator.validate_primary_replica(store, replica.store, replica_snap)
    primary.close_export(exported)


def test_aborted_transactions_never_reach_replica():
    primary, replica = make_pair()
    store = primary.store
    committed(store, "ok", 1)
    txn = store.begin()
    store.put(txn, "bad", 99)
    store.abort(txn)

    exported = primary.export_snapshot()
    replica_snap = replica.open_exported(exported)
    assert replica.scan(replica_snap) == {"ok": 1}
    assert replica.store.chain("bad") == []
    validator.validate_primary_replica(store, replica.store, replica_snap)
    primary.close_export(exported)

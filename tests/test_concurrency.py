"""Threaded smoke test: long transactions, vacuum and replication running
concurrently must not violate any invariant."""

import threading
import time

from mvcc import (
    BudgetExhausted,
    LogStream,
    MVCCStore,
    Primary,
    Replica,
    SlotsExhausted,
    SnapshotExpired,
    WriteConflict,
    validator,
)


def test_concurrent_long_txn_vacuum_replication():
    stream = LogStream()
    primary_store = MVCCStore(
        max_slots=32,
        max_snapshots=32,
        max_versions=5_000,
        snapshot_max_age=0.3,
        snapshot_hard_max_age=0.6,
    )
    replica_store = MVCCStore(max_versions=10_000)
    primary = Primary(primary_store, stream)
    replica = Replica(replica_store, stream, primary_vacuum=primary_store.vacuum)
    stop = threading.Event()
    errors = []

    def guard(fn):
        def wrapper():
            while not stop.is_set():
                try:
                    fn()
                except (SnapshotExpired, WriteConflict, SlotsExhausted, BudgetExhausted):
                    pass  # expected backpressure from the bounded structures
                except Exception as exc:  # noqa: BLE001
                    errors.append(exc)
                    stop.set()

        return wrapper

    def writer():
        txn = primary_store.begin()
        key = f"k{threading.get_ident() % 8}"
        try:
            primary_store.put(txn, key, time.monotonic_ns())
            primary_store.commit(txn)
        except (WriteConflict, BudgetExhausted):
            primary_store.abort(txn)

    def long_reader():
        snap = primary_store.snapshots.take()
        for _ in range(20):
            primary_store.scan(snap)
            time.sleep(0.005)
        primary_store.snapshots.release(snap)

    def vacuum_loop():
        primary_store.vacuum.run()
        replica_store.vacuum.run()
        time.sleep(0.002)

    def replicator():
        replica.catch_up()
        time.sleep(0.002)

    def export_checker():
        exported = primary.export_snapshot()
        replica_snap = replica.open_exported(exported)
        validator.validate_primary_replica(primary_store, replica_store, replica_snap)
        validator.validate_all_snapshots(primary_store)
        primary.close_export(exported)
        time.sleep(0.01)

    threads = [threading.Thread(target=guard(writer)) for _ in range(3)]
    threads += [
        threading.Thread(target=guard(long_reader)),
        threading.Thread(target=guard(vacuum_loop)),
        threading.Thread(target=guard(replicator)),
        threading.Thread(target=guard(export_checker)),
    ]
    for t in threads:
        t.start()
    time.sleep(1.5)
    stop.set()
    for t in threads:
        t.join(timeout=5)

    assert not errors, f"invariant violations: {errors!r}"
    replica.catch_up()
    validator.validate_memory_bounds(primary_store)
    validator.validate_memory_bounds(replica_store)

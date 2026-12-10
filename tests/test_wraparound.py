"""XID wraparound: old committed data must never look like future data."""

from mvcc import MVCCStore, validator


def test_wraparound_preserves_visibility():
    store = MVCCStore(xid_modulus=8)
    committed = {}
    # allocate well past one full wrap of the raw xid space
    for i in range(40):
        txn = store.begin()
        store.put(txn, f"k{i}", i)
        store.commit(txn)
        committed[f"k{i}"] = i
    # raw ids have been reused several times by now
    raws = [store.allocator.raw(x) for x in range(1, 40)]
    assert len(set(raws)) < 40

    snap = store.snapshots.take()
    assert store.scan(snap) == committed
    validator.validate_all_snapshots(store)


def test_old_version_not_mistaken_for_future_after_wrap():
    store = MVCCStore(xid_modulus=8)
    txn = store.begin()
    store.put(txn, "hot", "gen0")
    store.commit(txn)
    old_snap = store.snapshots.take()

    # burn through several wraps, updating the same key each round
    for round_no in range(1, 6):
        txn = store.begin()
        store.put(txn, "hot", f"gen{round_no}")
        store.commit(txn)
        for _ in range(8):
            t = store.begin()
            store.commit(t)

    # the pre-wrap snapshot still sees the pre-wrap value
    assert store.get(old_snap, "hot") == "gen0"
    fresh = store.snapshots.take()
    assert store.get(fresh, "hot") == "gen5"

    # vacuum across the wrap boundary keeps exactly what snapshots need
    store.vacuum.run()
    assert store.get(old_snap, "hot") == "gen0"
    store.snapshots.release(old_snap)
    store.vacuum.run()
    assert len(store.chain("hot")) == 1
    assert store.get(store.snapshots.take(), "hot") == "gen5"
    validator.validate_all_snapshots(store)


def test_commit_log_truncation_is_wrap_safe():
    store = MVCCStore(xid_modulus=8)
    for i in range(64):
        txn = store.begin()
        store.put(txn, f"k{i % 4}", i)
        store.commit(txn)
    store.vacuum.run()
    snap = store.snapshots.take()
    assert store.scan(snap) == {"k0": 60, "k1": 61, "k2": 62, "k3": 63}
    # status map was folded into the watermark, not grown unboundedly
    assert store.txns.status_map_size() <= 8
    validator.validate_all_snapshots(store)

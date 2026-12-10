# mvcc-snapshot-horizon-validator

An MVCC snapshot/horizon engine plus an invariant validator, built to
keep snapshot history watermarks and transaction visibility from
diverging when long transactions, replication snapshot export and
vacuum run concurrently.

## The failure modes addressed

1. A read-only snapshot still referenced by an active query was judged
   reclaimable -> vacuum horizon now folds in the xmin of every valid,
   referenced snapshot, and snapshots are reference counted.
2. After commit-sequence wraparound, old versions were mistaken for
   future data -> xids are allocated from a small wrapping raw space but
   always compared as epoch-extended 64-bit values (`mvcc/xid.py`).
3. Replicas exported snapshots with a different horizon -> the exported
   snapshot carries its single visibility interval (xmin, xmax, active)
   to the replica, pinned by a retention slot on the primary
   (`mvcc/replication.py`).

## Invariants enforced

- One snapshot = exactly one visibility interval, fixed at creation.
- Uncommitted transactions and future versions are never visible.
- Versions still referenced by a valid snapshot are never reclaimed.
- Primary and replica return identical rows for the same snapshot.
- Real memory bounds: transaction slots, active snapshots, rollback
  versions and replication retention slots are all capped, with
  backpressure (`SlotsExhausted`, `SnapshotLimitExceeded`,
  `BudgetExhausted`) instead of unbounded growth.
- Long transactions cannot block cleanup forever: snapshots have a
  bounded lifetime (soft expiry rejects new pins, hard expiry
  invalidates), so the vacuum horizon always advances within
  `hard_max_age`.

## Layout

- `mvcc/xid.py` - wraparound-safe xid allocator (epoch-extended ids)
- `mvcc/txn.py` - bounded transaction slots + commit-status log with
  watermark truncation
- `mvcc/snapshot.py` - snapshot registry: refcounting, expiry, horizon
- `mvcc/store.py` - version chains, visibility, version budget
- `mvcc/vacuum.py` - horizon computation and garbage collection
- `mvcc/replication.py` - commit stream, replica, snapshot export
- `mvcc/validator.py` - invariant checks used by tests and benchmarks
- `tests/` - correctness tests for every failure mode and invariant
- `bench/benchmark.py` - performance gate

## Running

```sh
python3 -m pytest tests/        # correctness suite
python3 -m bench.benchmark      # performance gate
```

The performance gate verifies: snapshot switch <= 5 s, loaded
throughput >= 80% of baseline, P95 regression <= 20%, and memory bounds
holding throughout the run. It interleaves baseline/loaded rounds and
compares medians so a noisy machine cannot fail the gate.

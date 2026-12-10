"""Performance gate for the snapshot-horizon engine.

Verifies the operational constraints:
  * snapshot switch completes in <= 5 s;
  * throughput with vacuum + replication + snapshot switching stays
    >= 80% of the baseline;
  * P95 read latency increases by <= 20% over baseline;
  * memory bounds hold for the whole run.

Usage: python3 -m bench.benchmark [--duration 2.0]
"""

from __future__ import annotations

import argparse
import random
import statistics
import sys
import time

from mvcc import LogStream, MVCCStore, Primary, Replica, SnapshotExpired, validator

KEYS = 200
READS_PER_SWITCH = 25
MAINTENANCE_INTERVAL = 2000
REPLICA_VACUUM_INTERVAL = 10_000


def percentile(samples, pct):
    ordered = sorted(samples)
    rank = max(0, min(len(ordered) - 1, int(pct / 100 * len(ordered))))
    return ordered[rank]


def run_phase(duration, loaded, seed=42):
    rng = random.Random(seed)
    stream = LogStream()
    store = MVCCStore(
        max_versions=20_000, snapshot_max_age=30.0, snapshot_hard_max_age=60.0
    )
    primary = None
    replica = None
    if loaded:
        replica_store = MVCCStore(max_versions=40_000)
        primary = Primary(store, stream)
        replica = Replica(replica_store, stream, primary_vacuum=store.vacuum)

    for i in range(KEYS):
        txn = store.begin()
        store.put(txn, f"k{i}", i)
        store.commit(txn)

    latencies = []
    switch_times = []
    ops = 0
    max_versions_seen = 0
    deadline = time.monotonic() + duration
    snap = store.snapshots.take()
    reads_since_switch = 0

    while time.monotonic() < deadline:
        if reads_since_switch >= READS_PER_SWITCH:
            start = time.monotonic()
            store.snapshots.release(snap)
            snap = store.snapshots.take()
            switch_times.append(time.monotonic() - start)
            reads_since_switch = 0
        if rng.random() < 0.9:
            key = f"k{rng.randrange(KEYS)}"
            start = time.monotonic()
            try:
                store.get(snap, key)
            except SnapshotExpired:
                snap = store.snapshots.take()
            latencies.append(time.monotonic() - start)
            reads_since_switch += 1
        else:
            txn = store.begin()
            store.put(txn, f"k{rng.randrange(KEYS)}", rng.randrange(1 << 30))
            store.commit(txn)
        ops += 1
        if loaded and ops % MAINTENANCE_INTERVAL == 0:
            store.vacuum.run()
            replica.catch_up()
        if loaded and ops % REPLICA_VACUUM_INTERVAL == 0:
            replica.store.vacuum.run()
        max_versions_seen = max(max_versions_seen, store.version_count)

    report = {
        "qps": ops / duration,
        "p95": percentile(latencies, 95) if latencies else 0.0,
        "max_switch": max(switch_times) if switch_times else 0.0,
        "max_versions": max_versions_seen,
    }
    if loaded:
        validator.validate_memory_bounds(store)
        validator.validate_memory_bounds(replica.store)
        validator.validate_all_snapshots(store)
    return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=1.5)
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args()

    # interleave baseline/loaded rounds and compare medians so that a
    # noisy machine cannot fail the gate
    baseline_runs, loaded_runs = [], []
    for round_no in range(args.rounds):
        baseline_runs.append(run_phase(args.duration, loaded=False, seed=42 + round_no))
        loaded_runs.append(run_phase(args.duration, loaded=True, seed=42 + round_no))

    def median_of(runs, key):
        return statistics.median(r[key] for r in runs)

    baseline = {k: median_of(baseline_runs, k) for k in baseline_runs[0]}
    loaded = {k: median_of(loaded_runs, k) for k in loaded_runs[0]}
    max_switch = max(r["max_switch"] for r in loaded_runs)
    max_versions = max(r["max_versions"] for r in loaded_runs)

    qps_ratio = loaded["qps"] / baseline["qps"]
    p95_ratio = (loaded["p95"] / baseline["p95"]) if baseline["p95"] else 1.0

    print(f"baseline: qps={baseline['qps']:.0f} p95={baseline['p95']*1e6:.0f}us")
    print(f"loaded:   qps={loaded['qps']:.0f} p95={loaded['p95']*1e6:.0f}us")
    print(f"qps ratio:  {qps_ratio:.2%} (require >= 80%)")
    print(f"p95 ratio:  {p95_ratio:.2f}x (require <= 1.20x)")
    print(f"max switch: {max_switch*1e3:.2f}ms (require <= 5000ms)")
    print(f"max versions held: {max_versions} (cap 20000)")

    failures = []
    if qps_ratio < 0.80:
        failures.append("throughput below 80% of baseline")
    if p95_ratio > 1.20:
        failures.append("P95 regression above 20%")
    if max_switch > 5.0:
        failures.append("snapshot switch above 5s")
    if max_versions > 20_000:
        failures.append("version budget exceeded")

    if failures:
        print("FAILED: " + "; ".join(failures))
        return 1
    print("OK: all performance constraints satisfied")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Vacuum: horizon computation and garbage collection.

The reclaim horizon is

    min( xmin of every valid snapshot,
         xid of every replication retention slot,
         next xid )

A version is garbage at horizon H iff no valid snapshot (now or in the
future) can ever see it:

  * its creator aborted and the abort is below H -- the version never
    existed for any committed reader; or
  * it was deleted/superseded by a committed xid below H -- every valid
    snapshot has xmin >= H, so the deleting xid is below the snapshot's
    interval and the version is invisible to all of them.

After a pass, the commit-status log is truncated at H, which keeps the
status map and the rollback history bounded even under a forever-growing
xid stream.
"""

from __future__ import annotations

from .txn import ABORTED, ACTIVE, COMMITTED


class Vacuum:
    def __init__(self, store, track_local: bool = True):
        self.store = store
        self.track_local = track_local
        self.last_horizon = 0
        self.total_reclaimed = 0
        # extra callables -> xid, e.g. a replica tracking its primary
        self.extra_horizons: list = []

    def horizon(self) -> int:
        store = self.store
        horizon = None
        if self.track_local:
            horizon = store.txns.next_xid()
            snap_horizon = store.snapshots.horizon()
            if snap_horizon is not None:
                horizon = min(horizon, snap_horizon)
            for slot_horizon in store.retention_horizons():
                horizon = min(horizon, slot_horizon)
        for source in self.extra_horizons:
            source_horizon = source()
            horizon = (
                source_horizon if horizon is None else min(horizon, source_horizon)
            )
        if horizon is None:
            return 0  # no horizon information: reclaim nothing
        return horizon

    def run(self) -> int:
        store = self.store
        with store.lock:
            horizon = self.horizon()
            # vacuum holds the store lock, so commits cannot interleave:
            # read the live status structures instead of copying them
            status_map = store.txns._status
            committed_below = store.txns._committed_below
            active = store.txns._active

            def status_of(xid):
                if xid in active:
                    return ACTIVE
                status = status_map.get(xid)
                if status is not None:
                    return status
                return COMMITTED if xid < committed_below else ACTIVE

            reclaimed = 0
            for key in list(store._data.keys()):
                chain = store._data[key]
                garbage = sum(
                    1 for v in chain if self._is_garbage(v, horizon, status_of)
                )
                if garbage == 0:
                    continue  # fast path: nothing to reclaim in this chain
                kept = [
                    v for v in chain if not self._is_garbage(v, horizon, status_of)
                ]
                reclaimed += garbage
                for ver in kept:
                    if (
                        ver.xmax is not None
                        and ver.xmax < horizon
                        and status_of(ver.xmax) == ABORTED
                    ):
                        ver.xmax = None
                if kept:
                    store._data[key] = kept
                else:
                    del store._data[key]
            store._version_count -= reclaimed
            if store.txns.status_map_size() > 32:
                store.txns.truncate(horizon)
            self.last_horizon = horizon
            self.total_reclaimed += reclaimed
            return reclaimed

    def _is_garbage(self, ver, horizon: int, status_of) -> bool:
        xmin_status = status_of(ver.xmin)
        if xmin_status == ABORTED and ver.xmin < horizon:
            return True
        if xmin_status != COMMITTED:
            return False  # in-flight creator: hands off
        if ver.xmax is None:
            return False
        if ver.xmax >= horizon:
            return False
        return status_of(ver.xmax) == COMMITTED

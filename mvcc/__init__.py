"""MVCC snapshot-horizon engine.

Guarantees:
  * every snapshot corresponds to exactly one visibility interval;
  * uncommitted transactions and future versions are never visible;
  * versions still referenced by a valid snapshot are never reclaimed;
  * primary and replica return identical results for the same snapshot;
  * transaction slots, active snapshots, rollback versions and
    replication retention state all have real memory bounds;
  * long transactions cannot block cleanup forever (bounded snapshot
    lifetime with hard invalidation).
"""

from .errors import (
    BudgetExhausted,
    MVCCError,
    NotActive,
    SlotsExhausted,
    SnapshotExpired,
    SnapshotLimitExceeded,
    WriteConflict,
)
from .replication import LogStream, Primary, Replica
from .snapshot import Snapshot
from .store import MVCCStore
from .txn import Transaction

__all__ = [
    "BudgetExhausted",
    "LogStream",
    "MVCCError",
    "MVCCStore",
    "NotActive",
    "Primary",
    "Replica",
    "SlotsExhausted",
    "Snapshot",
    "SnapshotExpired",
    "SnapshotLimitExceeded",
    "Transaction",
    "WriteConflict",
]

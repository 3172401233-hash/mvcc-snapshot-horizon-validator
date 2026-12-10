"""Error types for the MVCC snapshot-horizon engine."""


class MVCCError(Exception):
    """Base class for all engine errors."""


class SlotsExhausted(MVCCError):
    """Transaction slot table is full (bounded memory)."""


class SnapshotLimitExceeded(MVCCError):
    """No snapshot slot is free and none can be invalidated."""


class SnapshotExpired(MVCCError):
    """Snapshot outlived its allowed lifetime and was invalidated."""


class BudgetExhausted(MVCCError):
    """Version/rollback budget is exhausted even after inline vacuum."""


class WriteConflict(MVCCError):
    """First-writer-wins conflict on a key."""


class NotActive(MVCCError):
    """Transaction is not in an active state."""

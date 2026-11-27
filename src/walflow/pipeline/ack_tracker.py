"""Ack tracker: computes the highest WAL position that is *safe* to acknowledge.

The problem
-----------
Events are delivered in parallel (partitions x sinks) so acknowledgements arrive
out of order. But Postgres only understands "I have durably processed everything
up to LSN X". If we confirmed X while an earlier event were still undelivered and
then crashed, that event would be lost forever (the slot would not replay it).

The rule
--------
Transactions are registered in commit order. A transaction is *complete* once it
has been committed (we have seen its Commit message, so its event count is final)
and every delivery it spawned has been acknowledged. The safe LSN is the
``end_lsn`` of the longest *prefix* of complete transactions: a gap anywhere
blocks everything after it. This is the "low watermark" technique used by stream
processors (Flink, Kafka consumers committing offsets, ...).
"""

from __future__ import annotations

from collections import deque


class Tx:
    """Handle for one in-flight transaction."""

    __slots__ = ("closed", "dead", "end_lsn", "pending")

    def __init__(self) -> None:
        self.pending = 0
        self.closed = False
        self.end_lsn = 0
        self.dead = False


class AckTracker:
    def __init__(self, initial_lsn: int = 0) -> None:
        self._txs: deque[Tx] = deque()
        self.safe_lsn = initial_lsn
        self.pending_total = 0

    # -- producer side (the ingest loop) ---------------------------------------------
    def begin(self) -> Tx:
        tx = Tx()
        self._txs.append(tx)
        return tx

    def add(self, tx: Tx, n: int = 1) -> None:
        """Register ``n`` deliveries (event x sink) that must be acked before ``tx`` completes."""
        tx.pending += n
        self.pending_total += n

    def commit(self, tx: Tx, end_lsn: int) -> None:
        """The transaction's Commit message has been seen: its delivery count is final."""
        tx.closed = True
        tx.end_lsn = end_lsn
        self._advance()

    # -- consumer side (sink workers) ---------------------------------------------------
    def ack(self, tx: Tx, n: int = 1) -> None:
        tx.pending -= n
        self.pending_total -= n
        if tx.pending < 0 or self.pending_total < 0:  # pragma: no cover - programming error
            raise RuntimeError("ack tracker underflow: acked more deliveries than were registered")
        self._advance()

    # -- housekeeping ---------------------------------------------------------------------
    def advance_idle(self, lsn: int) -> None:
        """Nothing is in flight: the server's reported WAL end is safe to acknowledge.

        This lets Postgres recycle WAL even when the changes were all for tables we do
        not capture (otherwise an idle slot would pin WAL forever).
        """
        if not self._txs and lsn > self.safe_lsn:
            self.safe_lsn = lsn

    def discard_open(self) -> int:
        """Forget transactions that never committed (the connection dropped mid-transaction).

        The server will resend them from the start after we reconnect. Deliveries already
        handed to sinks may still be acked later; those acks only adjust the counters.
        """
        kept: deque[Tx] = deque()
        dropped = 0
        for tx in self._txs:
            if tx.closed:
                kept.append(tx)
            else:
                tx.dead = True
                dropped += 1
        self._txs = kept
        return dropped

    def is_idle(self) -> bool:
        return not self._txs

    @property
    def open_transactions(self) -> int:
        return len(self._txs)

    def _advance(self) -> None:
        txs = self._txs
        while txs and txs[0].closed and txs[0].pending == 0:
            tx = txs.popleft()
            if tx.end_lsn > self.safe_lsn:
                self.safe_lsn = tx.end_lsn

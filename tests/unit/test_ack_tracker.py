import random

from hypothesis import given, settings
from hypothesis import strategies as st

from walflow.pipeline.ack_tracker import AckTracker


def test_single_transaction_advances_after_all_acks():
    t = AckTracker()
    tx = t.begin()
    t.add(tx, 2)
    t.commit(tx, 100)
    assert t.safe_lsn == 0  # two deliveries outstanding
    t.ack(tx)
    assert t.safe_lsn == 0
    t.ack(tx)
    assert t.safe_lsn == 100 and t.is_idle()


def test_out_of_order_acks_never_skip_a_gap():
    t = AckTracker()
    a, b, c = t.begin(), t.begin(), t.begin()
    for tx, lsn in ((a, 10), (b, 20), (c, 30)):
        t.add(tx)
        t.commit(tx, lsn)
    t.ack(c)  # later transactions finish first...
    t.ack(b)
    assert t.safe_lsn == 0  # ...but the *first* is still pending, so nothing may be confirmed
    t.ack(a)
    assert t.safe_lsn == 30  # now the whole prefix is complete


def test_transaction_with_no_deliveries_still_advances():
    # e.g. all of its events were filtered out / no sink matched
    t = AckTracker()
    tx = t.begin()
    t.commit(tx, 50)
    assert t.safe_lsn == 50


def test_open_transaction_blocks_even_if_zero_pending():
    t = AckTracker()
    tx = t.begin()
    t.add(tx)
    t.ack(tx)  # all delivered so far, but the commit has not arrived: count not final
    assert t.safe_lsn == 0
    t.commit(tx, 9)
    assert t.safe_lsn == 9


def test_advance_idle_only_when_nothing_in_flight():
    t = AckTracker()
    tx = t.begin()
    t.advance_idle(500)
    assert t.safe_lsn == 0  # a transaction is open: not safe
    t.commit(tx, 40)
    t.advance_idle(500)
    assert t.safe_lsn == 500
    t.advance_idle(100)
    assert t.safe_lsn == 500  # never goes backwards


def test_discard_open_drops_only_uncommitted_and_late_acks_are_harmless():
    t = AckTracker()
    done, partial = t.begin(), t.begin()
    t.add(done)
    t.commit(done, 10)
    t.add(partial, 3)  # connection dropped before Commit
    assert t.discard_open() == 1
    t.ack(partial, 3)  # in-flight deliveries from the dead session still complete
    assert t.pending_total == 1 and t.safe_lsn == 0
    t.ack(done)
    assert t.safe_lsn == 10 and t.pending_total == 0


@settings(max_examples=300, deadline=None)
@given(
    sizes=st.lists(st.integers(min_value=0, max_value=5), min_size=1, max_size=25),
    seed=st.integers(),
)
def test_property_safe_lsn_is_exactly_the_complete_prefix(sizes, seed):
    """For ANY interleaving of acks: the safe LSN never passes an incomplete transaction,
    never goes backwards, and ends at the last transaction once everything is acked."""
    rng = random.Random(seed)
    t = AckTracker()
    txs = []
    for i, n in enumerate(sizes):
        tx = t.begin()
        t.add(tx, n)
        t.commit(tx, (i + 1) * 10)
        txs.append((tx, n))

    remaining = [tx for tx, n in txs for _ in range(n)]
    rng.shuffle(remaining)
    outstanding = {id(tx): n for tx, n in txs}
    last = 0
    for tx in remaining:
        t.ack(tx)
        outstanding[id(tx)] -= 1
        # model: end_lsn of the longest prefix whose transactions all have 0 outstanding
        expected = 0
        for i, (txi, _) in enumerate(txs):
            if outstanding[id(txi)] != 0:
                break
            expected = (i + 1) * 10
        assert t.safe_lsn == expected
        assert t.safe_lsn >= last
        last = t.safe_lsn
    assert t.safe_lsn == len(sizes) * 10 and t.pending_total == 0

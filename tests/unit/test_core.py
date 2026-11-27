from datetime import UTC, datetime

import pytest

from walflow.core.events import Event, pg_timestamp_to_datetime
from walflow.core.lsn import format_lsn, parse_lsn


@pytest.mark.parametrize("text", ["0/0", "0/16B3A58", "16/B374D848", "FFFFFFFF/FFFFFFFF"])
def test_lsn_round_trip(text):
    assert format_lsn(parse_lsn(text)) == text


def test_lsn_ordering_matches_integer_ordering():
    assert parse_lsn("1/0") > parse_lsn("0/FFFFFFFF")


def test_event_json_round_trip_preserves_identity():
    ev = Event(
        op="u", schema="public", table="orders", key={"id": 1}, before={"id": 1, "s": "a"},
        after={"id": 1, "s": "b"}, lsn=parse_lsn("0/1234"), seq=5, txid=9,
        commit_ts=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC), schema_version=3, unchanged=("blob",),
    )  # fmt: skip
    again = Event.from_json(ev.to_json())
    assert again.id == ev.id == "0/1234:5"
    assert (again.op, again.key, again.before, again.after) == (ev.op, ev.key, ev.before, ev.after)
    assert again.commit_ts == ev.commit_ts and again.unchanged == ("blob",) and again.schema_version == 3


def test_pg_epoch_conversion():
    assert pg_timestamp_to_datetime(0) == datetime(2000, 1, 1, tzinfo=UTC)

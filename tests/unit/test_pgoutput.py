import pytest

from tests import helpers as h
from walflow.core.errors import ProtocolError
from walflow.source.pgoutput import PgOutputDecoder, TxBegin, TxCommit

ORDERS = (
    16400,
    "public",
    "orders",
    [("id", h.INT4, True), ("status", h.TEXT, False), ("total", h.NUMERIC, False)],
)


def feed(dec: PgOutputDecoder, *msgs: bytes):
    out = []
    for m in msgs:
        out.extend(dec.decode(m))
    return out


@pytest.fixture
def dec() -> PgOutputDecoder:
    d = PgOutputDecoder()
    d.decode(h.relation(*ORDERS))
    return d


def test_transaction_envelope_and_event_ids(dec):
    items = feed(
        dec,
        h.begin(0x1000, xid=7),
        h.insert(16400, [1, "new", "9.99"]),
        h.insert(16400, [2, "new", "5.00"]),
        h.commit(0x1000, 0x1010),
    )
    begin, e1, e2, commit = items
    assert isinstance(begin, TxBegin) and begin.xid == 7 and begin.final_lsn == 0x1000
    assert isinstance(commit, TxCommit) and commit.end_lsn == 0x1010
    assert (e1.op, e1.key, e1.after) == ("c", {"id": 1}, {"id": 1, "status": "new", "total": "9.99"})
    assert e1.id == "0/1000:0" and e2.id == "0/1000:1"  # deterministic, per-transaction sequence
    assert e1.before is None and e1.txid == 7


def test_seq_resets_per_transaction(dec):
    items = feed(
        dec,
        h.begin(0x10), h.insert(16400, [1, "a", "1"]), h.commit(0x10, 0x20),
        h.begin(0x30), h.insert(16400, [2, "b", "2"]), h.commit(0x30, 0x40),
    )  # fmt: skip
    ids = [i.id for i in items if hasattr(i, "id")]
    assert ids == ["0/10:0", "0/30:0"]


def test_numeric_stays_string_and_int_is_int(dec):
    (_, e, _) = feed(
        dec, h.begin(1), h.insert(16400, [5, "x", "12345678901234567890.123456789"]), h.commit(1, 2)
    )
    assert e.after["id"] == 5 and isinstance(e.after["id"], int)
    assert e.after["total"] == "12345678901234567890.123456789"


def test_update_with_old_key_tuple_carries_both_images(dec):
    # PK changed 1 -> 9: server sends old KEY tuple ('K') and new tuple
    (_, e, _) = feed(
        dec, h.begin(1),
        h.update(16400, [9, "paid", "1"], old=[1, None, None], old_kind="K"),
        h.commit(1, 2),
    )  # fmt: skip
    assert e.op == "u"
    assert e.key == {"id": 9}  # key reflects the row's identity *after* the update
    assert e.before["id"] == 1  # ...and the old key is available for consumers


def test_update_with_replica_identity_full_has_full_before(dec):
    (_, e, _) = feed(
        dec, h.begin(1),
        h.update(16400, [1, "paid", "2"], old=[1, "new", "1"], old_kind="O"),
        h.commit(1, 2),
    )  # fmt: skip
    assert e.before == {"id": 1, "status": "new", "total": "1"}
    assert e.after == {"id": 1, "status": "paid", "total": "2"}


def test_update_without_old_tuple(dec):
    (_, e, _) = feed(dec, h.begin(1), h.update(16400, [1, "paid", "2"]), h.commit(1, 2))
    assert e.before is None and e.key == {"id": 1}


def test_delete_uses_old_key(dec):
    (_, e, _) = feed(dec, h.begin(1), h.delete(16400, [3, None, None], "K"), h.commit(1, 2))
    assert e.op == "d" and e.key == {"id": 3} and e.after is None
    assert e.before == {"id": 3, "status": None, "total": None}


def test_unchanged_toast_columns_are_listed_not_sent(dec):
    (_, e, _) = feed(dec, h.begin(1), h.update(16400, [1, h.UNCHANGED, "7"]), h.commit(1, 2))
    assert e.unchanged == ("status",)
    assert "status" not in e.after
    assert e.after == {"id": 1, "total": "7"}


def test_unchanged_key_column_falls_back_to_old_tuple():
    d = PgOutputDecoder()
    d.decode(h.relation(1, "public", "t", [("id", h.INT4, True), ("v", h.TEXT, False)]))
    (_, e, _) = feed(
        d, h.begin(1), h.update(1, [h.UNCHANGED, "x"], old=[5, "y"], old_kind="O"), h.commit(1, 2)
    )
    assert e.key == {"id": 5}


def test_null_and_bool_and_float_and_jsonb():
    d = PgOutputDecoder()
    d.decode(
        h.relation(
            2,
            "public",
            "m",
            [
                ("id", h.INT4, True),
                ("ok", h.BOOL, False),
                ("f", h.FLOAT8, False),
                ("j", h.JSONB, False),
                ("n", h.TEXT, False),
            ],
        )
    )
    (_, e, _) = feed(d, h.begin(1), h.insert(2, [1, "t", "1.5", '{"a": [1, 2]}', None]), h.commit(1, 2))
    assert e.after == {"id": 1, "ok": True, "f": 1.5, "j": {"a": [1, 2]}, "n": None}


def test_float_nan_is_preserved_as_text():
    d = PgOutputDecoder()
    d.decode(h.relation(2, "public", "m", [("id", h.INT4, True), ("f", h.FLOAT8, False)]))
    (_, e, _) = feed(d, h.begin(1), h.insert(2, [1, "NaN"]), h.commit(1, 2))
    assert e.after["f"] == "NaN"


def test_truncate_emits_one_event_per_relation():
    d = PgOutputDecoder()
    d.decode(h.relation(1, "public", "a", [("id", h.INT4, True)]))
    d.decode(h.relation(2, "public", "b", [("id", h.INT4, True)]))
    items = feed(d, h.begin(5), h.truncate([1, 2]), h.commit(5, 6))
    evs = [i for i in items if hasattr(i, "op")]
    assert [(e.op, e.table, e.key) for e in evs] == [("t", "a", {}), ("t", "b", {})]


def test_commit_timestamp_is_utc_datetime():
    d = PgOutputDecoder()
    d.decode(h.relation(1, "public", "a", [("id", h.INT4, True)]))
    # 2000-01-01T00:00:01Z == 1_000_000 microseconds after the PG epoch
    (b, *_rest) = feed(d, h.begin(1, ts_us=1_000_000))
    assert b.commit_ts.isoformat() == "2000-01-01T00:00:01+00:00"


def test_schema_version_bumps_when_relation_changes():
    d = PgOutputDecoder()
    d.decode(h.relation(1, "public", "t", [("id", h.INT4, True)]))
    (_, e1, _) = feed(d, h.begin(1), h.insert(1, [1]), h.commit(1, 2))
    d.decode(
        h.relation(1, "public", "t", [("id", h.INT4, True), ("extra", h.TEXT, False)])
    )  # ALTER TABLE ADD COLUMN
    (_, e2, _) = feed(d, h.begin(3), h.insert(1, [2, "x"]), h.commit(3, 4))
    assert (e1.schema_version, e2.schema_version) == (1, 2)
    assert e2.after == {"id": 2, "extra": "x"}


def test_resending_identical_relation_does_not_bump_version():
    d = PgOutputDecoder()
    rel = h.relation(1, "public", "t", [("id", h.INT4, True)])
    d.decode(rel)
    d.decode(rel)  # sent again at the start of every replication session
    (_, e, _) = feed(d, h.begin(1), h.insert(1, [1]), h.commit(1, 2))
    assert e.schema_version == 1


def test_key_override_for_tables_without_primary_key():
    from walflow.source.schema import SchemaRegistry

    d = PgOutputDecoder(SchemaRegistry(key_overrides={"public.t": ("email",)}))
    d.decode(h.relation(1, "public", "t", [("id", h.INT4, False), ("email", h.TEXT, False)], replident="f"))
    (_, e, _) = feed(d, h.begin(1), h.insert(1, [1, "a@b.c"]), h.commit(1, 2))
    assert e.key == {"email": "a@b.c"}


def test_unknown_relation_is_a_protocol_error():
    d = PgOutputDecoder()
    d.decode(h.begin(1))
    with pytest.raises(ProtocolError, match="unknown relation"):
        d.decode(h.insert(999, [1]))


def test_change_outside_transaction_is_a_protocol_error(dec):
    with pytest.raises(ProtocolError, match="outside a transaction"):
        dec.decode(h.insert(16400, [1, "a", "1"]))


def test_truncated_message_is_a_protocol_error(dec):
    dec.decode(h.begin(1))
    with pytest.raises(ProtocolError):
        dec.decode(h.insert(16400, [1, "a", "1"])[:-3])


def test_unknown_tag_and_ignored_tags(dec):
    with pytest.raises(ProtocolError, match="unknown"):
        dec.decode(b"Z\x00")
    assert dec.decode(b"Y" + b"\x00" * 10) == []
    assert dec.decode(b"") == []

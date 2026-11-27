import asyncio

import pytest

from tests.conftest import reconstruct, running, wait_until
from walflow.checkpoint.stores import MemoryCheckpointStore
from walflow.core.errors import PreflightError, SlotLostError
from walflow.dlq.stores import MemoryDeadLetterStore
from walflow.pipeline.engine import Engine
from walflow.sinks.memory import MemorySink

pytestmark = pytest.mark.integration


def make_engine(env, tables, mem=None, store=None, **kw):
    mem = mem or MemorySink("mem")
    settings = env.settings(tables, **kw.pop("settings", {}))
    engine = Engine(
        settings,
        sinks={"mem": mem},
        checkpoint=store or MemoryCheckpointStore(),
        dlq=MemoryDeadLetterStore(),
        **kw,
    )
    return engine, mem


async def test_insert_update_delete_are_captured_in_order(env):
    t = env.create_items_table()
    engine, mem = make_engine(env, [t])
    async with running(engine):
        env.sql(f"INSERT INTO {t} VALUES (1,'a',10)")
        env.sql(f"UPDATE {t} SET qty=11 WHERE id=1")
        env.sql(f"DELETE FROM {t} WHERE id=1")
        await wait_until(lambda: len(mem.events) == 3, what="3 events")
    ops = [(e.op, e.key) for e in mem.events]
    assert ops == [("c", {"id": 1}), ("u", {"id": 1}), ("d", {"id": 1})]
    assert mem.events[0].after == {"id": 1, "name": "a", "qty": 10}
    assert mem.events[1].after["qty"] == 11
    assert mem.events[2].before["id"] == 1
    assert len({e.id for e in mem.events}) == 3, "event ids are unique"


async def test_rolled_back_transactions_never_appear(env):
    t = env.create_items_table()
    engine, mem = make_engine(env, [t])
    async with running(engine):
        import psycopg

        with psycopg.connect(env.dsn) as c:
            c.execute(f"INSERT INTO {t} VALUES (1,'ghost',1)")
            c.rollback()
        env.sql(f"INSERT INTO {t} VALUES (2,'real',2)")
        await wait_until(lambda: len(mem.events) >= 1)
        await asyncio.sleep(0.3)
    assert [e.key for e in mem.events] == [{"id": 2}]


async def test_multi_statement_transaction_shares_commit_lsn_with_ordered_seq(env):
    t1, t2 = env.create_items_table("a"), env.create_items_table("b")
    engine, mem = make_engine(env, [t1, t2])
    async with running(engine):
        import psycopg

        with psycopg.connect(env.dsn) as c:
            c.execute(f"INSERT INTO {t1} VALUES (1,'x',1)")
            c.execute(f"INSERT INTO {t2} VALUES (1,'y',1)")
            c.execute(f"UPDATE {t1} SET qty=2 WHERE id=1")
            c.commit()
        await wait_until(lambda: len(mem.events) == 3)
    assert len({e.lsn for e in mem.events}) == 1  # one transaction -> one commit LSN
    assert sorted(e.seq for e in mem.events) == [0, 1, 2]
    assert len({e.txid for e in mem.events}) == 1


async def test_truncate_event(env):
    t = env.create_items_table()
    env.sql(f"INSERT INTO {t} VALUES (1,'a',1)")
    engine, mem = make_engine(env, [t], settings={"source": {"snapshot": "never"}})
    async with running(engine):
        env.sql(f"TRUNCATE {t}")
        await wait_until(lambda: any(e.op == "t" for e in mem.events))
    assert [(e.op, e.table) for e in mem.events] == [("t", t)]


async def test_acknowledged_lsn_reaches_postgres_and_slot_advances_when_idle(env):
    t = env.create_items_table()
    other = env.table("unrelated")
    env.sql(f"CREATE TABLE {other} (id int primary key)")
    engine, mem = make_engine(env, [t])
    async with running(engine):
        env.sql(f"INSERT INTO {t} VALUES (1,'a',1)")
        await wait_until(lambda: len(mem.events) == 1)
        # 1) the slot's confirmed position catches up to what we acknowledged
        await wait_until(
            lambda: (
                env.slot_info()
                and engine.confirmed_lsn > 0
                and env.sql(
                    "SELECT pg_wal_lsn_diff(confirmed_flush_lsn, %s::pg_lsn) >= 0 FROM pg_replication_slots WHERE slot_name=%s",
                    __import__("walflow.core.lsn", fromlist=["format_lsn"]).format_lsn(mem.events[0].lsn),
                    env.slot,
                )[0][0]
            ),
            what="slot confirmed_flush_lsn >= event LSN",
        )
        # 2) writes to tables we do NOT capture must not pin WAL forever (idle advancement)
        before = env.slot_info()[0]
        for i in range(5):
            env.sql(f"INSERT INTO {other} VALUES ({i})")
        await wait_until(
            lambda: env.slot_info()[0] != before, timeout=20, what="confirmed_flush_lsn moves on idle"
        )


async def test_toast_unchanged_columns_are_reported_not_resent(env):
    t = env.create_items_table(extra_cols=", blob text")
    engine, mem = make_engine(env, [t])
    async with running(engine):
        env.sql(
            f"INSERT INTO {t} VALUES (1,'a',1,(SELECT string_agg(md5(random()::text),'') FROM generate_series(1,300)))"
        )
        env.sql(f"UPDATE {t} SET qty=2 WHERE id=1")
        await wait_until(lambda: len(mem.events) == 2)
    upd = mem.events[1]
    assert upd.unchanged == ("blob",) and "blob" not in upd.after
    assert len(mem.events[0].after["blob"]) == 9600


async def test_replica_identity_full_gives_complete_before_image(env):
    t = env.create_items_table()
    settings_tables = [{"name": f"public.{t}", "replica_identity": "full"}]
    engine, mem = make_engine(env, [t], settings={"source": {"tables": settings_tables}})
    async with running(engine):
        env.sql(f"INSERT INTO {t} VALUES (1,'a',1)")
        env.sql(f"UPDATE {t} SET qty=2 WHERE id=1")
        await wait_until(lambda: len(mem.events) == 2)
    assert mem.events[1].before == {"id": 1, "name": "a", "qty": 1}


async def test_schema_change_mid_stream_bumps_version_and_new_column_flows(env):
    t = env.create_items_table()
    engine, mem = make_engine(env, [t])
    async with running(engine):
        env.sql(f"INSERT INTO {t} VALUES (1,'a',1)")
        await wait_until(lambda: len(mem.events) == 1)
        env.sql(f"ALTER TABLE {t} ADD COLUMN note text")
        env.sql(f"INSERT INTO {t} VALUES (2,'b',2,'hello')")
        await wait_until(lambda: len(mem.events) == 2)
        assert engine.schemas()[f"public.{t}"]["version"] == 2
    assert (mem.events[0].schema_version, mem.events[1].schema_version) == (1, 2)
    assert mem.events[1].after["note"] == "hello" and "note" not in mem.events[0].after


async def test_pause_holds_events_and_resume_releases_them(env):
    t = env.create_items_table()
    engine, mem = make_engine(env, [t])
    async with running(engine):
        engine.pause()
        await asyncio.sleep(0.2)
        env.sql(f"INSERT INTO {t} VALUES (1,'a',1)")
        await asyncio.sleep(0.8)
        assert mem.events == [] and engine.status()["state"] == "paused"
        engine.resume()
        await wait_until(lambda: len(mem.events) == 1)


async def test_masking_transformer_end_to_end(env):
    t = env.create_items_table()
    engine, mem = make_engine(
        env, [t],
        settings={"transformers": [{"type": "mask_columns", "options": {"columns": {"public.*": ["name"]}, "mode": "redact"}}]},
    )  # fmt: skip
    async with running(engine):
        env.sql(f"INSERT INTO {t} VALUES (1,'secret@example.com',1)")
        await wait_until(lambda: len(mem.events) == 1)
    assert mem.events[0].after["name"] == "***"


async def test_graceful_restart_resumes_exactly_where_it_left_off(env):
    t = env.create_items_table()
    store = MemoryCheckpointStore()
    engine1, mem1 = make_engine(env, [t], store=store)
    async with running(engine1):
        for i in range(1, 6):
            env.sql(f"INSERT INTO {t} VALUES ({i},'a',{i})")
        await wait_until(lambda: len(mem1.events) == 5)
    for i in range(6, 11):  # written while walflow is DOWN
        env.sql(f"INSERT INTO {t} VALUES ({i},'b',{i})")
    engine2, mem2 = make_engine(env, [t], store=store)
    async with running(engine2):
        await wait_until(lambda: len(mem2.events) >= 5)
        await asyncio.sleep(0.5)
    assert sorted(e.key["id"] for e in mem2.events) == [6, 7, 8, 9, 10], (
        "no loss, and (after graceful stop) no duplicates"
    )


async def test_lost_slot_is_detected_not_silently_ignored(env):
    t = env.create_items_table()
    store = MemoryCheckpointStore()
    engine1, mem1 = make_engine(env, [t], store=store)
    async with running(engine1):
        env.sql(f"INSERT INTO {t} VALUES (1,'a',1)")
        await wait_until(lambda: len(mem1.events) == 1)
        await wait_until(lambda: engine1.confirmed_lsn > 0)
    env.sql("SELECT pg_drop_replication_slot(%s)", env.slot)
    env.sql(f"INSERT INTO {t} VALUES (2,'lost-forever',2)")
    engine2, _ = make_engine(env, [t], store=store)
    with pytest.raises(SlotLostError, match="resnapshot"):
        await engine2.start()
        await engine2.wait_ready(10)
    # ...and --resnapshot recovers by rebuilding from a fresh snapshot, which includes the missed row
    engine3, mem3 = make_engine(env, [t], store=store, resnapshot=True)
    async with running(engine3):
        await wait_until(lambda: len(mem3.events) == 2)
    assert {e.op for e in mem3.events} == {"r"} and {e.key["id"] for e in mem3.events} == {1, 2}


async def test_interrupted_snapshot_is_restarted_from_scratch(env):
    t = env.create_items_table()
    env.sql(f"INSERT INTO {t} SELECT g, 'n', g FROM generate_series(1, 50) g")
    store = MemoryCheckpointStore()
    # Simulate a crash mid-snapshot: slot exists, checkpoint says "snapshotting".
    engine0, _ = make_engine(env, [t], store=store, settings={"source": {"snapshot": "never"}})
    async with running(engine0):
        pass
    st = await store.load()
    st.phase = "snapshotting"
    await store.save(st)
    engine, mem = make_engine(env, [t], store=store)
    async with running(engine):
        await wait_until(lambda: len(mem.events) == 50)
    assert {e.op for e in mem.events} == {"r"}


async def test_preflight_rejects_table_without_primary_key(env):
    t = env.table("nopk")
    env.sql(f"CREATE TABLE {t} (a int, b text)")
    engine, _ = make_engine(env, [t])
    with pytest.raises(PreflightError, match="no primary key"):
        await engine.start()
        await engine.wait_ready(5)


async def test_table_without_pk_works_with_key_override_and_full_identity(env):
    t = env.table("nopk")
    env.sql(f"CREATE TABLE {t} (a int, b text)")
    tables = [{"name": f"public.{t}", "key_columns": ["a"], "replica_identity": "full"}]
    engine, mem = make_engine(env, [t], settings={"source": {"tables": tables}})
    async with running(engine):
        env.sql(f"INSERT INTO {t} VALUES (1,'x')")
        env.sql(f"UPDATE {t} SET b='y' WHERE a=1")
        env.sql(f"DELETE FROM {t} WHERE a=1")
        await wait_until(lambda: len(mem.events) == 3)
    assert [e.key for e in mem.events] == [{"a": 1}] * 3


async def test_snapshot_to_stream_handoff_has_no_gaps_under_concurrent_writes(env):
    """The money test: snapshot while a writer hammers the table; the folded event stream
    must equal the final table contents exactly."""
    t = env.create_items_table()
    env.sql(f"INSERT INTO {t} SELECT g, 'seed', g FROM generate_series(1, 3000) g")
    stop = asyncio.Event()

    async def writer():
        i = 0
        while not stop.is_set():
            i += 1
            env.sql(f"INSERT INTO {t} VALUES ({10_000 + i}, 'w', {i}) ON CONFLICT (id) DO NOTHING")
            env.sql(f"UPDATE {t} SET qty = qty + 1 WHERE id = {1 + (i * 7) % 3000}")
            if i % 5 == 0:
                env.sql(f"DELETE FROM {t} WHERE id = {1 + (i * 13) % 3000}")
            await asyncio.sleep(0)

    engine, mem = make_engine(env, [t], settings={"source": {"snapshot_batch_size": 200}})
    wtask = asyncio.create_task(writer())
    async with running(engine, timeout=60):
        await asyncio.sleep(1.0)  # keep writing during/after the snapshot
        stop.set()
        await wtask
        target = env.sql("SELECT pg_current_wal_lsn()::text")[0][0]
        from walflow.core.lsn import parse_lsn

        await wait_until(
            lambda: engine.confirmed_lsn >= parse_lsn(target) and engine.tracker.pending_total == 0,
            timeout=60,
            what="caught up",
        )
    expected = {
        (("id", r[0]),): {"id": r[0], "name": r[1], "qty": r[2]}
        for r in env.sql(f"SELECT id, name, qty FROM {t}")
    }
    assert reconstruct(mem.events) == expected
    assert any(e.op == "r" for e in mem.events) and any(e.op in "cud" for e in mem.events)


async def test_engine_reconnects_after_the_replication_connection_is_killed(env):
    t = env.create_items_table()
    engine, mem = make_engine(env, [t])
    async with running(engine):
        for i in range(1, 6):
            env.sql(f"INSERT INTO {t} VALUES ({i},'a',{i})")
        await wait_until(lambda: len(mem.events) == 5)
        # a network blip / failover / DBA killing the walsender
        env.sql(
            "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name=%s", env.slot
        )
        await wait_until(lambda: not engine.status()["connected"], what="disconnect noticed")
        for i in range(6, 11):
            env.sql(f"INSERT INTO {t} VALUES ({i},'b',{i})")
        await wait_until(
            lambda: len({e.key["id"] for e in mem.events}) == 10,
            timeout=30,
            what="all 10 rows after reconnect",
        )
        assert engine.status()["connected"]
    ids = [e.key["id"] for e in mem.events]
    assert set(ids) == set(range(1, 11))  # nothing lost (duplicates would be tolerated)


async def test_backpressure_bounds_memory_with_a_slow_sink(env):
    t = env.create_items_table()
    slow = MemorySink("mem", delay=0.05)
    engine, mem = make_engine(
        env, [t], mem=slow,
        settings={"engine": {"partitions": 2, "partition_queue_size": 5, "ingest_queue_batches": 1, "reader_batch_size": 10}},
    )  # fmt: skip
    max_depth = 0
    async with running(engine):
        env.sql(f"INSERT INTO {t} SELECT g,'n',g FROM generate_series(1, 400) g")
        while len(slow.events) < 400:
            max_depth = max(max_depth, engine.pipelines[0].queue_depth())
            await asyncio.sleep(0.02)
            assert max_depth <= 2 * 5, f"queues exceeded their bound: {max_depth}"
    assert len(slow.events) == 400
    assert max_depth <= 10

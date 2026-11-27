# Testing strategy

```bash
scripts/local-infra.sh start         # or: docker compose -f deploy/compose.test.yml up -d
pytest                                # everything; integration/chaos tests skip themselves if Postgres/Redis are absent
pytest tests/unit                     # no infrastructure needed
```

Environment: `WALFLOW_TEST_PG_DSN` (default `postgresql://postgres@127.0.0.1:5433/postgres`, must have
`wal_level=logical`) and `WALFLOW_TEST_REDIS_URL` (default `redis://127.0.0.1:6380/0`). Each test uses unique
table/slot/publication names and cleans up.

## Layers

| Layer | What it proves | Where |
|---|---|---|
| Protocol | Decoder matches the pgoutput spec: all message types, TOAST, replica identity, truncate, errors | `tests/unit/test_pgoutput.py` (bytes built by `tests/helpers.py`) |
| Properties | Ack tracker never skips a gap and never regresses, for any ack order (Hypothesis) | `tests/unit/test_ack_tracker.py` |
| Components | Dispatcher ordering/retry/DLQ/breaker/backpressure; sinks; stores; transformers; config; API; CLI | `tests/unit/` |
| Integration | The real engine against real Postgres + Redis | `tests/integration/` |
| Chaos | `kill -9` repeatedly under load: nothing lost | `tests/chaos/` |

## Notable end-to-end tests

* **Snapshot/stream handoff**: pre-load 3000 rows, start the engine while a writer inserts/updates/deletes; fold
  every emitted event and require equality with `SELECT * FROM table`.
* **Reconnect**: `pg_terminate_backend` on the walsender mid-stream; all rows still arrive.
* **Backpressure**: a deliberately slow sink with tiny queues; queue depth never exceeds its bound.
* **Lost slot / interrupted snapshot / no primary key**: each produces the documented, actionable behaviour.
* **Idle advancement**: writes to *uncaptured* tables still advance the slot's confirmed position.
* **Real binary**: `walflow run` with the API enabled, bearer-token enforcement, metrics, graceful `SIGTERM` exit code 0.

## Validating the tests themselves (mutation check)

A passing test is only meaningful if it can fail. The ack logic was deliberately sabotaged
(`while txs and txs[0].closed:` instead of also requiring `pending == 0`, i.e. acknowledging before delivery):

* The first version of the chaos test **still passed**: the fast file sink left almost nothing in flight at kill time.
* The test was strengthened to run through a deliberately slow sink (`tests/chaos/slow_runner.py`), creating a real backlog.
* After that, the sabotaged build **fails** ("events were LOST across crashes") and the real build passes
  (a typical run: ~1,800 events, ~20 redeliveries, zero lost).

Repeat the check any time you touch `ack_tracker.py` or the engine's acknowledgement path.

## Quality gates

`ruff check`, `ruff format --check`, `mypy --strict src` and the full suite run in CI. Typing found two real bugs during
development (a missing import on the shutdown path; a method named `list` shadowing the builtin in type annotations).

## Known gaps

* Locally exercised only on PostgreSQL 16 and Redis 7 (CI is configured for 14 and 16).
* No test against managed Postgres services or across a real Postgres failover.
* Docker artifacts are not executed in the development environment (see `docs/DEPLOYMENT.md`).

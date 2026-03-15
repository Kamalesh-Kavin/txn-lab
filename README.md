# txn-lab — ACID Transactions Explorer

An interactive REST API that demonstrates the five classic PostgreSQL transaction
isolation anomalies — step by step, with plain-English explanations of exactly
what happened and why.

## What it does

`POST /scenario` runs a choreographed two-transaction sequence against a real
Postgres database and returns a structured trace: every SQL statement either
transaction executed, what it returned, and whether the target anomaly occurred.

You can vary the isolation level (`read_committed`, `repeatable_read`,
`serializable`) to observe how Postgres's MVCC engine either allows or blocks
each anomaly.

## The five scenarios

| Scenario | Anomaly | Prevented at |
|---|---|---|
| `dirty-read` | T1 reads T2's uncommitted write | All levels (Postgres always prevents) |
| `non-repeatable-read` | Same SELECT returns different values within one transaction | REPEATABLE READ, SERIALIZABLE |
| `phantom-read` | A re-run range query returns new rows inserted by another transaction | REPEATABLE READ, SERIALIZABLE |
| `lost-update` | T2's committed change is silently overwritten by T1's stale write | REPEATABLE READ, SERIALIZABLE |
| `serialization-anomaly` | Both transactions commit, but the combined result is impossible under any serial order | SERIALIZABLE only |

## Architecture

```
POST /scenario
      │
      ▼
server.py (FastAPI)          ← validates request, catches DB errors
      │
      ▼
runner.py                    ← owns the asyncpg pool, resets tables, dispatches
      │
      ▼
scenarios/<name>.py          ← choreographs exactly which SQL each connection
  (BaseScenario subclass)       issues and in what order; records each action
      │                         as a Step; returns (steps, anomaly_occurred, explanation)
      ├── t1: asyncpg.Connection  (Transaction 1)
      └── t2: asyncpg.Connection  (Transaction 2)
```

### Key design decisions

**Two raw connections, one coroutine.**
Both `t1` and `t2` are asyncpg connections acquired from the same pool.
Every step is a sequential `await` on one of them inside a single coroutine.
This makes the interleaving 100% deterministic — no race conditions, no
flakiness. The SQL and Postgres behaviour are real; only the concurrency is
simulated.

**BEGIN issued manually.**
We call `BEGIN` and then `SET TRANSACTION ISOLATION LEVEL ...` ourselves
(rather than using asyncpg's `connection.transaction()` helper) so that the
BEGIN step appears in the step list and is visible to the learner.

**Tables reset before every run.**
`SETUP_SQL` drops and re-creates `txn_lab_accounts` and `txn_lab_items` on a
separate connection before each scenario. Every run starts from a clean,
predictable state.

**`anomaly_occurred` is a boolean, not an exception.**
Scenarios that *expect* a serialization error catch `asyncpg.SerializationError`
internally and set `anomaly_occurred = False`. The caller always gets a
well-formed `ScenarioResult` whether the anomaly happened or not.

## Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Liveness + DB connectivity check |
| `GET` | `/scenarios` | List all scenarios with metadata |
| `POST` | `/scenario` | Run a scenario and get the full step trace |

### Example request

```bash
curl -s -X POST http://localhost:8002/scenario \
  -H "Content-Type: application/json" \
  -d '{"scenario": "lost-update", "isolation_level": "read_committed"}' \
  | python3 -m json.tool
```

### Example response (truncated)

```json
{
  "scenario": "lost-update",
  "isolation_level": "read_committed",
  "anomaly_occurred": true,
  "explanation": "At read_committed, both T1 and T2 read Alice's balance as 100.00. T2 added 30 and committed (balance → 130.00). T1 then added 50 to its stale read of 100 and committed (balance → 150.00). T2's +30 is completely lost...",
  "what_to_look_for": "Step 7: T1's UPDATE. At READ_COMMITTED it silently succeeds and overwrites T2's change (lost update)...",
  "steps": [
    {"step_number": 1, "txn": "T1", "action": "BEGIN (isolation: read_committed)", "result": null, "note": null},
    {"step_number": 2, "txn": "T1", "action": "SELECT balance FROM txn_lab_accounts WHERE id = 1", "result": 100.0, "note": "T1 reads 100.00. Plans to add 50."},
    ...
  ]
}
```

## Setup

**Prerequisites:** Docker, Python 3.13+, `uv`

```bash
# 1. Start Postgres (reuses the pg-explain container)
docker start pg-explain-db

# 2. Clone and enter the project
cd txn-lab

# 3. Install dependencies
uv sync

# 4. Configure environment
cp .env.example .env
# Edit .env — default works with pg-explain-db on port 5435

# 5. Run the server
uv run uvicorn txn_lab.server:app --port 8002 --reload

# 6. Open the interactive docs
open http://localhost:8002/docs
```

## Tests

```bash
uv run pytest tests/ -v
```

23 integration tests, all hitting the real Postgres instance. Tests cover:
- Every scenario at every relevant isolation level
- Step number/txn field invariants on every result
- Full HTTP API layer via httpx + asgi-lifespan
- 422 validation errors for invalid scenario names / isolation levels

## What I learned

- **MVCC makes dirty reads impossible in Postgres at every level.** Even
  `READ UNCOMMITTED` is silently mapped to `READ COMMITTED`. There is no way
  to read uncommitted data.

- **Snapshot timing is the key difference between levels.** `READ COMMITTED`
  takes a new snapshot per statement; `REPEATABLE READ` and `SERIALIZABLE` take
  one snapshot at transaction start and hold it.

- **Serialization anomaly (write-skew) requires SSI to catch.** `REPEATABLE READ`
  detects write-write conflicts on the same row, but it cannot detect the
  read-write dependency cycle that makes write-skew possible. Only
  `SERIALIZABLE` (via Serializable Snapshot Isolation, added in Postgres 9.1)
  tracks predicate locks and catches the cycle.

- **`asyncpg.SerializationError` maps to SQLSTATE 40001.** Applications must
  catch this and retry the full transaction from scratch — not just the failing
  statement.

- **Two connections, one event loop = deterministic interleaving.** In an async
  runtime, sequential `await` calls guarantee ordering without any `asyncio.Lock`
  or `asyncio.sleep`. This is exactly the right model for a deterministic
  teaching tool.

- **`asgi-lifespan` is required to test FastAPI lifespan events with httpx.**
  `httpx.ASGITransport` does not trigger startup/shutdown events. Wrapping the
  app with `LifespanManager` before passing it to `ASGITransport` fixes this.

## Project structure

```
txn-lab/
├── src/txn_lab/
│   ├── models.py                    Pydantic request/response shapes
│   ├── runner.py                    Pool lifecycle + scenario dispatcher
│   ├── server.py                    FastAPI app, routes, lifespan
│   └── scenarios/
│       ├── base.py                  BaseScenario ABC + helpers
│       ├── dirty_read.py
│       ├── non_repeatable_read.py
│       ├── phantom_read.py
│       ├── lost_update.py
│       └── serialization_anomaly.py
├── tests/
│   └── test_scenarios.py            23 integration tests
├── .env.example
├── pyproject.toml
└── README.md
```

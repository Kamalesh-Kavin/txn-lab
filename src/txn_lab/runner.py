"""
runner.py — Orchestrates scenario execution against a real Postgres database.

Responsibilities:
  1. Own the asyncpg connection pool (created at startup, closed at shutdown).
  2. For each POST /scenario request:
       a. Run the SETUP_SQL to reset tables to a clean known state.
       b. Acquire two raw connections from the pool (t1 and t2).
       c. Dispatch to the correct scenario class.
       d. Assemble and return a ScenarioResult.

Why two raw connections instead of asyncpg's transaction helpers?
  asyncpg.pool.acquire() returns a PoolConnectionProxy that already wraps
  transaction management.  We need two *independent* connections that can each
  hold their own open transactions simultaneously — that requires acquiring two
  separate connections.  We also need to issue BEGIN manually (via
  begin_with_isolation) so we can set the isolation level before the first data
  statement.  asyncpg's built-in transaction() context manager does all of that
  under the hood, but it hides the BEGIN/COMMIT steps from our step list, which
  defeats the teaching purpose.

Why reset tables before every run?
  Each scenario leaves the database in a different final state (committed
  balance values, partially rolled-back rows).  Starting from a clean state
  makes every run independent and reproducible regardless of order.

Pool sizing:
  min_size=2 ensures we always have at least two idle connections ready.
  max_size=10 is a safe ceiling for a dev tool — it will never be hammered
  with concurrent requests, but a small buffer prevents pool starvation if two
  HTTP requests arrive simultaneously.
"""

import asyncpg

from txn_lab.models import IsolationLevel, ScenarioName, ScenarioResult
from txn_lab.scenarios.base import SETUP_SQL
from txn_lab.scenarios.dirty_read import DirtyReadScenario
from txn_lab.scenarios.non_repeatable_read import NonRepeatableReadScenario
from txn_lab.scenarios.phantom_read import PhantomReadScenario
from txn_lab.scenarios.lost_update import LostUpdateScenario
from txn_lab.scenarios.serialization_anomaly import SerializationAnomalyScenario


# ---------------------------------------------------------------------------
# Scenario registry
# ---------------------------------------------------------------------------
# Maps every ScenarioName enum value to a pre-instantiated scenario object.
# runner.py never needs to know about scenario internals — it just looks up
# the right object here and calls .run(t1, t2, level).

_REGISTRY: dict[ScenarioName, object] = {
    ScenarioName.dirty_read:            DirtyReadScenario(),
    ScenarioName.non_repeatable_read:   NonRepeatableReadScenario(),
    ScenarioName.phantom_read:          PhantomReadScenario(),
    ScenarioName.lost_update:           LostUpdateScenario(),
    ScenarioName.serialization_anomaly: SerializationAnomalyScenario(),
}


# ---------------------------------------------------------------------------
# Pool lifecycle
# ---------------------------------------------------------------------------

# Module-level pool reference.  None until init_pool() is called.
_pool: asyncpg.Pool | None = None


async def init_pool(dsn: str) -> None:
    """
    Create the asyncpg connection pool.

    Called once at application startup (FastAPI lifespan).
    min_size=2: always keep at least two connections open so t1 and t2 never
                need to wait for a connection to be established.
    max_size=10: hard ceiling — prevents runaway connection leaks.
    """
    global _pool
    _pool = await asyncpg.create_pool(dsn=dsn, min_size=2, max_size=10)


async def close_pool() -> None:
    """
    Gracefully close the pool.

    Called at application shutdown (FastAPI lifespan).  Waits for in-flight
    connections to finish before closing.
    """
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


def get_pool() -> asyncpg.Pool:
    """
    Return the pool, raising if it hasn't been initialised yet.

    This is a guard: if server.py wires up lifespan correctly, this branch is
    never taken.  But if something calls run_scenario() before startup
    completes, we want an explicit error, not a confusing AttributeError later.
    """
    if _pool is None:
        raise RuntimeError("Connection pool is not initialised — call init_pool() first.")
    return _pool


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

async def run_scenario(
    scenario_name: ScenarioName,
    isolation_level: IsolationLevel,
) -> ScenarioResult:
    """
    Execute a scenario and return the structured result.

    Steps:
      1. Look up the scenario object in the registry.
      2. Acquire two independent connections from the pool.
      3. Reset the test tables to a known state.
      4. Call scenario.run(t1, t2, level).
      5. Release both connections back to the pool.
      6. Wrap the raw output in a ScenarioResult and return it.

    Connection lifecycle:
      We acquire both connections before calling run() and release them in a
      finally block.  This guarantees the pool is never depleted even if the
      scenario raises an exception midway through.

      Each scenario's run() is responsible for rolling back any open
      transaction (via safe_rollback in a finally block) before returning or
      raising.  By the time we release back to the pool, the connections are
      in a clean (no active transaction) state.

    Why execute SETUP_SQL outside a transaction?
      The SETUP_SQL contains DDL (DROP TABLE, CREATE TABLE).  In Postgres, DDL
      can be run inside a transaction (Postgres is special that way), but here
      we deliberately run it outside one for simplicity: if the setup fails
      we don't want a partially-applied schema to be silently rolled back
      without any error surfacing.  Running it on a separate admin connection
      also avoids polluting t1 or t2's transaction state.
    """
    scenario = _REGISTRY[scenario_name]
    pool = get_pool()

    # Acquire an extra connection just for setup so t1 and t2 start clean.
    async with pool.acquire() as setup_conn:
        # execute() splits on semicolons and runs each statement in sequence.
        await setup_conn.execute(SETUP_SQL)

    # Acquire t1 and t2 as raw connections (not using the connection proxy's
    # built-in transaction() helper — we issue BEGIN ourselves).
    async with pool.acquire() as t1, pool.acquire() as t2:
        steps, anomaly_occurred, explanation = await scenario.run(t1, t2, isolation_level)

    return ScenarioResult(
        scenario=scenario_name,
        isolation_level=isolation_level,
        anomaly_occurred=anomaly_occurred,
        explanation=explanation,
        steps=steps,
        what_to_look_for=scenario.what_to_look_for,
    )

"""
base.py — Abstract base class for all txn-lab scenarios.

Why an abstract base class?
  All five scenarios share the same structure:
    1. Reset the test table to a known state
    2. Execute a choreographed sequence of steps across two connections
    3. Return a list of Step objects + metadata

  The abstract base class enforces this contract. Each concrete scenario
  implements run() and declares its name, supported isolation levels, and
  what_to_look_for string. runner.py doesn't need to know which scenario
  it's running — it just calls scenario.run(t1_conn, t2_conn).

How the two-connection choreography works:
  We hold two asyncpg connections open simultaneously (t1 and t2).
  Each step is an explicit await on one of the connections. Because this
  is a single async coroutine (not two concurrent coroutines), the steps
  are perfectly interleaved in the order we write them — deterministic,
  reproducible, and easy to reason about.

  This is intentional. Real concurrency would mean a race condition on
  every run — sometimes T2 commits before T1 reads, sometimes not. For a
  teaching tool, determinism is far more valuable than realism.

  The trade-off: we are simulating the interleaving, not actually running
  the transactions in parallel. But the SQL and Postgres behaviour is real —
  the isolation level effects are genuine.

Helper: _set_isolation(conn, level)
  Issues BEGIN + SET TRANSACTION ISOLATION LEVEL inside the coroutine.
  Must be called before any data statement on that connection.
"""

from abc import ABC, abstractmethod
from typing import Any

import asyncpg

from txn_lab.models import IsolationLevel, ScenarioName, Step


# ---------------------------------------------------------------------------
# Isolation level → SQL string mapping
# ---------------------------------------------------------------------------

_ISOLATION_SQL: dict[IsolationLevel, str] = {
    IsolationLevel.read_committed:  "READ COMMITTED",
    IsolationLevel.repeatable_read: "REPEATABLE READ",
    IsolationLevel.serializable:    "SERIALIZABLE",
}


# ---------------------------------------------------------------------------
# Shared test table setup
# ---------------------------------------------------------------------------

# All scenarios operate on a single simple table: txn_lab_accounts.
# Two rows: id=1 (Alice, balance=100) and id=2 (Bob, balance=200).
# The serialization anomaly scenario also uses txn_lab_items (two classes).
#
# Using fixed IDs makes the step descriptions human-readable:
#   "T1 reads Alice's balance" is clearer than "T1 reads row where id=1".

SETUP_SQL = """
DROP TABLE IF EXISTS txn_lab_accounts;
CREATE TABLE txn_lab_accounts (
    id      INT PRIMARY KEY,
    name    TEXT NOT NULL,
    balance NUMERIC(10, 2) NOT NULL
);
INSERT INTO txn_lab_accounts VALUES (1, 'Alice', 100.00);
INSERT INTO txn_lab_accounts VALUES (2, 'Bob',   200.00);

DROP TABLE IF EXISTS txn_lab_items;
CREATE TABLE txn_lab_items (
    id    SERIAL PRIMARY KEY,
    class INT  NOT NULL,
    value INT  NOT NULL
);
INSERT INTO txn_lab_items (class, value) VALUES (1, 10), (1, 20), (2, 100), (2, 200);
"""


# ---------------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------------

async def begin_with_isolation(conn: asyncpg.Connection, level: IsolationLevel) -> None:
    """
    Open a transaction on `conn` at the given isolation level.

    Order matters:
      1. BEGIN   — opens the transaction
      2. SET TRANSACTION ISOLATION LEVEL ...  — must come before any data stmt

    We use SET TRANSACTION (not SET SESSION) so the level only applies to
    this one transaction, not the entire connection lifetime.
    """
    await conn.execute("BEGIN")
    await conn.execute(
        f"SET TRANSACTION ISOLATION LEVEL {_ISOLATION_SQL[level]}"
    )


async def safe_rollback(conn: asyncpg.Connection) -> None:
    """
    Roll back any open transaction on `conn`, ignoring errors.

    Used in finally blocks to ensure connections are clean even if a
    scenario raises midway through.
    """
    try:
        await conn.execute("ROLLBACK")
    except Exception:
        pass  # already committed/rolled back — ignore


def make_step(
    counter: list[int],
    txn: str,
    action: str,
    result: Any = None,
    note: str | None = None,
) -> Step:
    """
    Build a Step and increment the shared step counter.

    We pass counter as a single-element list (a "box") so the inner scenario
    function can mutate it without needing `nonlocal` declarations.
    counter[0] holds the current step number; we post-increment it.
    """
    n = counter[0]
    counter[0] += 1
    return Step(step_number=n, txn=txn, action=action, result=result, note=note)


# ---------------------------------------------------------------------------
# Abstract base class
# ---------------------------------------------------------------------------

class BaseScenario(ABC):
    """
    Contract that every txn-lab scenario must satisfy.

    Concrete subclasses implement run() and set the class attributes below.
    runner.py instantiates the right subclass and calls run().
    """

    # The canonical name used in the API (must match ScenarioName enum value)
    name: ScenarioName

    # Human-readable string telling the caller which step(s) to focus on
    what_to_look_for: str

    @abstractmethod
    async def run(
        self,
        t1: asyncpg.Connection,
        t2: asyncpg.Connection,
        level: IsolationLevel,
    ) -> tuple[list[Step], bool, str]:
        """
        Execute the scenario and return (steps, anomaly_occurred, explanation).

        Args:
            t1    — first asyncpg connection (Transaction 1)
            t2    — second asyncpg connection (Transaction 2)
            level — isolation level to apply to both transactions

        Returns:
            steps            — ordered list of Step objects
            anomaly_occurred — True if the target anomaly was observed
            explanation      — plain-English description of what happened
        """
        ...

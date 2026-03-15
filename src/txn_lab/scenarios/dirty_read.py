"""
dirty_read.py — Demonstrates that Postgres NEVER allows dirty reads.

What is a dirty read?
  Transaction T1 reads data written by T2 before T2 has committed.
  If T2 subsequently rolls back, T1 has read data that never officially existed.

Why Postgres never shows dirty reads:
  Even at READ UNCOMMITTED (the SQL standard's weakest level), Postgres maps
  the level to READ COMMITTED internally. MVCC means every reader sees a
  snapshot of committed data — there is no way to "see through" the snapshot
  to an in-progress transaction's write buffer.

What this scenario demonstrates:
  Step 1-2:  T1 opens at the requested isolation level
  Step 3-4:  T2 opens and UPDATEs Alice's balance to 999 WITHOUT committing
  Step 5-6:  T1 reads Alice's balance → sees 100 (the committed value, not 999)
  Step 7:    T2 ROLLBACKs (the 999 write is discarded)
  Step 8:    T1 COMMITs

  anomaly_occurred is always False — Postgres prevents this at every level.
  This is intentional: the point is to demonstrate that the protection exists.
"""

import asyncpg

from txn_lab.models import IsolationLevel, ScenarioName, Step
from txn_lab.scenarios.base import BaseScenario, begin_with_isolation, make_step, safe_rollback


class DirtyReadScenario(BaseScenario):
    name = ScenarioName.dirty_read
    what_to_look_for = (
        "Step 6: T1 reads 100.00, not 999.00. "
        "Postgres never exposes T2's uncommitted write."
    )

    async def run(
        self,
        t1: asyncpg.Connection,
        t2: asyncpg.Connection,
        level: IsolationLevel,
    ) -> tuple[list[Step], bool, str]:
        steps: list[Step] = []
        n = [1]  # step counter box

        try:
            # Step 1 — T1 opens its transaction
            await begin_with_isolation(t1, level)
            steps.append(make_step(n, "T1", f"BEGIN (isolation: {level.value})"))

            # Step 2 — T2 opens its transaction (also at the same level)
            await begin_with_isolation(t2, level)
            steps.append(make_step(n, "T2", f"BEGIN (isolation: {level.value})"))

            # Step 3 — T2 updates Alice's balance to 999 but does NOT commit.
            # This is the "dirty write" that a dirty-read-vulnerable system
            # would expose to T1.
            await t2.execute(
                "UPDATE txn_lab_accounts SET balance = 999.00 WHERE id = 1"
            )
            steps.append(make_step(
                n, "T2",
                "UPDATE txn_lab_accounts SET balance = 999.00 WHERE id = 1",
                result="1 row updated (NOT YET COMMITTED)",
                note="T2 has written 999 but holds an uncommitted transaction.",
            ))

            # Step 4 — brief pause annotation (not a real DB step)
            steps.append(make_step(
                n, "T2",
                "... holding open transaction, NOT committing yet ...",
                note="In a dirty-read system, T1 could now see 999.",
            ))

            # Step 5-6 — T1 reads Alice's balance.
            # A dirty-read system would return 999 here.
            # Postgres always returns 100 (the last committed value).
            t1_balance = await t1.fetchval(
                "SELECT balance FROM txn_lab_accounts WHERE id = 1"
            )
            steps.append(make_step(
                n, "T1",
                "SELECT balance FROM txn_lab_accounts WHERE id = 1",
                result=float(t1_balance),
                note=(
                    "Postgres returns 100.00 — the committed value. "
                    "T2's uncommitted write (999) is invisible. No dirty read."
                ),
            ))

            # Step 6 — T2 rolls back. The 999 write is discarded entirely.
            await t2.execute("ROLLBACK")
            steps.append(make_step(
                n, "T2",
                "ROLLBACK",
                result="rolled back",
                note="T2's write of 999 is gone. If T1 had seen it, it would have read phantom data.",
            ))

            # Step 7 — T1 commits cleanly.
            await t1.execute("COMMIT")
            steps.append(make_step(n, "T1", "COMMIT", result="committed"))

            # Dirty read never happens in Postgres regardless of isolation level.
            anomaly_occurred = False
            explanation = (
                f"At {level.value}, T1 read Alice's balance as {float(t1_balance):.2f} "
                f"while T2 held an uncommitted update of 999.00. "
                f"Postgres returned the last committed value (100.00), not T2's dirty write. "
                f"This is guaranteed by MVCC: readers always see a snapshot of committed data. "
                f"Even at READ UNCOMMITTED (which Postgres maps to READ COMMITTED), dirty reads "
                f"are impossible."
            )

        except Exception:
            await safe_rollback(t1)
            await safe_rollback(t2)
            raise

        return steps, anomaly_occurred, explanation

"""
non_repeatable_read.py — Demonstrates the non-repeatable read anomaly.

What is a non-repeatable read?
  T1 reads a row, gets value X.
  T2 updates that same row to Y and commits.
  T1 reads the same row again — gets Y instead of X.
  The same read returned different values within the same transaction.

When does it happen?
  READ COMMITTED: YES — snapshot is taken per-statement, so T1's second
  SELECT sees T2's committed change.

  REPEATABLE READ / SERIALIZABLE: NO — snapshot is taken once at the start
  of the transaction and held for all statements. T1's second SELECT uses
  the same snapshot and sees X both times.

Choreography:
  Step 1: T1 BEGIN
  Step 2: T1 reads Alice's balance → 100
  Step 3: T2 BEGIN
  Step 4: T2 UPDATEs Alice's balance → 250 and COMMITs
  Step 5: T1 reads Alice's balance again
          → READ COMMITTED: sees 250  (anomaly!)
          → REPEATABLE READ / SERIALIZABLE: still sees 100 (protected)
  Step 6: T1 COMMIT
"""

import asyncpg

from txn_lab.models import IsolationLevel, ScenarioName, Step
from txn_lab.scenarios.base import BaseScenario, begin_with_isolation, make_step, safe_rollback


class NonRepeatableReadScenario(BaseScenario):
    name = ScenarioName.non_repeatable_read
    what_to_look_for = (
        "Step 6: T1's second read. "
        "At READ_COMMITTED it returns 250.00 (anomaly). "
        "At REPEATABLE_READ or SERIALIZABLE it returns 100.00 (protected)."
    )

    async def run(
        self,
        t1: asyncpg.Connection,
        t2: asyncpg.Connection,
        level: IsolationLevel,
    ) -> tuple[list[Step], bool, str]:
        steps: list[Step] = []
        n = [1]

        try:
            # T1 opens. For REPEATABLE READ+, the snapshot is taken here —
            # everything T1 reads will reflect committed state at this moment.
            await begin_with_isolation(t1, level)
            steps.append(make_step(n, "T1", f"BEGIN (isolation: {level.value})"))

            # T1 first read — Alice's balance is 100 at this point.
            first_read = await t1.fetchval(
                "SELECT balance FROM txn_lab_accounts WHERE id = 1"
            )
            steps.append(make_step(
                n, "T1",
                "SELECT balance FROM txn_lab_accounts WHERE id = 1",
                result=float(first_read),
                note="T1 takes its first snapshot reading of Alice's balance.",
            ))

            # T2 opens, updates Alice's balance, and immediately commits.
            # This commit happens while T1's transaction is still open.
            await t2.execute("BEGIN")
            await t2.execute(
                "UPDATE txn_lab_accounts SET balance = 250.00 WHERE id = 1"
            )
            await t2.execute("COMMIT")
            steps.append(make_step(
                n, "T2",
                "BEGIN → UPDATE balance = 250.00 WHERE id = 1 → COMMIT",
                result="committed",
                note="T2 committed a new value while T1's transaction is still open.",
            ))

            # T1 reads Alice's balance a second time — same query, same transaction.
            # At READ COMMITTED: new snapshot → sees 250 (T2's committed value)
            # At REPEATABLE READ+: same snapshot → still sees 100
            second_read = await t1.fetchval(
                "SELECT balance FROM txn_lab_accounts WHERE id = 1"
            )

            anomaly_occurred = (second_read != first_read)

            note = (
                "NON-REPEATABLE READ: T1 sees T2's committed change (250.00) "
                "within the same transaction. The same query returned different values!"
                if anomaly_occurred else
                "PROTECTED: T1 still sees 100.00 — its snapshot is locked to "
                "the state at transaction start. T2's committed change is invisible."
            )
            steps.append(make_step(
                n, "T1",
                "SELECT balance FROM txn_lab_accounts WHERE id = 1  (second read)",
                result=float(second_read),
                note=note,
            ))

            await t1.execute("COMMIT")
            steps.append(make_step(n, "T1", "COMMIT", result="committed"))

            if anomaly_occurred:
                explanation = (
                    f"At {level.value}, T1 read Alice's balance twice in the same transaction. "
                    f"First read: {float(first_read):.2f}. "
                    f"Between the two reads, T2 committed an UPDATE to 250.00. "
                    f"Second read: {float(second_read):.2f}. "
                    f"The value changed within T1's own transaction — a non-repeatable read. "
                    f"This happens because READ COMMITTED takes a fresh snapshot per statement, "
                    f"so T1's second SELECT sees everything committed up to that moment."
                )
            else:
                explanation = (
                    f"At {level.value}, T1 read Alice's balance twice and got "
                    f"{float(first_read):.2f} both times, even though T2 committed "
                    f"a change to 250.00 in between. "
                    f"REPEATABLE READ (and SERIALIZABLE) take a single snapshot at the "
                    f"start of the transaction and hold it for all statements. "
                    f"T2's committed change is invisible to T1 for the life of T1's transaction."
                )

        except Exception:
            await safe_rollback(t1)
            await safe_rollback(t2)
            raise

        return steps, anomaly_occurred, explanation

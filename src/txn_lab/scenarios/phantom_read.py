"""
phantom_read.py — Demonstrates the phantom read anomaly.

What is a phantom read?
  T1 runs a range query (e.g. SELECT COUNT(*) WHERE balance > 50) and gets N rows.
  T2 inserts a new row that satisfies the condition and commits.
  T1 re-runs the exact same query — gets N+1 rows.
  A row "appeared from nowhere" — a phantom.

Non-repeatable vs phantom:
  Non-repeatable read: an EXISTING row's VALUE changed.
  Phantom read:        the SET OF ROWS matching a condition changed (new row inserted).

  Row locks prevent non-repeatable reads (lock the rows you read).
  Row locks cannot prevent phantoms — the new row didn't exist when you locked!
  Phantoms require predicate locking (locking the condition, not just the rows).

When does it happen in Postgres?
  READ COMMITTED: YES — each SELECT gets a fresh snapshot, so T1 sees T2's
  newly inserted row on the second query.

  REPEATABLE READ: NO — Postgres holds the snapshot from transaction start.
  Even though the SQL standard only requires RR to prevent non-repeatable reads,
  Postgres's snapshot isolation also prevents phantom reads at RR level.

  SERIALIZABLE: NO — even stronger guarantee.

Choreography:
  Step 1: T1 BEGIN
  Step 2: T1 counts accounts with balance > 50 → gets 2 (Alice=100, Bob=200)
  Step 3: T2 inserts Charlie with balance=150 and COMMITs
  Step 4: T1 re-runs the same count
          → READ COMMITTED: sees 3 (Charlie appeared — phantom!)
          → REPEATABLE READ+: still sees 2 (protected)
  Step 5: T1 COMMIT
"""

import asyncpg

from txn_lab.models import IsolationLevel, ScenarioName, Step
from txn_lab.scenarios.base import BaseScenario, begin_with_isolation, make_step, safe_rollback


class PhantomReadScenario(BaseScenario):
    name = ScenarioName.phantom_read
    what_to_look_for = (
        "Step 5: T1's second COUNT. "
        "At READ_COMMITTED it returns 3 (Charlie appeared — phantom!). "
        "At REPEATABLE_READ or SERIALIZABLE it returns 2 (protected)."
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
            # T1 opens. At RR+, the snapshot is locked here.
            await begin_with_isolation(t1, level)
            steps.append(make_step(n, "T1", f"BEGIN (isolation: {level.value})"))

            # T1 counts rows where balance > 50.
            # Initial state: Alice (100) and Bob (200) → count = 2
            first_count = await t1.fetchval(
                "SELECT COUNT(*) FROM txn_lab_accounts WHERE balance > 50"
            )
            assert first_count is not None
            steps.append(make_step(
                n, "T1",
                "SELECT COUNT(*) FROM txn_lab_accounts WHERE balance > 50",
                result=int(first_count),
                note=f"T1 sees {int(first_count)} accounts with balance > 50.",
            ))

            # T2 inserts a NEW row (Charlie, balance=150) and commits.
            # Charlie satisfies the condition "balance > 50".
            await t2.execute("BEGIN")
            await t2.execute(
                "INSERT INTO txn_lab_accounts VALUES (3, 'Charlie', 150.00)"
            )
            await t2.execute("COMMIT")
            steps.append(make_step(
                n, "T2",
                "BEGIN → INSERT INTO txn_lab_accounts VALUES (3, 'Charlie', 150.00) → COMMIT",
                result="committed",
                note="T2 inserted a new row that satisfies T1's query condition.",
            ))

            # T1 re-runs the exact same query.
            # At READ COMMITTED: sees Charlie → count = 3 (phantom!)
            # At REPEATABLE READ+: snapshot unchanged → count still = 2
            second_count = await t1.fetchval(
                "SELECT COUNT(*) FROM txn_lab_accounts WHERE balance > 50"
            )
            assert second_count is not None

            anomaly_occurred = (int(second_count) != int(first_count))

            note = (
                f"PHANTOM READ: T1 now sees {int(second_count)} rows — Charlie appeared! "
                f"The set of rows matching the condition changed within T1's transaction."
                if anomaly_occurred else
                f"PROTECTED: T1 still sees {int(second_count)} rows. "
                f"Charlie is invisible — Postgres's snapshot isolation prevents phantom reads "
                f"at {level.value}."
            )
            steps.append(make_step(
                n, "T1",
                "SELECT COUNT(*) FROM txn_lab_accounts WHERE balance > 50  (second query)",
                result=int(second_count),
                note=note,
            ))

            await t1.execute("COMMIT")
            steps.append(make_step(n, "T1", "COMMIT", result="committed"))

            if anomaly_occurred:
                explanation = (
                    f"At {level.value}, T1 ran the same COUNT query twice. "
                    f"First: {int(first_count)} rows. "
                    f"T2 inserted Charlie (balance=150) and committed between the two queries. "
                    f"Second: {int(second_count)} rows — Charlie appeared as a phantom. "
                    f"READ COMMITTED takes a new snapshot per statement, so T1's second "
                    f"SELECT sees all rows committed by that moment, including Charlie."
                )
            else:
                explanation = (
                    f"At {level.value}, T1 ran the same COUNT query twice and got "
                    f"{int(first_count)} both times, even though T2 inserted Charlie between them. "
                    f"Postgres holds the snapshot from transaction start for all statements "
                    f"at {level.value}. Charlie's INSERT is invisible to T1 for the duration "
                    f"of T1's transaction — no phantom read."
                )

        except Exception:
            await safe_rollback(t1)
            await safe_rollback(t2)
            raise

        return steps, anomaly_occurred, explanation

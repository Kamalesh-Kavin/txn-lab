"""
lost_update.py — Demonstrates the lost update anomaly.

What is a lost update?
  Both T1 and T2 read the same row, compute a new value based on what they read,
  then both write back. The second writer overwrites the first writer's change
  without knowing about it — that change is "lost".

Classic pattern (read-modify-write in application code):
  T1: read balance (100) → compute 100 + 50 = 150
  T2: read balance (100) → compute 100 + 30 = 130
  T2: write 130 → committed
  T1: write 150 → committed   ← T2's +30 is gone. Total should be 180, got 150.

Why locks don't save you at READ COMMITTED:
  Postgres locks a row during an UPDATE, but the lock is held only for the
  duration of the UPDATE statement, not from the earlier SELECT. T1's SELECT
  took a snapshot and released — it holds no lock. By the time T1 writes, T2
  has already committed a different value, but T1's UPDATE is writing a value
  derived from the OLD snapshot, not T2's new committed value.

When is it prevented?
  READ COMMITTED: anomaly OCCURS — T2's update is lost.

  REPEATABLE READ: Postgres raises a SERIALIZATION FAILURE when T1 tries to
  UPDATE a row that was committed-updated by T2 after T1's snapshot was taken.
  Error: "could not serialize access due to concurrent update"
  The application must catch this and retry the transaction.

  SERIALIZABLE: same serialization failure as RR.

Choreography:
  Step 1: T1 BEGIN
  Step 2: T1 reads Alice's balance → 100
  Step 3: T2 BEGIN
  Step 4: T2 reads Alice's balance → 100 (same)
  Step 5: T2 computes 100 + 30 = 130, UPDATEs, COMMITs
  Step 6: T1 computes 100 + 50 = 150, tries to UPDATE
          → READ COMMITTED: succeeds, writes 150 (T2's +30 lost!)
          → REPEATABLE READ: serialization error — T1 must retry
  Step 7: T1 COMMIT (or handle error)
"""

import asyncpg

from txn_lab.models import IsolationLevel, ScenarioName, Step
from txn_lab.scenarios.base import BaseScenario, begin_with_isolation, make_step, safe_rollback


class LostUpdateScenario(BaseScenario):
    name = ScenarioName.lost_update
    what_to_look_for = (
        "Step 7: T1's UPDATE. "
        "At READ_COMMITTED it silently succeeds and overwrites T2's change (lost update). "
        "At REPEATABLE_READ or SERIALIZABLE Postgres raises a serialization error."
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
            # T1 opens.
            await begin_with_isolation(t1, level)
            steps.append(make_step(n, "T1", f"BEGIN (isolation: {level.value})"))

            # T1 reads Alice's balance. At RR+, snapshot is locked here.
            t1_read = await t1.fetchval(
                "SELECT balance FROM txn_lab_accounts WHERE id = 1"
            )
            assert t1_read is not None
            t1_balance = float(t1_read)
            steps.append(make_step(
                n, "T1",
                "SELECT balance FROM txn_lab_accounts WHERE id = 1",
                result=t1_balance,
                note="T1 reads 100.00. Plans to add 50.",
            ))

            # T2 opens, reads the SAME balance (also 100), computes +30, commits.
            await begin_with_isolation(t2, level)
            steps.append(make_step(n, "T2", f"BEGIN (isolation: {level.value})"))

            t2_read = await t2.fetchval(
                "SELECT balance FROM txn_lab_accounts WHERE id = 1"
            )
            assert t2_read is not None
            t2_balance = float(t2_read)
            steps.append(make_step(
                n, "T2",
                "SELECT balance FROM txn_lab_accounts WHERE id = 1",
                result=t2_balance,
                note="T2 also reads 100.00. Plans to add 30.",
            ))

            # T2 writes its computed value (130) and commits.
            t2_new = t2_balance + 30
            await t2.execute(
                f"UPDATE txn_lab_accounts SET balance = {t2_new} WHERE id = 1"
            )
            await t2.execute("COMMIT")
            steps.append(make_step(
                n, "T2",
                f"UPDATE balance = {t2_new:.2f} WHERE id = 1 → COMMIT",
                result=f"committed — balance is now {t2_new:.2f}",
                note=f"T2 wrote {t2_new:.2f} (100 + 30). Alice's balance is now {t2_new:.2f}.",
            ))

            # T1 now tries to write ITS computed value (150).
            # At READ COMMITTED this succeeds and silently overwrites T2's 130.
            # At REPEATABLE READ / SERIALIZABLE, Postgres detects that the row
            # T1 is trying to update was committed-modified after T1's snapshot
            # and raises ERROR 40001 (serialization failure).
            t1_new = t1_balance + 50
            try:
                await t1.execute(
                    f"UPDATE txn_lab_accounts SET balance = {t1_new} WHERE id = 1"
                )
                await t1.execute("COMMIT")

                # If we get here, the update succeeded — anomaly occurred.
                steps.append(make_step(
                    n, "T1",
                    f"UPDATE balance = {t1_new:.2f} WHERE id = 1 → COMMIT",
                    result=f"committed — balance is now {t1_new:.2f}",
                    note=(
                        f"LOST UPDATE: T1 wrote {t1_new:.2f} (100 + 50), "
                        f"silently overwriting T2's committed value of {t2_new:.2f}. "
                        f"T2's +30 is GONE. Final balance should be 180.00."
                    ),
                ))
                anomaly_occurred = True
                explanation = (
                    f"At {level.value}, both T1 and T2 read Alice's balance as 100.00. "
                    f"T2 added 30 and committed (balance → {t2_new:.2f}). "
                    f"T1 then added 50 to its stale read of 100 and committed "
                    f"(balance → {t1_new:.2f}). "
                    f"T2's +30 is completely lost. The balance should be 180.00 "
                    f"(100 + 50 + 30) but is {t1_new:.2f}. "
                    f"This is a lost update: T1's write was based on a snapshot that "
                    f"was already stale by the time it committed."
                )

            except asyncpg.SerializationError as exc:
                # REPEATABLE READ / SERIALIZABLE path:
                # Postgres detected that T1 is trying to update a row that was
                # modified after T1's snapshot. It refuses and rolls T1 back.
                await safe_rollback(t1)
                steps.append(make_step(
                    n, "T1",
                    f"UPDATE balance = {t1_new:.2f} WHERE id = 1",
                    result=f"SERIALIZATION ERROR: {exc}",
                    note=(
                        "PROTECTED: Postgres detected that the row was modified after "
                        "T1's snapshot and refused the update. "
                        "T1 must retry the entire transaction from scratch."
                    ),
                ))
                anomaly_occurred = False
                explanation = (
                    f"At {level.value}, T1 tried to UPDATE a row that T2 had already "
                    f"committed a change to after T1's snapshot was taken. "
                    f"Postgres raised a serialization error: '{exc}'. "
                    f"T1's transaction was rolled back automatically. "
                    f"The application must catch SQLSTATE 40001 and retry the full transaction. "
                    f"On retry, T1 would read T2's committed value ({t2_new:.2f}) and "
                    f"correctly compute {t2_new + 50:.2f} — no lost update."
                )

        except Exception:
            await safe_rollback(t1)
            await safe_rollback(t2)
            raise

        return steps, anomaly_occurred, explanation

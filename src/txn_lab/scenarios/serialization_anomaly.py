"""
serialization_anomaly.py — Demonstrates the write-skew / serialization anomaly.

What is a serialization anomaly (write-skew)?
  Two transactions each read data that the other will write to. Neither write
  conflicts with the other's write directly, but the combination produces a
  result inconsistent with any possible serial execution.

The classic example (from the Postgres docs):
  Table txn_lab_items:
    class=1: values 10, 20   → SUM = 30
    class=2: values 100, 200 → SUM = 300

  T1: reads SUM of class=1 (30), inserts a new class=2 row with value=30
  T2: reads SUM of class=2 (300), inserts a new class=1 row with value=300

  If T1 ran first, T2 would read SUM(class=2) = 300 + 30 = 330, not 300.
  If T2 ran first, T1 would read SUM(class=1) = 30 + 300 = 330, not 30.
  Neither serial ordering matches what actually happened.

Why REPEATABLE READ misses it:
  RR tracks write-write conflicts on the same row. T1 and T2 write to
  DIFFERENT rows — no row-level conflict. RR has no mechanism to detect the
  read-write dependency cycle spanning both transactions.

Why SERIALIZABLE catches it:
  Postgres SSI adds predicate locks (SIRead) tracking what each transaction
  read. When T2 inserts into class=1, Postgres sees that T1 holds a predicate
  lock on class=1 reads, and T1 holds a predicate lock on class=2 reads which
  T2 wrote to. That's a cycle: T1 reads what T2 wrote (conceptually) and
  T2 reads what T1 wrote (conceptually). One must be rolled back.

Choreography:
  Step 1: T1 BEGIN
  Step 2: T2 BEGIN
  Step 3: T1 reads SUM(class=1) → 30
  Step 4: T2 reads SUM(class=2) → 300
  Step 5: T1 inserts (class=2, value=30)
  Step 6: T2 inserts (class=1, value=300)
  Step 7: T1 COMMIT
  Step 8: T2 COMMIT (or serialization error at SERIALIZABLE)
"""

import asyncpg

from txn_lab.models import IsolationLevel, ScenarioName, Step
from txn_lab.scenarios.base import BaseScenario, begin_with_isolation, make_step, safe_rollback


class SerializationAnomalyScenario(BaseScenario):
    name = ScenarioName.serialization_anomaly
    what_to_look_for = (
        "Step 9: T2's COMMIT attempt. "
        "At READ_COMMITTED or REPEATABLE_READ both commits succeed — inconsistent result. "
        "At SERIALIZABLE one transaction is rolled back with a serialization error."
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
            # Both transactions open simultaneously.
            await begin_with_isolation(t1, level)
            steps.append(make_step(n, "T1", f"BEGIN (isolation: {level.value})"))

            await begin_with_isolation(t2, level)
            steps.append(make_step(n, "T2", f"BEGIN (isolation: {level.value})"))

            # T1 reads SUM of class=1 items.
            # At the start: class=1 has values 10, 20 → sum = 30.
            t1_sum = await t1.fetchval(
                "SELECT SUM(value) FROM txn_lab_items WHERE class = 1"
            )
            assert t1_sum is not None
            t1_sum_val = int(t1_sum)
            steps.append(make_step(
                n, "T1",
                "SELECT SUM(value) FROM txn_lab_items WHERE class = 1",
                result=t1_sum_val,
                note=f"T1 reads SUM(class=1) = {t1_sum_val}. Plans to write this value to class=2.",
            ))

            # T2 reads SUM of class=2 items.
            # At the start: class=2 has values 100, 200 → sum = 300.
            t2_sum = await t2.fetchval(
                "SELECT SUM(value) FROM txn_lab_items WHERE class = 2"
            )
            assert t2_sum is not None
            t2_sum_val = int(t2_sum)
            steps.append(make_step(
                n, "T2",
                "SELECT SUM(value) FROM txn_lab_items WHERE class = 2",
                result=t2_sum_val,
                note=f"T2 reads SUM(class=2) = {t2_sum_val}. Plans to write this value to class=1.",
            ))

            # T1 inserts a new class=2 row with value = what it read from class=1.
            await t1.execute(
                f"INSERT INTO txn_lab_items (class, value) VALUES (2, {t1_sum_val})"
            )
            steps.append(make_step(
                n, "T1",
                f"INSERT INTO txn_lab_items (class=2, value={t1_sum_val})",
                result=f"inserted row: class=2, value={t1_sum_val}",
                note="T1 writes to class=2. T2 already read class=2 — this is the dependency.",
            ))

            # T2 inserts a new class=1 row with value = what it read from class=2.
            await t2.execute(
                f"INSERT INTO txn_lab_items (class, value) VALUES (1, {t2_sum_val})"
            )
            steps.append(make_step(
                n, "T2",
                f"INSERT INTO txn_lab_items (class=1, value={t2_sum_val})",
                result=f"inserted row: class=1, value={t2_sum_val}",
                note="T2 writes to class=1. T1 already read class=1 — circular dependency formed.",
            ))

            # T1 commits. At any isolation level T1's commit should succeed
            # because T2 hasn't committed yet at the point T1 tries.
            try:
                await t1.execute("COMMIT")
                steps.append(make_step(
                    n, "T1",
                    "COMMIT",
                    result="committed",
                ))
            except asyncpg.SerializationError as exc:
                await safe_rollback(t1)
                steps.append(make_step(
                    n, "T1",
                    "COMMIT",
                    result=f"SERIALIZATION ERROR: {exc}",
                    note="T1 was chosen as the victim and rolled back.",
                ))
                # If T1 fails, try to commit T2 cleanly
                try:
                    await t2.execute("COMMIT")
                    steps.append(make_step(n, "T2", "COMMIT", result="committed"))
                except Exception:
                    await safe_rollback(t2)
                return steps, False, (
                    f"At {level.value}, T1 was rolled back due to the serialization "
                    f"dependency cycle. One transaction committed, the other was retried."
                )

            # T2 now tries to commit.
            # At READ COMMITTED or REPEATABLE READ: succeeds (anomaly!)
            # At SERIALIZABLE: Postgres detects the dependency cycle and rolls T2 back.
            try:
                await t2.execute("COMMIT")
                steps.append(make_step(
                    n, "T2",
                    "COMMIT",
                    result="committed",
                    note=(
                        "SERIALIZATION ANOMALY: Both transactions committed. "
                        f"T1 read SUM(class=1)={t1_sum_val} and wrote it to class=2. "
                        f"T2 read SUM(class=2)={t2_sum_val} and wrote it to class=1. "
                        f"But if T1 had run first, T2 would have read {t2_sum_val + t1_sum_val}, not {t2_sum_val}. "
                        f"This outcome is inconsistent with any serial execution."
                    ),
                ))
                anomaly_occurred = True
                explanation = (
                    f"At {level.value}, both T1 and T2 committed successfully. "
                    f"T1 read SUM(class=1)={t1_sum_val} and inserted it into class=2. "
                    f"T2 read SUM(class=2)={t2_sum_val} and inserted it into class=1. "
                    f"The result is inconsistent with any serial ordering: if T1 ran first, "
                    f"T2 would have read {t2_sum_val + t1_sum_val}; "
                    f"if T2 ran first, T1 would have read {t1_sum_val + t2_sum_val}. "
                    f"Neither matches. This is a write-skew / serialization anomaly. "
                    f"{level.value.upper()} does not track read-write dependency cycles, "
                    f"only write-write conflicts on the same row."
                )

            except asyncpg.SerializationError as exc:
                await safe_rollback(t2)
                steps.append(make_step(
                    n, "T2",
                    "COMMIT",
                    result=f"SERIALIZATION ERROR: {exc}",
                    note=(
                        "PROTECTED: Postgres detected the read-write dependency cycle "
                        "(T1 read class=1 which T2 wrote; T2 read class=2 which T1 wrote) "
                        "and rolled back T2. The application must retry T2's transaction."
                    ),
                ))
                anomaly_occurred = False
                explanation = (
                    f"At {level.value}, T2's COMMIT was rejected with a serialization error: "
                    f"'{exc}'. "
                    f"Postgres's SSI (Serializable Snapshot Isolation) detected a circular "
                    f"read-write dependency: T1 read class=1 (which T2 later wrote), and T2 "
                    f"read class=2 (which T1 later wrote). This cycle means the transactions "
                    f"cannot have a consistent serial ordering, so one must be retried. "
                    f"The application catches SQLSTATE 40001 and retries T2 from the start."
                )

        except Exception:
            await safe_rollback(t1)
            await safe_rollback(t2)
            raise

        return steps, anomaly_occurred, explanation

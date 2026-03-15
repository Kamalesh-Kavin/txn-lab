"""
models.py — Pydantic request/response shapes for txn-lab.

Design notes:
  - ScenarioName and IsolationLevel are string enums so the API documents
    itself — FastAPI renders the allowed values in the Swagger UI automatically.
  - Step is the key teaching unit: every individual database action taken by
    either transaction is recorded as one Step so the caller can replay the
    entire scenario chronologically.
  - ScenarioResult carries both the structured steps AND a plain-English
    explanation so the caller doesn't need to interpret the steps themselves.
"""

from enum import Enum
from typing import Any
from pydantic import BaseModel, Field


# ---------------------------------------------------------------------------
# Enums — constrain the valid inputs
# ---------------------------------------------------------------------------

class ScenarioName(str, Enum):
    """
    The five transaction anomaly scenarios we demonstrate.

    Each maps to a concrete scenario class in the scenarios/ sub-package.
    We use str as the base so FastAPI serialises them as plain strings in JSON
    (not {"value": "dirty-read", "name": "dirty_read"} which is the Enum default).
    """
    dirty_read             = "dirty-read"
    non_repeatable_read    = "non-repeatable-read"
    phantom_read           = "phantom-read"
    lost_update            = "lost-update"
    serialization_anomaly  = "serialization-anomaly"


class IsolationLevel(str, Enum):
    """
    The three isolation levels Postgres actually implements.

    READ UNCOMMITTED is omitted because Postgres maps it to READ COMMITTED
    internally — there is no difference in behaviour, so surfacing it would
    be confusing for a teaching tool.
    """
    read_committed  = "read_committed"
    repeatable_read = "repeatable_read"
    serializable    = "serializable"


# ---------------------------------------------------------------------------
# REQUEST
# ---------------------------------------------------------------------------

class ScenarioRequest(BaseModel):
    """
    Body sent to POST /scenario.

    Fields:
        scenario        — which anomaly to demonstrate
        isolation_level — the Postgres isolation level to use for both T1 and T2
    """
    scenario: ScenarioName
    isolation_level: IsolationLevel = Field(
        default=IsolationLevel.read_committed,
        description="Isolation level applied to both transactions",
    )


# ---------------------------------------------------------------------------
# RESPONSE
# ---------------------------------------------------------------------------

class Step(BaseModel):
    """
    A single action taken by one of the two transactions during the scenario.

    This is the core teaching unit. Reading the steps in order lets you
    replay exactly what happened, which transaction did it, and what it saw.

    Fields:
        step_number — 1-based sequential index across the whole scenario
        txn         — which transaction performed this action: "T1" or "T2"
        action      — human-readable description of what was done
                      (e.g. "BEGIN", "SELECT balance WHERE id=1", "COMMIT")
        result      — what the action returned or produced.
                      None for BEGIN/COMMIT/ROLLBACK (no result).
                      A scalar for SELECT of a single value.
                      A list for SELECT returning multiple rows.
                      A string like "committed" or "rolled back" for terminal actions.
        note        — optional callout explaining why this step matters
                      (e.g. "T1 sees T2's committed change — non-repeatable read!")
    """
    step_number: int
    txn: str                        # "T1" or "T2"
    action: str
    result: Any = None
    note: str | None = None


class ScenarioResult(BaseModel):
    """
    Full response returned by POST /scenario.

    Fields:
        scenario         — name of the scenario that was run
        isolation_level  — isolation level that was used
        anomaly_occurred — True if the anomaly we were looking for actually happened.
                           False means the isolation level prevented it.
        explanation      — plain-English summary of what happened and why.
        steps            — ordered list of every action both transactions took.
        what_to_look_for — one-liner telling the user which specific step(s)
                           show the interesting behaviour.
    """
    scenario: ScenarioName
    isolation_level: IsolationLevel
    anomaly_occurred: bool
    explanation: str
    steps: list[Step]
    what_to_look_for: str

"""
server.py — FastAPI application for txn-lab.

Endpoints:
  GET  /health      — liveness check; also reports whether the DB is reachable
  GET  /scenarios   — list every available scenario with its metadata
  POST /scenario    — run a scenario at a given isolation level and return the
                      full step-by-step result

Design decisions:

  Lifespan (not @app.on_event):
    FastAPI deprecated on_event("startup") in favour of the lifespan context
    manager in v0.93.  We use lifespan so startup and shutdown are in one place
    and the pool is guaranteed to be alive for the entire request lifecycle.

  Single route for all scenarios:
    We could have /scenario/dirty-read, /scenario/lost-update, etc.  But a
    single POST /scenario with a body keeps the client simple and lets us add
    new scenarios without changing the URL surface.

  Error handling:
    We catch asyncpg.PostgresError and re-raise as HTTP 503 (Service Unavailable).
    All other unexpected errors bubble up as HTTP 500 (Internal Server Error) —
    FastAPI's default behaviour.

  No authentication:
    This is a local teaching tool.  Auth would add noise without benefit.
"""

import os
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException

from txn_lab.models import IsolationLevel, ScenarioName, ScenarioResult, ScenarioRequest
from txn_lab import runner

# Load .env so DATABASE_URL is available when the module is imported.
# python-dotenv is a no-op if the variable is already set in the environment,
# which means Docker / CI can override it without touching .env.
load_dotenv()


# ---------------------------------------------------------------------------
# Lifespan — startup and shutdown
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Manage the asyncpg connection pool for the lifetime of the application.

    On startup:
      Read DATABASE_URL from the environment and pass it to runner.init_pool().
      If the variable is missing we fail loudly — there is no sensible default.

    On shutdown:
      runner.close_pool() drains in-flight connections and closes the pool.
    """
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError(
            "DATABASE_URL environment variable is not set. "
            "Copy .env.example → .env and fill in your Postgres connection string."
        )
    await runner.init_pool(dsn)
    yield
    await runner.close_pool()


# ---------------------------------------------------------------------------
# App instance
# ---------------------------------------------------------------------------

app = FastAPI(
    title="txn-lab",
    description=(
        "Interactive ACID transaction anomaly explorer. "
        "Run any of the five classic anomaly scenarios (dirty read, non-repeatable read, "
        "phantom read, lost update, serialization anomaly) at any Postgres isolation level "
        "and receive a step-by-step trace of exactly what happened."
    ),
    version="0.1.0",
    lifespan=lifespan,
)


# ---------------------------------------------------------------------------
# Scenario metadata — served by GET /scenarios
# ---------------------------------------------------------------------------

# Static descriptions for each scenario.  Keeping these here (rather than in
# the scenario classes) separates the "what does this scenario mean?" prose
# from the "how do I run it?" code.

_SCENARIO_META: dict[ScenarioName, dict[str, Any]] = {
    ScenarioName.dirty_read: {
        "name": ScenarioName.dirty_read,
        "title": "Dirty Read",
        "description": (
            "T2 writes a value without committing. T1 tries to read it. "
            "Postgres ALWAYS prevents this (MVCC snapshot isolation). "
            "Anomaly never occurs regardless of isolation level."
        ),
        "anomaly_possible_at": [],
        "prevented_at": ["read_committed", "repeatable_read", "serializable"],
    },
    ScenarioName.non_repeatable_read: {
        "name": ScenarioName.non_repeatable_read,
        "title": "Non-Repeatable Read",
        "description": (
            "T1 reads a row. T2 updates and commits it. T1 reads the same row again "
            "and sees a different value within the same transaction."
        ),
        "anomaly_possible_at": ["read_committed"],
        "prevented_at": ["repeatable_read", "serializable"],
    },
    ScenarioName.phantom_read: {
        "name": ScenarioName.phantom_read,
        "title": "Phantom Read",
        "description": (
            "T1 runs a range query. T2 inserts a new row that matches the range and commits. "
            "T1 re-runs the same query and sees a new 'phantom' row."
        ),
        "anomaly_possible_at": ["read_committed"],
        "prevented_at": ["repeatable_read", "serializable"],
    },
    ScenarioName.lost_update: {
        "name": ScenarioName.lost_update,
        "title": "Lost Update",
        "description": (
            "Both T1 and T2 read a row, compute a new value, and write back. "
            "The second writer silently overwrites the first writer's change."
        ),
        "anomaly_possible_at": ["read_committed"],
        "prevented_at": ["repeatable_read", "serializable"],
    },
    ScenarioName.serialization_anomaly: {
        "name": ScenarioName.serialization_anomaly,
        "title": "Serialization Anomaly (Write Skew)",
        "description": (
            "T1 and T2 each read a value and make a decision based on it. "
            "Both commit, but the combined result is impossible under any serial execution. "
            "Only SERIALIZABLE prevents this."
        ),
        "anomaly_possible_at": ["read_committed", "repeatable_read"],
        "prevented_at": ["serializable"],
    },
}


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/health", summary="Liveness and DB connectivity check")
async def health() -> dict[str, str]:
    """
    Returns {"status": "ok"} if the app is running and the DB is reachable.
    Returns HTTP 503 if the pool is missing or the DB ping fails.

    This endpoint is useful for:
      - Docker / k8s liveness probes
      - Quick manual check that the server started correctly
    """
    try:
        pool = runner.get_pool()
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Database unreachable: {exc}")
    return {"status": "ok"}


@app.get("/scenarios", summary="List all available scenarios with metadata")
async def list_scenarios() -> list[dict[str, Any]]:
    """
    Return metadata for all five scenarios so a client can display a menu.

    Each entry includes:
      - name           : ScenarioName enum value (use this in POST /scenario)
      - title          : human-friendly display name
      - description    : what the anomaly is and when it occurs
      - anomaly_possible_at : isolation levels where the anomaly can occur
      - prevented_at        : isolation levels that prevent the anomaly
    """
    return list(_SCENARIO_META.values())


@app.post("/scenario", response_model=ScenarioResult, summary="Run a scenario")
async def run_scenario(request: ScenarioRequest) -> ScenarioResult:
    """
    Execute a transaction anomaly scenario and return the full step-by-step trace.

    Request body:
      scenario        — which anomaly to demonstrate (see GET /scenarios for options)
      isolation_level — Postgres isolation level for both transactions
                        (default: read_committed)

    Response:
      ScenarioResult containing:
        - steps             : ordered list of every SQL action taken by T1 and T2
        - anomaly_occurred  : whether the anomaly was actually observed
        - explanation       : plain-English summary of what happened
        - what_to_look_for  : which step number(s) contain the interesting behaviour
    """
    try:
        result = await runner.run_scenario(
            scenario_name=request.scenario,
            isolation_level=request.isolation_level,
        )
    except asyncpg.PostgresError as exc:
        # Surface Postgres errors as 503 rather than 500 — they indicate a DB
        # problem, not a bug in our code.
        raise HTTPException(
            status_code=503,
            detail=f"Postgres error while running scenario: {exc}",
        )
    return result

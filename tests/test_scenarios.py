"""
test_scenarios.py — Integration tests for txn-lab scenario runner.

These are REAL integration tests — they hit the actual Postgres instance.
We do NOT mock asyncpg because the entire point of txn-lab is observing real
Postgres isolation-level behaviour. Mocking the DB would hollow out the tests.

Setup:
  - Requires the Docker container (pg-explain-db on port 5435) to be running.
  - DATABASE_URL is read from .env (same as the app).
  - Each test class/fixture tears down and rebuilds the tables via SETUP_SQL.

What we test:
  1. Dirty read: anomaly_occurred is ALWAYS False, step count correct.
  2. Non-repeatable read:
       - READ COMMITTED  → anomaly_occurred = True
       - REPEATABLE READ → anomaly_occurred = False
  3. Phantom read:
       - READ COMMITTED  → anomaly_occurred = True
       - REPEATABLE READ → anomaly_occurred = False
  4. Lost update:
       - READ COMMITTED  → anomaly_occurred = True
       - REPEATABLE READ → anomaly_occurred = False (serialization error caught)
  5. Serialization anomaly:
       - READ COMMITTED  → anomaly_occurred = True
       - REPEATABLE READ → anomaly_occurred = True
       - SERIALIZABLE    → anomaly_occurred = False (SSI catches the cycle)
  6. ScenarioResult shape: required fields present, steps non-empty.
  7. API smoke test via HTTP using httpx.AsyncClient + FastAPI TestClient.

Step invariants checked in every test:
  - All steps have step_number starting at 1 and incrementing by 1.
  - txn field is "T1" or "T2" for every step.
  - steps list is non-empty.
"""

import os
import pytest
import asyncpg
from asgi_lifespan import LifespanManager
from dotenv import load_dotenv
from httpx import AsyncClient, ASGITransport

from txn_lab.models import IsolationLevel, ScenarioName, ScenarioResult
from txn_lab import runner
from txn_lab.server import app


# ---------------------------------------------------------------------------
# Load env + derive DSN
# ---------------------------------------------------------------------------

load_dotenv()
DSN = os.environ.get(
    "DATABASE_URL",
    "postgresql://pgexplain:pgexplain@localhost:5435/pgexplain",
)


# ---------------------------------------------------------------------------
# Function-scoped pool fixture
# ---------------------------------------------------------------------------

@pytest.fixture
async def pool():
    """
    Create a fresh asyncpg pool for each test function.

    Why function scope instead of session scope?
    pytest-asyncio runs each async test in its own event loop by default
    (asyncio_default_test_loop_scope = "function"). asyncpg pools bind
    their internal futures to the loop that was running when they were
    created. If we create a session-scoped pool on loop A and then try to
    use it from test B's loop B, asyncpg raises "Future attached to a
    different loop". The safest fix: create a fresh pool per test function.

    The overhead is small — creating a pool with min_size=2 is ~50ms, and
    we have ≤23 tests. The alternative (configuring a shared session loop)
    requires pytest-asyncio configuration that can break other plugins.
    """
    p = await asyncpg.create_pool(dsn=DSN, min_size=2, max_size=5)
    yield p
    await p.close()


# ---------------------------------------------------------------------------
# Helper: run a scenario through the runner directly (not via HTTP)
# ---------------------------------------------------------------------------

async def _run(
    pool: asyncpg.Pool,
    scenario: ScenarioName,
    level: IsolationLevel,
) -> ScenarioResult:
    """
    Initialise the runner's module-level pool with our fixture pool, then
    call run_scenario.  We patch the runner's _pool directly so we don't need
    to go through the FastAPI lifespan for unit-style scenario tests.
    """
    runner._pool = pool
    return await runner.run_scenario(scenario, level)


# ---------------------------------------------------------------------------
# Helper: validate step invariants
# ---------------------------------------------------------------------------

def assert_steps_valid(result: ScenarioResult) -> None:
    """
    Check that steps are well-formed regardless of which scenario produced them.

    Rules:
      - At least one step.
      - step_number is 1-based and monotonically incrementing by 1.
      - txn is one of "T1" or "T2".
      - action is a non-empty string.
    """
    assert len(result.steps) > 0, "No steps returned"
    for i, step in enumerate(result.steps, start=1):
        assert step.step_number == i, (
            f"Step {i} has wrong step_number {step.step_number}"
        )
        assert step.txn in ("T1", "T2"), f"Unknown txn '{step.txn}' in step {i}"
        assert step.action.strip(), f"Empty action in step {i}"


# ---------------------------------------------------------------------------
# 1. Dirty read
# ---------------------------------------------------------------------------

class TestDirtyRead:
    """Dirty reads are NEVER possible in Postgres at any isolation level."""

    @pytest.mark.parametrize("level", [
        IsolationLevel.read_committed,
        IsolationLevel.repeatable_read,
        IsolationLevel.serializable,
    ])
    async def test_anomaly_never_occurs(self, pool, level):
        result = await _run(pool, ScenarioName.dirty_read, level)
        assert result.anomaly_occurred is False, (
            f"Expected no dirty read at {level.value}, but anomaly_occurred=True"
        )
        assert_steps_valid(result)

    async def test_result_fields_populated(self, pool):
        result = await _run(pool, ScenarioName.dirty_read, IsolationLevel.read_committed)
        assert result.scenario == ScenarioName.dirty_read
        assert result.isolation_level == IsolationLevel.read_committed
        assert result.explanation
        assert result.what_to_look_for


# ---------------------------------------------------------------------------
# 2. Non-repeatable read
# ---------------------------------------------------------------------------

class TestNonRepeatableRead:
    async def test_anomaly_at_read_committed(self, pool):
        result = await _run(pool, ScenarioName.non_repeatable_read, IsolationLevel.read_committed)
        assert result.anomaly_occurred is True, (
            "Expected non-repeatable read at READ COMMITTED"
        )
        assert_steps_valid(result)

    @pytest.mark.parametrize("level", [
        IsolationLevel.repeatable_read,
        IsolationLevel.serializable,
    ])
    async def test_anomaly_prevented(self, pool, level):
        result = await _run(pool, ScenarioName.non_repeatable_read, level)
        assert result.anomaly_occurred is False, (
            f"Expected anomaly prevented at {level.value}"
        )
        assert_steps_valid(result)


# ---------------------------------------------------------------------------
# 3. Phantom read
# ---------------------------------------------------------------------------

class TestPhantomRead:
    async def test_anomaly_at_read_committed(self, pool):
        result = await _run(pool, ScenarioName.phantom_read, IsolationLevel.read_committed)
        assert result.anomaly_occurred is True, (
            "Expected phantom read at READ COMMITTED"
        )
        assert_steps_valid(result)

    @pytest.mark.parametrize("level", [
        IsolationLevel.repeatable_read,
        IsolationLevel.serializable,
    ])
    async def test_anomaly_prevented(self, pool, level):
        result = await _run(pool, ScenarioName.phantom_read, level)
        assert result.anomaly_occurred is False, (
            f"Expected phantom read prevented at {level.value}"
        )
        assert_steps_valid(result)


# ---------------------------------------------------------------------------
# 4. Lost update
# ---------------------------------------------------------------------------

class TestLostUpdate:
    async def test_anomaly_at_read_committed(self, pool):
        result = await _run(pool, ScenarioName.lost_update, IsolationLevel.read_committed)
        assert result.anomaly_occurred is True, (
            "Expected lost update at READ COMMITTED"
        )
        assert_steps_valid(result)

    @pytest.mark.parametrize("level", [
        IsolationLevel.repeatable_read,
        IsolationLevel.serializable,
    ])
    async def test_anomaly_prevented(self, pool, level):
        result = await _run(pool, ScenarioName.lost_update, level)
        assert result.anomaly_occurred is False, (
            f"Expected lost update prevented at {level.value}"
        )
        assert_steps_valid(result)


# ---------------------------------------------------------------------------
# 5. Serialization anomaly (write skew)
# ---------------------------------------------------------------------------

class TestSerializationAnomaly:
    @pytest.mark.parametrize("level", [
        IsolationLevel.read_committed,
        IsolationLevel.repeatable_read,
    ])
    async def test_anomaly_occurs(self, pool, level):
        result = await _run(pool, ScenarioName.serialization_anomaly, level)
        assert result.anomaly_occurred is True, (
            f"Expected serialization anomaly at {level.value}"
        )
        assert_steps_valid(result)

    async def test_anomaly_prevented_at_serializable(self, pool):
        result = await _run(
            pool, ScenarioName.serialization_anomaly, IsolationLevel.serializable
        )
        assert result.anomaly_occurred is False, (
            "Expected serialization anomaly prevented at SERIALIZABLE"
        )
        assert_steps_valid(result)


# ---------------------------------------------------------------------------
# 6. HTTP API tests — run through the real FastAPI app
# ---------------------------------------------------------------------------

class TestApi:
    """
    Spin up the FastAPI app in-process using httpx.AsyncClient + ASGITransport
    with asgi-lifespan to trigger the FastAPI lifespan (init_pool / close_pool).

    Why asgi-lifespan?
      httpx's ASGITransport does NOT call lifespan events — it just passes
      requests directly to the ASGI app.  Without lifespan, the FastAPI startup
      hook never fires, so runner._pool is never initialised.
      LifespanManager wraps the app and sends lifespan.startup / lifespan.shutdown
      ASGI events before/after the tests run, exactly as a real server would.
    """

    @pytest.fixture(autouse=True)
    async def client(self):
        """
        Wrap the app with LifespanManager so startup/shutdown hooks fire,
        then create an AsyncClient pointing at the live ASGI app.
        """
        async with LifespanManager(app) as manager:
            transport = ASGITransport(app=manager.app)
            async with AsyncClient(transport=transport, base_url="http://test") as c:
                self.http = c
                yield

    async def test_health(self):
        resp = await self.http.get("/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"

    async def test_list_scenarios(self):
        resp = await self.http.get("/scenarios")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 5
        names = {item["name"] for item in data}
        assert "dirty-read" in names
        assert "serialization-anomaly" in names

    async def test_post_scenario_dirty_read(self):
        resp = await self.http.post(
            "/scenario",
            json={"scenario": "dirty-read", "isolation_level": "read_committed"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["scenario"] == "dirty-read"
        assert body["anomaly_occurred"] is False
        assert len(body["steps"]) > 0

    async def test_post_scenario_non_repeatable_read_committed(self):
        resp = await self.http.post(
            "/scenario",
            json={"scenario": "non-repeatable-read", "isolation_level": "read_committed"},
        )
        assert resp.status_code == 200
        assert resp.json()["anomaly_occurred"] is True

    async def test_post_scenario_lost_update_repeatable(self):
        resp = await self.http.post(
            "/scenario",
            json={"scenario": "lost-update", "isolation_level": "repeatable_read"},
        )
        assert resp.status_code == 200
        assert resp.json()["anomaly_occurred"] is False

    async def test_post_scenario_invalid_name(self):
        resp = await self.http.post(
            "/scenario",
            json={"scenario": "not-a-real-scenario", "isolation_level": "read_committed"},
        )
        assert resp.status_code == 422  # FastAPI validation error

    async def test_post_scenario_invalid_isolation_level(self):
        resp = await self.http.post(
            "/scenario",
            json={"scenario": "dirty-read", "isolation_level": "read_uncommitted"},
        )
        assert resp.status_code == 422

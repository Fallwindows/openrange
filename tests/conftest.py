"""Shared fixtures. Tests run against a real Postgres ($TEST_DATABASE_URL)."""
import os
import uuid
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient

from app.main import create_app, make_pool
from app.seed import seed_items, seed_users

TEST_URL = os.environ.get("TEST_DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/review_test")
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def migrated():
    cfg = Config(str(ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(ROOT / "migrations"))
    cfg.set_main_option("sqlalchemy.url", TEST_URL)
    command.upgrade(cfg, "head")


@pytest.fixture(scope="session")
def pool(migrated):
    # Large enough that every thread in a concurrency test gets its own connection.
    p = make_pool(TEST_URL, max_size=60)
    yield p
    p.close()


@pytest.fixture(autouse=True)
def clean_db(pool):
    with pool.connection() as conn:
        conn.execute(
            "TRUNCATE review_decisions, review_observations, submissions, claims, items, users RESTART IDENTITY CASCADE"
        )
        seed_users(conn)
    yield


@pytest.fixture
def conn(pool):
    with pool.connection() as c:
        yield c


@pytest.fixture
def make_items(conn):
    """make_items(n) -> list of new item ids."""
    counter = {"n": 0}

    def _make(n: int = 1) -> list[int]:
        counter["n"] += 1
        return seed_items(conn, n, prefix=f"photos/batch{counter['n']}")

    return _make


@pytest.fixture
def expire_claim(conn):
    """Force a claim's lease into the past, as if its TTL had run out."""

    def _expire(claim_id) -> None:
        with conn.transaction():
            conn.execute("UPDATE claims SET expires_at = now() - interval '1 second' WHERE id = %s", (str(claim_id),))
            conn.execute(
                "UPDATE items SET claim_expires_at = now() - interval '1 second' WHERE current_claim_id = %s",
                (str(claim_id),),
            )

    return _expire


class Api:
    """Small wrapper over TestClient so tests read like the workflow."""

    def __init__(self, client: TestClient):
        self.c = client

    def claim_work(self, user):
        return self.c.post("/work/claims", headers={"X-User-Id": user})

    def submit(self, user, claim_id, answer, key=None):
        key = key or str(uuid.uuid4())
        return self.c.post(f"/work/claims/{claim_id}/submission",
                           headers={"X-User-Id": user, "Idempotency-Key": key}, json={"answer": answer})

    def claim_review(self, user):
        return self.c.post("/review/claims", headers={"X-User-Id": user})

    def observe(self, user, claim_id, answer):
        return self.c.post(f"/review/claims/{claim_id}/observation",
                           headers={"X-User-Id": user}, json={"answer": answer})

    def decide(self, user, claim_id, decision, final_answer=None, key=None):
        key = key or str(uuid.uuid4())
        body = {"decision": decision}
        if final_answer is not None:
            body["final_answer"] = final_answer
        return self.c.post(f"/review/claims/{claim_id}/decision",
                           headers={"X-User-Id": user, "Idempotency-Key": key}, json=body)

    def export(self):
        return self.c.get("/exports/approved")

    def history(self, item_id):
        return self.c.get(f"/items/{item_id}/history")


@pytest.fixture
def api(migrated):
    app = create_app(database_url=TEST_URL, claim_ttl_seconds=300)
    with TestClient(app) as client:
        yield Api(client)

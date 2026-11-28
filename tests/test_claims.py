"""Claiming: queue order, exclusivity, lease expiry, roles, ownership."""
import time

from fastapi.testclient import TestClient

from app.main import create_app
from tests.conftest import TEST_URL
from tests.helpers import count


def test_empty_queue_returns_204(api):
    """Requirement: claiming when no item is available returns 204 No Content, not an error."""
    r = api.claim_work("w1")
    assert r.status_code == 204
    assert r.content == b""


def test_claims_oldest_item_first(api, make_items):
    """Requirement: items are handed out oldest first (FIFO by creation order)."""
    ids = make_items(3)
    got = [api.claim_work("w1").json()["item_id"] for _ in range(3)]
    assert got == sorted(ids)


def test_claimed_item_is_not_given_to_another_worker(api, make_items):
    """Requirement: an item with a live claim is invisible to other workers."""
    make_items(1)
    assert api.claim_work("w1").status_code == 201
    assert api.claim_work("w2").status_code == 204


def test_expired_claim_returns_to_queue_and_goes_to_another_worker(api, make_items, expire_claim):
    """Requirement: a claim whose lease expired puts the item back in the queue (no sweeper
    needed) and another worker can claim it with a new claim id."""
    make_items(1)
    a = api.claim_work("w1").json()
    expire_claim(a["claim_id"])
    b = api.claim_work("w2")
    assert b.status_code == 201
    assert b.json()["item_id"] == a["item_id"]
    assert b.json()["claim_id"] != a["claim_id"]


def test_expired_claim_cannot_submit(api, make_items, expire_claim):
    """Requirement: submitting on an expired claim is refused with 409 stale_claim."""
    make_items(1)
    a = api.claim_work("w1").json()
    expire_claim(a["claim_id"])
    r = api.submit("w1", a["claim_id"], count(3))
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "stale_claim"


def test_superseded_claim_cannot_submit_but_new_holder_can(api, make_items, expire_claim, conn):
    """Requirement: after A's claim expires and w2 reclaims the item, A's late submission is
    rejected (409) and w2's succeeds; exactly one submission is stored, w2's."""
    (item,) = make_items(1)
    a = api.claim_work("w1").json()
    expire_claim(a["claim_id"])
    b = api.claim_work("w2").json()
    late = api.submit("w1", a["claim_id"], count(1))
    assert late.status_code == 409 and late.json()["error"]["code"] == "stale_claim"
    ok = api.submit("w2", b["claim_id"], count(2))
    assert ok.status_code == 201
    rows = conn.execute("SELECT worker_id, count FROM submissions WHERE item_id=%s", (item,)).fetchall()
    assert rows == [{"worker_id": "w2", "count": 2}]


def test_reviewer_cannot_claim_work(api, make_items):
    """Requirement: a user without the worker role gets 403 on work claims."""
    make_items(1)
    r = api.claim_work("r1")
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "not_a_worker"


def test_worker_cannot_claim_review(api, make_items):
    """Requirement: a user without the reviewer role gets 403 on review claims."""
    make_items(1)
    r = api.claim_review("w1")
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "not_a_reviewer"


def test_unknown_user_is_401(api, make_items):
    """Requirement: an unknown X-User-Id is rejected with 401."""
    make_items(1)
    r = api.claim_work("nobody")
    assert r.status_code == 401
    assert r.json()["error"]["code"] == "unknown_user"


def test_cannot_submit_on_someone_elses_claim(api, make_items, conn):
    """Requirement: using another user's claim id is 403 not_your_claim and stores nothing."""
    make_items(1)
    a = api.claim_work("w1").json()
    r = api.submit("w2", a["claim_id"], count(1))
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "not_your_claim"
    assert conn.execute("SELECT count(*) AS n FROM submissions").fetchone()["n"] == 0


def test_claim_expires_in_real_time(migrated, make_items):
    """Requirement: with a 1s TTL, an unsubmitted claim becomes reclaimable once the TTL has
    really elapsed (judged by the DB clock, no manual expiry)."""
    make_items(1)
    app = create_app(database_url=TEST_URL, claim_ttl_seconds=1)
    with TestClient(app) as c:
        h1, h2 = {"X-User-Id": "w1"}, {"X-User-Id": "w2"}
        first = c.post("/work/claims", headers=h1)
        assert first.status_code == 201
        assert c.post("/work/claims", headers=h2).status_code == 204  # still leased
        time.sleep(1.3)
        second = c.post("/work/claims", headers=h2)
        assert second.status_code == 201
        assert second.json()["item_id"] == first.json()["item_id"]

"""Concurrency: call the service layer from many threads, each on its own connection."""
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

from app import service
from app.errors import AppError

TTL = 300


def race(pool, n, fn):
    """Run fn(conn, i) in n threads released together by a barrier.
    Returns list of ("ok", value) / ("err", AppError)."""
    barrier = threading.Barrier(n)

    def run(i):
        with pool.connection() as c:
            barrier.wait(timeout=30)
            try:
                return ("ok", fn(c, i))
            except AppError as e:
                return ("err", e)

    with ThreadPoolExecutor(max_workers=n) as ex:
        return list(ex.map(run, range(n)))


def _count(conn, table):
    return conn.execute(f"SELECT count(*) AS n FROM {table}").fetchone()["n"]


def test_40_threads_racing_for_10_items_yield_exactly_10_distinct_claims(pool, conn, make_items):
    """Requirement: no double-claiming. 40 concurrent claimers on 10 items -> exactly 10 claims
    on 10 distinct items, 30 get None, 10 claim rows in the DB."""
    make_items(10)
    workers = ["w1", "w2", "w3"]
    res = race(pool, 40, lambda c, i: service.claim_next(c, workers[i % 3], "work", TTL))
    assert all(k == "ok" for k, _ in res)
    got = [v for _, v in res if v is not None]
    assert len(got) == 10
    assert len({g["item_id"] for g in got}) == 10
    assert len({g["claim_id"] for g in got}) == 10
    assert sum(1 for _, v in res if v is None) == 30
    assert _count(conn, "claims") == 10


def test_20_threads_racing_for_one_item_yield_one_claim(pool, conn, make_items):
    """Requirement: a single item is handed to exactly one of 20 concurrent claimers."""
    make_items(1)
    res = race(pool, 20, lambda c, i: service.claim_next(c, ["w1", "w2", "w3"][i % 3], "work", TTL))
    got = [v for _, v in res if v is not None]
    assert len(got) == 1
    assert _count(conn, "claims") == 1


def test_same_key_same_payload_concurrently_gives_one_submission_and_identical_receipts(pool, conn, make_items):
    """Requirement: 10 concurrent copies of one retry (same key+payload) produce exactly one
    submission row and every caller gets the identical receipt."""
    make_items(1)
    claim = service.claim_next(conn, "w1", "work", TTL)
    answer = {"kind": "count", "count": 5}
    res = race(pool, 10, lambda c, i: service.submit(c, "w1", uuid.UUID(claim["claim_id"]), "same-key", answer))
    assert all(k == "ok" for k, _ in res), [v for k, v in res if k == "err"]
    receipts = [v[0] for _, v in res]
    assert all(r == receipts[0] for r in receipts)
    assert sum(1 for _, v in res if v[1] is False) == 1  # exactly one original, rest replays
    assert _count(conn, "submissions") == 1


def test_different_keys_on_same_claim_concurrently_only_one_wins(pool, conn, make_items):
    """Requirement: a claim is single-use. 10 concurrent submits with distinct keys -> exactly
    one succeeds, the rest fail with stale_claim, one submission row."""
    make_items(1)
    claim = service.claim_next(conn, "w1", "work", TTL)
    answer = {"kind": "count", "count": 5}
    res = race(pool, 10, lambda c, i: service.submit(c, "w1", uuid.UUID(claim["claim_id"]), f"key-{i}", answer))
    oks = [v for k, v in res if k == "ok"]
    errs = [v for k, v in res if k == "err"]
    assert len(oks) == 1
    assert len(errs) == 9 and all(e.code == "stale_claim" and e.status == 409 for e in errs)
    assert _count(conn, "submissions") == 1


def test_two_reviewers_racing_for_one_review_item_one_claim(pool, conn, make_items):
    """Requirement: a review item is leased to exactly one of two racing reviewers."""
    make_items(1)
    c = service.claim_next(conn, "w1", "work", TTL)
    service.submit(conn, "w1", uuid.UUID(c["claim_id"]), "k", {"kind": "count", "count": 2})
    res = race(pool, 2, lambda cn, i: service.claim_next(cn, ["r1", "r2"][i], "review", TTL))
    got = [v for _, v in res if v is not None]
    assert len(got) == 1
    assert conn.execute("SELECT count(*) AS n FROM claims WHERE kind='review'").fetchone()["n"] == 1


def test_concurrent_claimers_while_claim_expires_reclaim_exactly_once(pool, conn, make_items, expire_claim):
    """Requirement: when a lease expires and many workers race, the item is reclaimed exactly
    once (a total of 2 claims ever exist for it)."""
    (item,) = make_items(1)
    first = service.claim_next(conn, "w1", "work", TTL)
    expire_claim(first["claim_id"])
    res = race(pool, 20, lambda c, i: service.claim_next(c, ["w2", "w3"][i % 2], "work", TTL))
    got = [v for _, v in res if v is not None]
    assert len(got) == 1
    assert got[0]["item_id"] == item and got[0]["claim_id"] != first["claim_id"]
    assert _count(conn, "claims") == 2
    cur = conn.execute("SELECT current_claim_id FROM items").fetchone()["current_claim_id"]
    assert str(cur) == got[0]["claim_id"]


def test_same_key_on_two_claims_concurrently_one_wins_other_409(pool, conn, make_items):
    """Requirement: reusing a retry key with a different payload must fail, even when both
    requests run at the same instant on different items (so they hold different row locks
    and only the UNIQUE(worker_id, idempotency_key) constraint can catch it). The loser must
    get a clean 409, never a 500. Repeated to make the overlapping interleaving likely."""
    for round_ in range(5):
        make_items(2)
        a = service.claim_next(conn, "w1", "work", TTL)
        b = service.claim_next(conn, "w1", "work", TTL)
        key = f"shared-{round_}"
        claims = [a["claim_id"], b["claim_id"]]
        res = race(pool, 2, lambda c, i: service.submit(c, "w1", uuid.UUID(claims[i]), key, {"kind": "count", "count": 4}))
        oks = [v for k, v in res if k == "ok"]
        errs = [v for k, v in res if k == "err"]
        assert len(oks) == 1 and oks[0][1] is False
        assert len(errs) == 1 and errs[0].code == "idempotency_key_reused" and errs[0].status == 409
        n = conn.execute("SELECT count(*) AS n FROM submissions WHERE idempotency_key = %s", (key,)).fetchone()["n"]
        assert n == 1


def _ready_for_decision(conn, n_items, reviewer="r1"):
    """Put n items through work + review claim + observation. Returns the review claim ids."""
    claim_ids = []
    for i in range(n_items):
        c = service.claim_next(conn, "w1", "work", TTL)
        service.submit(conn, "w1", uuid.UUID(c["claim_id"]), f"work-{uuid.uuid4()}", {"kind": "count", "count": 3})
    for i in range(n_items):
        rc = service.claim_next(conn, reviewer, "review", TTL)
        service.observe(conn, reviewer, uuid.UUID(rc["claim_id"]), {"kind": "count", "count": 3})
        claim_ids.append(rc["claim_id"])
    return claim_ids


def test_same_decision_retried_concurrently_gives_one_decision_and_identical_receipts(pool, conn, make_items):
    """Requirement: a reviewer's decision retried while the original is still in flight returns
    the original receipt (not stale_claim), and only one decision row is stored."""
    make_items(1)
    (rc,) = _ready_for_decision(conn, 1)
    res = race(pool, 8, lambda c, i: service.decide(c, "r1", uuid.UUID(rc), "dk", "approve", None))
    assert all(k == "ok" for k, _ in res), [v for k, v in res if k == "err"]
    receipts = [v[0] for _, v in res]
    assert all(r == receipts[0] for r in receipts)
    assert sum(1 for _, v in res if v[1] is False) == 1
    assert _count(conn, "review_decisions") == 1


def test_same_decision_key_on_two_claims_concurrently_one_wins_other_409(pool, conn, make_items):
    """Requirement: the same decision key used on two different review claims at once records
    exactly one decision; the other request gets 409 idempotency_key_reused, never a 500."""
    for round_ in range(5):
        make_items(2)
        claims = _ready_for_decision(conn, 2)
        key = f"dk-{round_}"
        res = race(pool, 2, lambda c, i: service.decide(c, "r1", uuid.UUID(claims[i]), key, "approve", None))
        oks = [v for k, v in res if k == "ok"]
        errs = [v for k, v in res if k == "err"]
        assert len(oks) == 1
        assert len(errs) == 1 and errs[0].code == "idempotency_key_reused"
        n = conn.execute("SELECT count(*) AS n FROM review_decisions WHERE idempotency_key = %s", (key,)).fetchone()["n"]
        assert n == 1


def test_lease_that_expires_while_waiting_for_the_item_lock_is_rejected(pool, conn, make_items):
    """Requirement: a stale claim cannot be used. If a submit has to wait for the item's row lock
    and the lease expires during that wait, the submit must be rejected once it gets the lock.
    A side transaction holds the lock past the 1-second lease, then rolls back without
    changing the row (so Postgres would not re-check the row on its own)."""
    (item,) = make_items(1)
    claim = service.claim_next(conn, "w1", "work", 1)  # 1-second lease
    with pool.connection() as holder:
        holder.execute("BEGIN")
        holder.execute("SELECT 1 FROM items WHERE id = %s FOR UPDATE", (item,))
        with ThreadPoolExecutor(max_workers=1) as ex:
            fut = ex.submit(lambda: _submit_on_own_conn(pool, claim["claim_id"]))
            import time
            time.sleep(1.5)  # submit is now blocked on the lock and the lease has expired
            holder.execute("ROLLBACK")
            outcome = fut.result(timeout=10)
    assert outcome[0] == "err" and outcome[1].code == "stale_claim"
    assert _count(conn, "submissions") == 0


def _submit_on_own_conn(pool, claim_id):
    with pool.connection() as c:
        try:
            return ("ok", service.submit(c, "w1", uuid.UUID(claim_id), "late", {"kind": "count", "count": 1}))
        except AppError as e:
            return ("err", e)

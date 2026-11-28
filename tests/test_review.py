"""Review: blind observation, self-review ban, rework loop, decisions."""
import psycopg
import pytest

from tests.helpers import UNCLEAR, approve_item, count, review, to_review


def test_review_claim_does_not_reveal_worker_answer(api, make_items):
    """Requirement: the review claim response must not leak the worker's answer (blind review)."""
    make_items(1)
    to_review(api, "w1", count(7))
    rc = api.claim_review("r1")
    assert rc.status_code == 201
    text = rc.text
    assert "answer" not in rc.json() and "worker_submission" not in rc.json()
    assert "count" not in text and "w1" not in text


def test_deciding_before_observing_is_409_observation_required(api, make_items, conn):
    """Requirement: a decision needs the reviewer's own recorded observation first."""
    make_items(1)
    to_review(api, "w1", count(7))
    rc = api.claim_review("r1").json()
    r = api.decide("r1", rc["claim_id"], "approve")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "observation_required"
    assert conn.execute("SELECT count(*) AS n FROM review_decisions").fetchone()["n"] == 0


def test_observation_reveals_worker_submission(api, make_items):
    """Requirement: recording the observation reveals the worker's submission."""
    make_items(1)
    to_review(api, "w1", count(7))
    rc = api.claim_review("r1").json()
    obs = api.observe("r1", rc["claim_id"], count(6)).json()
    assert obs["your_answer"] == count(6)
    assert obs["worker_submission"]["answer"] == count(7)
    assert obs["worker_submission"]["worker_id"] == "w1"


def test_same_observation_is_idempotent_different_one_is_409(api, make_items, conn):
    """Requirement: re-sending the same observation returns the same record; changing the
    answer after seeing the worker's is 409 observation_already_recorded."""
    make_items(1)
    to_review(api, "w1", count(7))
    rc = api.claim_review("r1").json()
    first = api.observe("r1", rc["claim_id"], count(6))
    again = api.observe("r1", rc["claim_id"], count(6))
    assert again.status_code == 201 and again.json() == first.json()
    changed = api.observe("r1", rc["claim_id"], count(7))
    assert changed.status_code == 409
    assert changed.json()["error"]["code"] == "observation_already_recorded"
    assert conn.execute("SELECT count(*) AS n FROM review_observations").fetchone()["n"] == 1


def test_self_review_is_blocked_by_queue_but_other_reviewer_gets_item(api, make_items):
    """Requirement: a user who submitted an item's answer is never handed that item to review
    (204 when it is the only one), while an independent reviewer can."""
    make_items(1)
    to_review(api, "both1", count(3))
    assert api.claim_review("both1").status_code == 204
    assert api.claim_review("r1").status_code == 201


def test_db_trigger_blocks_self_review_observation(api, make_items, conn):
    """Requirement (backstop): even a raw INSERT cannot create a self-review observation."""
    (item,) = make_items(1)
    to_review(api, "both1", count(3))
    sub = conn.execute("SELECT id FROM submissions").fetchone()["id"]
    claim = conn.execute(
        "INSERT INTO claims (item_id, user_id, kind, pass_number, expires_at) "
        "VALUES (%s,'both1','review',1, now()+interval '1 minute') RETURNING id", (item,)).fetchone()["id"]
    with pytest.raises(psycopg.errors.CheckViolation, match="self review"):
        conn.execute(
            "INSERT INTO review_observations (item_id, claim_id, submission_id, reviewer_id, answer_kind, count) "
            "VALUES (%s,%s,%s,'both1','count',3)", (item, claim, sub))


def test_rework_loop_keeps_full_history(api, make_items):
    """Requirement: a returned item goes back to the work queue as pass 2; a different worker
    redoes it and a different reviewer approves; history keeps 2 submissions, 2 observations,
    2 decisions (return then approve) and all claims."""
    (item,) = make_items(1)
    to_review(api, "w1", count(5))
    _, ret = review(api, "r1", count(4), decision="return")
    assert ret.status_code == 201 and ret.json()["decision"] == "return"
    assert ret.json()["final_answer"] is None

    c2 = api.claim_work("w2")
    assert c2.status_code == 201
    assert c2.json()["item_id"] == item and c2.json()["pass_number"] == 2
    assert api.submit("w2", c2.json()["claim_id"], count(6)).status_code == 201
    _, appr = review(api, "r2", count(6))
    assert appr.status_code == 201

    h = api.history(item).json()
    assert h["state"] == "approved" and h["pass_number"] == 2
    assert [s["pass_number"] for s in h["submissions"]] == [1, 2]
    assert [s["answer"] for s in h["submissions"]] == [count(5), count(6)]
    assert len(h["observations"]) == 2
    assert [d["decision"] for d in h["decisions"]] == ["return", "approve"]
    assert [c["kind"] for c in h["claims"]] == ["work", "review", "work", "review"]
    assert all(c["consumed_at"] for c in h["claims"])


def test_approve_with_explicit_final_answer_stores_it(api, make_items):
    """Requirement: an explicit final_answer on approve is what is stored/exported, even if it
    differs from the worker's."""
    make_items(1)
    to_review(api, "w1", count(5))
    _, dec = review(api, "r1", count(8), final_answer=count(8))
    assert dec.json()["final_answer"] == count(8)
    assert api.export().json()[0]["final_answer"] == count(8)


def test_approve_without_final_answer_uses_workers_answer(api, make_items):
    """Requirement: approving with no final_answer approves the worker's answer as-is."""
    make_items(1)
    to_review(api, "w1", count(5))
    _, dec = review(api, "r1", count(5))
    assert dec.json()["final_answer"] == count(5)


def test_approved_unclear_stays_unclear(api, make_items):
    """Requirement: approving a worker's "unclear" keeps it unclear (never coerced to 0)."""
    make_items(1)
    to_review(api, "w1", UNCLEAR)
    _, dec = review(api, "r1", UNCLEAR)
    assert dec.json()["final_answer"] == {"kind": "unclear"}
    assert api.export().json()[0]["final_answer"] == {"kind": "unclear"}


def test_decision_replay_same_key_same_receipt(api, make_items, conn):
    """Requirement: replaying a decision with the same key+payload returns 200, the same receipt
    and the Idempotent-Replayed header; only one decision row exists."""
    make_items(1)
    to_review(api, "w1", count(5))
    rc = api.claim_review("r1").json()
    api.observe("r1", rc["claim_id"], count(5))
    first = api.decide("r1", rc["claim_id"], "approve", key="dk")
    again = api.decide("r1", rc["claim_id"], "approve", key="dk")
    assert first.status_code == 201 and again.status_code == 200
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.json() == first.json()
    assert conn.execute("SELECT count(*) AS n FROM review_decisions").fetchone()["n"] == 1


def test_decision_same_key_different_payload_is_409(api, make_items):
    """Requirement: reusing a decision key with a different body is 409 idempotency_key_reused."""
    make_items(1)
    to_review(api, "w1", count(5))
    rc = api.claim_review("r1").json()
    api.observe("r1", rc["claim_id"], count(5))
    api.decide("r1", rc["claim_id"], "approve", key="dk")
    r = api.decide("r1", rc["claim_id"], "return", key="dk")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "idempotency_key_reused"


def test_expired_review_claim_cannot_observe_or_decide(api, make_items, expire_claim):
    """Requirement: an expired review claim is refused (409 stale_claim) for observe and decide."""
    make_items(1)
    to_review(api, "w1", count(5))
    rc = api.claim_review("r1").json()
    expire_claim(rc["claim_id"])
    o = api.observe("r1", rc["claim_id"], count(5))
    assert o.status_code == 409 and o.json()["error"]["code"] == "stale_claim"
    d = api.decide("r1", rc["claim_id"], "approve")
    assert d.status_code == 409 and d.json()["error"]["code"] == "stale_claim"


def test_expired_review_claim_after_observation_cannot_decide(api, make_items, expire_claim):
    """Requirement: a lease that expires after the observation still blocks the decision."""
    make_items(1)
    to_review(api, "w1", count(5))
    rc = api.claim_review("r1").json()
    api.observe("r1", rc["claim_id"], count(5))
    expire_claim(rc["claim_id"])
    d = api.decide("r1", rc["claim_id"], "approve")
    assert d.status_code == 409 and d.json()["error"]["code"] == "stale_claim"


def test_history_redacts_all_answers_while_item_awaits_review(api, make_items):
    """Requirement: a reviewer cannot learn the worker's answer from GET /items/{id}/history before
    observing: while the item is needs_review, answers_redacted is true and every answer (also
    earlier passes' submissions/observations/decision answers) is null; the raw count never appears."""
    (item,) = make_items(1)
    to_review(api, "w1", count(41))
    h = api.history(item)
    assert h.json()["state"] == "needs_review"
    assert h.json()["answers_redacted"] is True
    assert all(s["answer"] is None for s in h.json()["submissions"])
    assert '"count"' not in h.text
    # after a return + second submission, old-pass answers stay redacted too
    review(api, "r1", count(40), decision="return")
    api.claim_work("w2")  # item back in work queue: state needs_work -> visible, so go on to review
    claim = api.history(item).json()
    assert claim["answers_redacted"] is False  # not in needs_review while being reworked
    wc = [c for c in claim["claims"] if c["kind"] == "work"][-1]
    assert api.submit("w2", wc["claim_id"], count(43)).status_code == 201
    h2 = api.history(item).json()
    assert h2["state"] == "needs_review" and h2["answers_redacted"] is True
    assert len(h2["submissions"]) == 2 and len(h2["observations"]) == 1
    assert all(s["answer"] is None for s in h2["submissions"])
    assert all(o["answer"] is None for o in h2["observations"])
    assert all(d["final_answer"] is None for d in h2["decisions"])


def test_history_shows_answers_when_not_awaiting_review(api, make_items):
    """Requirement: outside needs_review (needs_work, approved) answers_redacted is false and
    answers are shown."""
    (item,) = make_items(1)
    h0 = api.history(item).json()
    assert h0["state"] == "needs_work" and h0["answers_redacted"] is False
    to_review(api, "w1", count(5))
    review(api, "r1", count(5))
    h = api.history(item).json()
    assert h["state"] == "approved" and h["answers_redacted"] is False
    assert h["submissions"][0]["answer"] == count(5)
    assert h["observations"][0]["answer"] == count(5)
    assert h["decisions"][0]["final_answer"] == count(5)


def test_reobserving_with_different_answer_on_new_claim_is_409_same_answer_ok(api, make_items, expire_claim, conn):
    """Requirement: a reviewer cannot change their independent answer for the same submission by
    letting a claim expire and re-claiming: a DIFFERENT answer -> 409 observation_already_recorded,
    the SAME answer -> 201."""
    make_items(1)
    to_review(api, "w1", count(5))
    c1 = api.claim_review("r1").json()
    assert api.observe("r1", c1["claim_id"], count(3)).status_code == 201
    expire_claim(c1["claim_id"])
    c2 = api.claim_review("r1").json()
    assert c2["claim_id"] != c1["claim_id"]
    changed = api.observe("r1", c2["claim_id"], count(9))
    assert changed.status_code == 409
    assert changed.json()["error"]["code"] == "observation_already_recorded"
    same = api.observe("r1", c2["claim_id"], count(3))
    assert same.status_code == 201
    assert same.json()["your_answer"] == count(3)


def test_decision_key_reused_on_a_different_claim_is_409(api, make_items, conn):
    """Requirement: a decision retry key belongs to one request. Reusing it on another item's
    review claim must fail with 409, not silently replay the first item's receipt."""
    make_items(2)
    to_review(api, "w1", count(2))
    to_review(api, "w1", count(3))
    a = api.claim_review("r1").json()
    api.observe("r1", a["claim_id"], count(2))
    assert api.decide("r1", a["claim_id"], "approve", key="dk").status_code == 201
    b = api.claim_review("r1").json()
    api.observe("r1", b["claim_id"], count(3))
    r = api.decide("r1", b["claim_id"], "approve", key="dk")
    assert r.status_code == 409 and r.json()["error"]["code"] == "idempotency_key_reused"
    assert conn.execute("SELECT count(*) AS n FROM review_decisions").fetchone()["n"] == 1
    state = conn.execute("SELECT state FROM items WHERE id = %s", (b["item_id"],)).fetchone()["state"]
    assert state == "needs_review"


def test_worker_from_an_earlier_pass_cannot_claim_a_later_review(api, make_items):
    """Requirement: workers cannot review their own submissions, across passes. both1 counts
    pass 1, it is returned, w2 counts pass 2: both1 still cannot claim the review; r2 can."""
    make_items(1)
    to_review(api, "both1", count(5))
    _, dec = review(api, "r1", count(6), decision="return")
    assert dec.status_code == 201
    to_review(api, "w2", count(6))
    assert api.claim_review("both1").status_code == 204
    assert api.claim_review("r2").status_code == 201

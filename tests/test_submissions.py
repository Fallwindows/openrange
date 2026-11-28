"""Submissions: idempotent retries, answer validation, DB-level guarantees."""
import psycopg
import pytest
from psycopg import errors

from tests.helpers import UNCLEAR, count, review


def _nsubs(conn):
    return conn.execute("SELECT count(*) AS n FROM submissions").fetchone()["n"]


def test_replay_same_key_and_payload_returns_identical_receipt(api, make_items, conn):
    """Requirement: retrying the same key+payload returns 200 with the byte-identical receipt,
    the Idempotent-Replayed: true header, and does not create a second submission."""
    make_items(1)
    claim = api.claim_work("w1").json()
    first = api.submit("w1", claim["claim_id"], count(4), key="k1")
    again = api.submit("w1", claim["claim_id"], count(4), key="k1")
    assert first.status_code == 201
    assert "idempotent-replayed" not in first.headers
    assert again.status_code == 200
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.json() == first.json()
    assert _nsubs(conn) == 1


def test_replay_after_claim_expired_returns_original_receipt(api, make_items, expire_claim, conn):
    """Requirement: a lost-response retry still gets the original receipt even if the claim
    expired in the meantime (the key lookup precedes claim validation)."""
    make_items(1)
    claim = api.claim_work("w1").json()
    first = api.submit("w1", claim["claim_id"], count(4), key="k1")
    expire_claim(claim["claim_id"])
    again = api.submit("w1", claim["claim_id"], count(4), key="k1")
    assert again.status_code == 200
    assert again.json() == first.json()
    assert _nsubs(conn) == 1


def test_replay_after_item_moved_on_returns_original_receipt(api, make_items, conn):
    """Requirement: replay after the item was reviewed and approved still returns the original
    receipt and changes nothing."""
    make_items(1)
    claim = api.claim_work("w1").json()
    first = api.submit("w1", claim["claim_id"], count(4), key="k1")
    _, dec = review(api, "r1", count(4))
    assert dec.status_code == 201
    again = api.submit("w1", claim["claim_id"], count(4), key="k1")
    assert again.status_code == 200
    assert again.json() == first.json()
    assert again.headers["Idempotent-Replayed"] == "true"
    assert _nsubs(conn) == 1
    assert conn.execute("SELECT state FROM items").fetchone()["state"] == "approved"


def test_same_key_different_payload_is_409_idempotency_key_reused(api, make_items, conn):
    """Requirement: reusing a retry key with a different body is rejected (409
    idempotency_key_reused) and does not overwrite the stored answer."""
    make_items(1)
    claim = api.claim_work("w1").json()
    api.submit("w1", claim["claim_id"], count(4), key="k1")
    r = api.submit("w1", claim["claim_id"], count(5), key="k1")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "idempotency_key_reused"
    assert conn.execute("SELECT count FROM submissions").fetchone()["count"] == 4


def test_same_key_on_different_claim_is_409(api, make_items):
    """Requirement: a key already used for one claim cannot be reused for another claim
    (request fingerprint includes the claim id)."""
    make_items(2)
    c1 = api.claim_work("w1").json()
    c2 = api.claim_work("w1").json()
    assert api.submit("w1", c1["claim_id"], count(4), key="k1").status_code == 201
    r = api.submit("w1", c2["claim_id"], count(4), key="k1")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "idempotency_key_reused"


def test_different_keys_on_same_claim_second_is_stale_claim(api, make_items, conn):
    """Requirement: a claim is single-use. A second submit with a NEW key on the same claim is
    409 stale_claim and stores nothing."""
    make_items(1)
    claim = api.claim_work("w1").json()
    assert api.submit("w1", claim["claim_id"], count(4), key="k1").status_code == 201
    r = api.submit("w1", claim["claim_id"], count(4), key="k2")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "stale_claim"
    assert _nsubs(conn) == 1


def test_unclear_and_zero_are_stored_differently(api, make_items, conn):
    """Requirement: "unclear" is not a count of zero. unclear -> answer_kind='unclear', count NULL;
    zero -> answer_kind='count', count 0."""
    make_items(2)
    c1 = api.claim_work("w1").json()
    c2 = api.claim_work("w1").json()
    assert api.submit("w1", c1["claim_id"], UNCLEAR).status_code == 201
    assert api.submit("w1", c2["claim_id"], count(0)).status_code == 201
    rows = {r["item_id"]: r for r in conn.execute("SELECT item_id, answer_kind, count FROM submissions")}
    assert rows[c1["item_id"]]["answer_kind"] == "unclear" and rows[c1["item_id"]]["count"] is None
    assert rows[c2["item_id"]]["answer_kind"] == "count" and rows[c2["item_id"]]["count"] == 0


@pytest.mark.parametrize("bad", [
    {"kind": "unclear", "count": 0},
    {"kind": "count"},
    {"kind": "count", "count": -1},
    {"kind": "count", "count": "5"},
    {"kind": "count", "count": 1.5},
    {"kind": "maybe"},
    {"kind": "count", "count": 2**31},  # larger than the int4 column: 422, not a 500
])
def test_invalid_answer_shapes_are_422_and_not_stored(api, make_items, conn, bad):
    """Requirement: malformed answers (unclear with count, count without number, negative,
    string or fractional count, unknown kind) are rejected with 422 and leave the claim usable."""
    make_items(1)
    claim = api.claim_work("w1").json()
    assert api.submit("w1", claim["claim_id"], bad).status_code == 422
    assert _nsubs(conn) == 0
    assert api.submit("w1", claim["claim_id"], count(1)).status_code == 201


def test_missing_idempotency_key_is_422(api, make_items):
    """Requirement: Idempotency-Key header is mandatory on submit."""
    make_items(1)
    claim = api.claim_work("w1").json()
    r = api.c.post(f"/work/claims/{claim['claim_id']}/submission",
                   headers={"X-User-Id": "w1"}, json={"answer": count(1)})
    assert r.status_code == 422


def _raw_insert(conn, kind, cnt):
    item = conn.execute("INSERT INTO items (photo_ref) VALUES ('raw.jpg') RETURNING id").fetchone()["id"]
    claim = conn.execute(
        "INSERT INTO claims (item_id, user_id, kind, pass_number, expires_at) "
        "VALUES (%s,'w1','work',1, now()+interval '1 minute') RETURNING id", (item,)).fetchone()["id"]
    conn.execute(
        "INSERT INTO submissions (item_id, claim_id, worker_id, pass_number, answer_kind, count, "
        "idempotency_key, request_hash) VALUES (%s,%s,'w1',1,%s,%s,'rk','h')",
        (item, claim, kind, cnt))


def test_db_check_rejects_unclear_with_count_zero(conn):
    """Requirement (defence in depth): the DB itself refuses answer_kind='unclear' with count=0."""
    with pytest.raises(errors.CheckViolation):
        _raw_insert(conn, "unclear", 0)


def test_db_check_accepts_valid_rows(conn):
    """Sanity: the raw-insert helper works for valid rows, so the CheckViolation above is
    caused by the constraint and not by a broken fixture."""
    _raw_insert(conn, "unclear", None)
    assert _nsubs(conn) == 1


def test_submissions_are_append_only(api, make_items, conn):
    """Requirement: submissions are immutable history; UPDATE and DELETE raise (trigger)."""
    make_items(1)
    claim = api.claim_work("w1").json()
    api.submit("w1", claim["claim_id"], count(4))
    with pytest.raises(psycopg.Error, match="append-only"):
        conn.execute("UPDATE submissions SET count = 99")
    with pytest.raises(psycopg.Error, match="append-only"):
        conn.execute("DELETE FROM submissions")
    assert conn.execute("SELECT count FROM submissions").fetchone()["count"] == 4

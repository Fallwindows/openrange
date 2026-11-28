"""Domain operations. All SQL lives here.

Transaction rule: every public function runs as ONE database transaction
(`with conn.transaction():`), on a connection in autocommit mode, so the
boundaries are visible in code. Time always comes from the database clock
(`now()`), never the app server, so lease expiry is judged by one clock.
"""
from __future__ import annotations

import hashlib
import json
from typing import Optional
from uuid import UUID

from psycopg import Connection, errors

from .errors import AppError, conflict, forbidden, not_found

SUBMISSION_KEY_CONSTRAINT = "submissions_worker_key_uniq"
DECISION_KEY_CONSTRAINT = "review_decisions_reviewer_key_uniq"


# ---------------------------------------------------------------- helpers

def request_hash(payload: dict) -> str:
    """Stable fingerprint of a request body, used to detect retry-key reuse."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()


def answer_to_cols(answer: dict) -> tuple[str, Optional[int]]:
    return answer["kind"], (answer["count"] if answer["kind"] == "count" else None)


def cols_to_answer(kind: Optional[str], count: Optional[int]) -> Optional[dict]:
    if kind is None:
        return None
    if kind == "count":
        return {"kind": "count", "count": count}
    return {"kind": "unclear"}


def _iso(ts) -> str:
    return ts.isoformat()


def _get_user(conn: Connection, user_id: str) -> dict:
    user = conn.execute("SELECT * FROM users WHERE id = %s", (user_id,)).fetchone()
    if user is None:
        raise AppError(401, "unknown_user", f"unknown user {user_id!r}")
    return user


def _load_claim_and_lock_item(conn: Connection, user_id: str, claim_id: UUID, kind: str) -> tuple[dict, dict]:
    """Load a claim the caller owns and take a row lock on its item.

    The item row lock (SELECT ... FOR UPDATE) serialises every write to one item:
    submit, observe and decide on the same item can never interleave.
    """
    claim = conn.execute("SELECT * FROM claims WHERE id = %s", (claim_id,)).fetchone()
    if claim is None:
        raise not_found("claim_not_found", "no such claim")
    if claim["user_id"] != user_id:
        raise forbidden("not_your_claim", "this claim belongs to another user")
    if claim["kind"] != kind:
        raise conflict("wrong_claim_kind", f"this is a {claim['kind']} claim, not a {kind} claim")
    item = conn.execute("SELECT * FROM items WHERE id = %s FOR UPDATE", (claim["item_id"],)).fetchone()
    # Judge the lease only AFTER the lock is held, in a separate statement.
    # (An expression in the locking SELECT is evaluated before any lock wait,
    # so a lease that expired while we waited would wrongly look live.)
    # clock_timestamp() is the real current time; now() is the transaction start.
    item["claim_live"] = conn.execute(
        "SELECT claim_expires_at > clock_timestamp() AS live FROM items WHERE id = %s", (item["id"],)
    ).fetchone()["live"]
    return claim, item


def _require_live_claim(item: dict, claim: dict, state: str) -> None:
    """A claim is usable only if it is still the item's current, unexpired lease."""
    if item["current_claim_id"] != claim["id"] or not item["claim_live"] or item["state"] != state:
        raise conflict("stale_claim", "claim has expired, been replaced, or already been used")


# ---------------------------------------------------------------- 01 claim

def claim_next(conn: Connection, user_id: str, kind: str, ttl_seconds: float) -> Optional[dict]:
    """Lease the oldest available item. Returns None if the queue is empty.

    One statement does it all: pick a row with FOR UPDATE SKIP LOCKED (so
    concurrent callers skip rows another transaction is taking instead of
    waiting or double-claiming), insert the claim, and point the item at it.
    "Available" includes items whose previous lease has expired, so expired
    claims return to the queue without a background sweeper.
    """
    with conn.transaction():
        user = _get_user(conn, user_id)
        if kind == "work" and not user["can_work"]:
            raise forbidden("not_a_worker", "user cannot claim work items")
        if kind == "review" and not user["can_review"]:
            raise forbidden("not_a_reviewer", "user cannot claim review items")

        state = "needs_work" if kind == "work" else "needs_review"
        # Reviewers never get an item they submitted an answer for (any pass).
        self_review_filter = (
            "AND NOT EXISTS (SELECT 1 FROM submissions s WHERE s.item_id = i.id AND s.worker_id = %(user)s)"
            if kind == "review"
            else ""
        )
        row = conn.execute(
            f"""
            WITH next_item AS (
                SELECT i.id, i.pass_number FROM items i
                WHERE i.state = %(state)s
                  AND (i.claim_expires_at IS NULL OR i.claim_expires_at <= now())
                  {self_review_filter}
                ORDER BY i.created_at, i.id
                FOR UPDATE OF i SKIP LOCKED
                LIMIT 1
            ), new_claim AS (
                INSERT INTO claims (item_id, user_id, kind, pass_number, expires_at)
                SELECT id, %(user)s, %(kind)s, pass_number, now() + make_interval(secs => %(ttl)s)
                FROM next_item
                RETURNING id, item_id, expires_at
            )
            UPDATE items i
               SET current_claim_id = c.id, claim_expires_at = c.expires_at
              FROM new_claim c
             WHERE i.id = c.item_id
            RETURNING c.id AS claim_id, i.id AS item_id, i.photo_ref, i.pass_number, c.expires_at
            """,
            {"state": state, "user": user_id, "kind": kind, "ttl": float(ttl_seconds)},
        ).fetchone()

    if row is None:
        return None
    return {
        "claim_id": str(row["claim_id"]),
        "kind": kind,
        "item_id": row["item_id"],
        "photo_ref": row["photo_ref"],
        "pass_number": row["pass_number"],
        "expires_at": _iso(row["expires_at"]),
    }


# ---------------------------------------------------------------- 02 submit

def _submission_receipt(sub: dict) -> dict:
    return {
        "submission_id": str(sub["id"]),
        "item_id": sub["item_id"],
        "claim_id": str(sub["claim_id"]),
        "pass_number": sub["pass_number"],
        "answer": cols_to_answer(sub["answer_kind"], sub["count"]),
        "created_at": _iso(sub["created_at"]),
    }


def _find_submission_by_key(conn: Connection, user_id: str, key: str) -> Optional[dict]:
    return conn.execute(
        "SELECT * FROM submissions WHERE worker_id = %s AND idempotency_key = %s", (user_id, key)
    ).fetchone()


def _replay_submission(existing: dict, req_hash: str) -> tuple[dict, bool]:
    if existing["request_hash"] != req_hash:
        raise conflict("idempotency_key_reused", "this retry key was already used with a different request")
    return _submission_receipt(existing), True


def submit(conn: Connection, user_id: str, claim_id: UUID, key: str, answer: dict) -> tuple[dict, bool]:
    """Save a worker's answer. Returns (receipt, replayed).

    Retry-key lookup happens BEFORE any claim check, so replaying a request
    whose response was lost returns the original receipt even after the claim
    has expired. It is repeated after the item lock is taken, so two copies
    of the same request racing each other also resolve to one receipt.
    """
    req_hash = request_hash({"claim_id": str(claim_id), "answer": answer})
    try:
        with conn.transaction():
            existing = _find_submission_by_key(conn, user_id, key)
            if existing:
                return _replay_submission(existing, req_hash)

            claim, item = _load_claim_and_lock_item(conn, user_id, claim_id, "work")

            existing = _find_submission_by_key(conn, user_id, key)  # a racing twin may have committed
            if existing:
                return _replay_submission(existing, req_hash)

            _require_live_claim(item, claim, "needs_work")

            kind, count = answer_to_cols(answer)
            sub = conn.execute(
                """INSERT INTO submissions
                       (item_id, claim_id, worker_id, pass_number, answer_kind, count, idempotency_key, request_hash)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                   RETURNING *""",
                (item["id"], claim["id"], user_id, item["pass_number"], kind, count, key, req_hash),
            ).fetchone()
            conn.execute("UPDATE claims SET consumed_at = now() WHERE id = %s", (claim["id"],))
            conn.execute(
                """UPDATE items SET state = 'needs_review', current_claim_id = NULL, claim_expires_at = NULL,
                                    current_submission_id = %s
                   WHERE id = %s""",
                (sub["id"], item["id"]),
            )
            return _submission_receipt(sub), False
    except errors.UniqueViolation as exc:
        # The same worker + key was committed concurrently under a DIFFERENT item's
        # lock (the key reused on another claim), so the re-check above could not
        # see it. Re-read it: identical request -> receipt, otherwise -> 409.
        if exc.diag.constraint_name != SUBMISSION_KEY_CONSTRAINT:
            raise
        with conn.transaction():
            existing = _find_submission_by_key(conn, user_id, key)
        return _replay_submission(existing, req_hash)


# ---------------------------------------------------------------- 03 review

def _worker_view(sub: dict) -> dict:
    return {
        "submission_id": str(sub["id"]),
        "worker_id": sub["worker_id"],
        "pass_number": sub["pass_number"],
        "answer": cols_to_answer(sub["answer_kind"], sub["count"]),
    }


def observe(conn: Connection, user_id: str, claim_id: UUID, answer: dict) -> dict:
    """Record the reviewer's own (blind) answer, then reveal the worker's.

    The worker's answer is only ever returned from here, after the reviewer's
    answer is stored. Retrying with the same answer is safe (one observation
    per claim); changing the answer after seeing the worker's is refused.
    """
    kind, count = answer_to_cols(answer)
    with conn.transaction():
        claim, item = _load_claim_and_lock_item(conn, user_id, claim_id, "review")

        obs = conn.execute("SELECT * FROM review_observations WHERE claim_id = %s", (claim["id"],)).fetchone()
        if obs is not None:
            if (obs["answer_kind"], obs["count"]) != (kind, count):
                raise conflict("observation_already_recorded",
                               "your independent answer for this claim is already recorded and cannot change")
        else:
            _require_live_claim(item, claim, "needs_review")
            own = conn.execute(
                "SELECT 1 FROM submissions WHERE item_id = %s AND worker_id = %s", (item["id"], user_id)
            ).fetchone()
            if own:
                raise forbidden("self_review", "you cannot review an item you submitted an answer for")
            # A reviewer who already saw this submission (on an earlier, expired claim)
            # cannot record a different "independent" answer by re-claiming.
            prior = conn.execute(
                """SELECT answer_kind, count FROM review_observations
                   WHERE reviewer_id = %s AND submission_id = %s LIMIT 1""",
                (user_id, item["current_submission_id"]),
            ).fetchone()
            if prior is not None and (prior["answer_kind"], prior["count"]) != (kind, count):
                raise conflict("observation_already_recorded",
                               "you already recorded an answer for this submission and saw the worker's answer")
            obs = conn.execute(
                """INSERT INTO review_observations (item_id, claim_id, submission_id, reviewer_id, answer_kind, count)
                   VALUES (%s, %s, %s, %s, %s, %s) RETURNING *""",
                (item["id"], claim["id"], item["current_submission_id"], user_id, kind, count),
            ).fetchone()

        sub = conn.execute("SELECT * FROM submissions WHERE id = %s", (obs["submission_id"],)).fetchone()

    return {
        "observation_id": str(obs["id"]),
        "claim_id": str(claim["id"]),
        "item_id": item["id"],
        "your_answer": cols_to_answer(obs["answer_kind"], obs["count"]),
        "worker_submission": _worker_view(sub),
    }


def _decision_receipt(d: dict) -> dict:
    return {
        "decision_id": str(d["id"]),
        "item_id": d["item_id"],
        "claim_id": str(d["claim_id"]),
        "submission_id": str(d["submission_id"]),
        "observation_id": str(d["observation_id"]),
        "decision": d["decision"],
        "final_answer": cols_to_answer(d["final_answer_kind"], d["final_count"]),
        "created_at": _iso(d["created_at"]),
    }


def _find_decision_by_key(conn: Connection, user_id: str, key: str) -> Optional[dict]:
    return conn.execute(
        "SELECT * FROM review_decisions WHERE reviewer_id = %s AND idempotency_key = %s", (user_id, key)
    ).fetchone()


def _replay_decision(existing: dict, req_hash: str) -> tuple[dict, bool]:
    if existing["request_hash"] != req_hash:
        raise conflict("idempotency_key_reused", "this retry key was already used with a different request")
    return _decision_receipt(existing), True


def decide(conn: Connection, user_id: str, claim_id: UUID, key: str,
           decision: str, final_answer: Optional[dict]) -> tuple[dict, bool]:
    """Approve (with a final answer) or return the item for another pass.

    Same retry-key pattern as submit(). Requires an observation on this claim
    first, which is what makes the review independent.
    """
    req_hash = request_hash({"claim_id": str(claim_id), "decision": decision, "final_answer": final_answer})
    try:
        with conn.transaction():
            existing = _find_decision_by_key(conn, user_id, key)
            if existing:
                return _replay_decision(existing, req_hash)

            claim, item = _load_claim_and_lock_item(conn, user_id, claim_id, "review")

            existing = _find_decision_by_key(conn, user_id, key)
            if existing:
                return _replay_decision(existing, req_hash)

            _require_live_claim(item, claim, "needs_review")

            obs = conn.execute("SELECT * FROM review_observations WHERE claim_id = %s", (claim["id"],)).fetchone()
            if obs is None:
                raise conflict("observation_required", "record your own answer before deciding")

            if decision == "approve":
                if final_answer is None:  # approve the worker's answer as-is
                    sub = conn.execute("SELECT * FROM submissions WHERE id = %s", (obs["submission_id"],)).fetchone()
                    final_kind, final_count = sub["answer_kind"], sub["count"]
                else:
                    final_kind, final_count = answer_to_cols(final_answer)
            else:
                final_kind, final_count = None, None

            d = conn.execute(
                """INSERT INTO review_decisions
                       (item_id, claim_id, submission_id, observation_id, reviewer_id, decision,
                        final_answer_kind, final_count, idempotency_key, request_hash)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING *""",
                (item["id"], claim["id"], obs["submission_id"], obs["id"], user_id, decision,
                 final_kind, final_count, key, req_hash),
            ).fetchone()
            conn.execute("UPDATE claims SET consumed_at = now() WHERE id = %s", (claim["id"],))
            if decision == "approve":
                conn.execute(
                    """UPDATE items SET state = 'approved', approved_decision_id = %s,
                                        current_claim_id = NULL, claim_expires_at = NULL
                       WHERE id = %s""",
                    (d["id"], item["id"]),
                )
            else:
                conn.execute(
                    """UPDATE items SET state = 'needs_work', pass_number = pass_number + 1,
                                        current_submission_id = NULL,
                                        current_claim_id = NULL, claim_expires_at = NULL
                       WHERE id = %s""",
                    (item["id"],),
                )
            return _decision_receipt(d), False
    except errors.UniqueViolation as exc:
        if exc.diag.constraint_name != DECISION_KEY_CONSTRAINT:
            raise
        with conn.transaction():
            existing = _find_decision_by_key(conn, user_id, key)
        return _replay_decision(existing, req_hash)


# ---------------------------------------------------------------- 04 export

def export_approved(conn: Connection) -> list[dict]:
    """One row per approved item. Pending, claimed, in-review and returned items are excluded."""
    rows = conn.execute(
        """SELECT i.id AS item_id, i.photo_ref, d.final_answer_kind, d.final_count,
                  d.submission_id, d.id AS decision_id, d.created_at AS approved_at
           FROM items i
           JOIN review_decisions d ON d.id = i.approved_decision_id
           WHERE i.state = 'approved'
           ORDER BY i.id"""
    ).fetchall()
    return [
        {
            "item_id": r["item_id"],
            "photo_ref": r["photo_ref"],
            "final_answer": cols_to_answer(r["final_answer_kind"], r["final_count"]),
            "submission_revision_id": str(r["submission_id"]),
            "review_decision_id": str(r["decision_id"]),
            "approved_at": _iso(r["approved_at"]),
        }
        for r in rows
    ]


def item_history(conn: Connection, item_id: int) -> dict:
    """Everything that ever happened to one item (debugging / audit).

    While the item is waiting for review, every answer is redacted so this
    endpoint cannot be used to peek at the worker's answer before observing.
    """
    with conn.transaction():
        # One snapshot for all five reads, so the history is internally consistent.
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        item = conn.execute("SELECT * FROM items WHERE id = %s", (item_id,)).fetchone()
        if item is None:
            raise not_found("item_not_found", "no such item")
        claims = conn.execute("SELECT * FROM claims WHERE item_id = %s ORDER BY created_at", (item_id,)).fetchall()
        subs = conn.execute("SELECT * FROM submissions WHERE item_id = %s ORDER BY created_at", (item_id,)).fetchall()
        obs = conn.execute(
            "SELECT * FROM review_observations WHERE item_id = %s ORDER BY created_at", (item_id,)
        ).fetchall()
        decs = conn.execute(
            "SELECT * FROM review_decisions WHERE item_id = %s ORDER BY created_at", (item_id,)
        ).fetchall()
    result = {
        "item_id": item["id"],
        "photo_ref": item["photo_ref"],
        "state": item["state"],
        "pass_number": item["pass_number"],
        "claims": [
            {"claim_id": str(c["id"]), "user_id": c["user_id"], "kind": c["kind"], "pass_number": c["pass_number"],
             "created_at": _iso(c["created_at"]), "expires_at": _iso(c["expires_at"]),
             "consumed_at": _iso(c["consumed_at"]) if c["consumed_at"] else None}
            for c in claims
        ],
        "submissions": [_submission_receipt(s) | {"worker_id": s["worker_id"]} for s in subs],
        "observations": [
            {"observation_id": str(o["id"]), "reviewer_id": o["reviewer_id"], "submission_id": str(o["submission_id"]),
             "answer": cols_to_answer(o["answer_kind"], o["count"]), "created_at": _iso(o["created_at"])}
            for o in obs
        ],
        "decisions": [_decision_receipt(d) | {"reviewer_id": d["reviewer_id"]} for d in decs],
    }
    if item["state"] == "needs_review":
        result["answers_redacted"] = True
        for row in result["submissions"] + result["observations"]:
            row["answer"] = None
        for row in result["decisions"]:
            row["final_answer"] = None
    else:
        result["answers_redacted"] = False
    return result

# Openrange inventory photo review

A small backend service for counting cartons in shelf photos. A worker claims a photo, submits a count (or "unclear"), and a different person reviews it independently and approves it or sends it back for another pass. Approved results are available as a JSON export.

Stack: Python 3.11+, FastAPI, psycopg 3 (raw SQL, no ORM), Postgres 16, Alembic, pytest, uv.

Time spent: started at 2:18 PM, finished in about 50 minutes (limit was four hours).

## Setup and run

```bash
docker compose up -d            # Postgres 16; creates `review` and `review_test` (scripts/create-test-db.sql)
uv sync
uv run alembic upgrade head     # migrate `review` (reads DATABASE_URL, see .env.example)
uv run python scripts/seed.py 20   # seeded users + 20 items
uv run uvicorn app.main:app --reload
```

Defaults match `docker-compose.yml`, so no env vars are needed locally. Override with `DATABASE_URL` and `CLAIM_TTL_SECONDS` (default 300) if you want; see `.env.example`.

Tests:

```bash
uv run pytest
```

Tests use `TEST_DATABASE_URL` (default `postgresql://postgres:postgres@localhost:5432/review_test`). The session fixture runs the Alembic migrations itself, and each test starts from truncated tables. They run against real Postgres, not mocks, because the behaviour under test is locking and constraints.

Without uv: `pip install fastapi uvicorn "psycopg[binary,pool]" alembic sqlalchemy pytest httpx`, then run the same commands without the `uv run` prefix.

Note: `docker-compose.yml` only runs `create-test-db.sql` on a fresh volume. If the test DB is missing, run `docker compose down -v && docker compose up -d`.

### Tests

64 tests, all against real Postgres. The concurrency tests call the service layer from many threads at once (`ThreadPoolExecutor` + `threading.Barrier`, one pooled connection per thread), so the races are real database races. The concurrency file was also run 20 times in a row without a failure.

| File | What it proves |
|---|---|
| `tests/test_claims.py` | Empty queue is 204; oldest item first; a claimed item isn't handed to anyone else; an expired claim returns to the queue (also with a real 1-second TTL); expired or superseded claims can't submit; role checks; another user's claim is refused |
| `tests/test_submissions.py` | Replay with the same key returns the identical receipt (also after the claim expired, and after the item was approved); same key with a different payload or on another claim is 409; a second submit on a used claim is `stale_claim`; unclear and zero are stored differently; malformed or oversized answers are 422; DB CHECK and append-only triggers |
| `tests/test_review.py` | Review claim doesn't reveal the worker's answer; deciding before observing is 409; observation reveals it; observation can't change after the reveal, including by re-claiming after expiry; self-review blocked by the queue (across passes) and by the DB trigger; history is redacted while awaiting review; full rework loop keeps every row; approve/return; decision replay and key reuse (same and different claim) |
| `tests/test_export.py` | Only approved items; correct submission and decision IDs, including after rework; returned items excluded until re-approved; unclear exported as unclear |
| `tests/test_concurrency.py` | 40 threads on 10 items give exactly 10 distinct claims; 20 on 1 item give 1; reclaim after expiry happens exactly once; two reviewers, one claim; 10 identical concurrent submits give 1 row and identical receipts; distinct keys on one claim give one winner; the same key on two claims at once gives one 201 and one 409 (submit and decide); 8 identical concurrent decisions give 1 row; a lease that expires while the request waits for the row lock is rejected |
| `tests/test_smoke.py` | One end-to-end HTTP run through claim, submit, review, approve and export |

### Stress test

`scripts/stress.py` is a separate script (not part of `pytest`). Simulated workers and reviewers hit a running server over HTTP at once. About a third of submits and decisions are sent as 2-3 identical copies at the same instant; some claims are abandoned so they expire; some submits arrive after expiry; some retries are replayed after expiry; some keys are reused with a different payload. Afterwards it checks every response and the database: no overlapping leases, one submission and one decision per item per pass, nothing written on an expired lease, one row per retry key with identical receipts for every copy, no self-review, unclear never stored with a number, and the export matching the approved items exactly.

```bash
# scratch database + a multi-process server with a short lease
docker compose exec db psql -U postgres -c "CREATE DATABASE review_stress"
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/review_stress
uv run alembic upgrade head
CLAIM_TTL_SECONDS=2 uv run uvicorn app.main:app --port 8020 --workers 4 &
uv run python scripts/stress.py --url http://localhost:8020 --database-url $DATABASE_URL --reset-database --ttl 2
```

`--reset-database` truncates every table in that database. Results on a laptop (4 server processes, 2-second lease):

| Run | Agents | Items | Requests | Duplicate copies | Throughput | Rule violations |
|---|---|---|---|---|---|---|
| default, seed 1 | 65 workers, 25 reviewers | 500 | 10,478 | 986 | 413 req/s | 0 |
| default, seed 2 | 65 workers, 25 reviewers | 500 | 7,954 | 863 | 425 req/s | 0 |
| heavy, seed 3 | 160 workers, 60 reviewers | 2,000 | 39,244 | 4,086 | 387 req/s | 0 |

In the heavy run, 637 items were returned for rework and all 2,000 ended approved and exported once each. This is evidence, not proof: the guarantee comes from the row locks and constraints, and the targeted tests above cover each race on its own.

## Walkthrough with curl

Seeded identities: workers `w1 w2 w3`, reviewers `r1 r2`, and `both1` (can do both). `X-User-Id` is the only "auth". UUIDs below are shortened.

```bash
H=http://localhost:8000

# 1. Worker w1 claims the oldest available item
curl -s -X POST $H/work/claims -H 'X-User-Id: w1'
# 201 {"claim_id":"c1f0...","kind":"work","item_id":1,"photo_ref":"photos/shelf-0001.jpg",
#       "pass_number":1,"expires_at":"2026-11-28T10:05:00.123456+00:00"}
# (204 with no body if nothing is available)

# 2. Submit a count. The Idempotency-Key is chosen by the client.
curl -s -X POST $H/work/claims/c1f0.../submission \
  -H 'X-User-Id: w1' -H 'Idempotency-Key: w1-item1-attempt1' -H 'Content-Type: application/json' \
  -d '{"answer":{"kind":"count","count":12}}'
# 201 {"submission_id":"5a2e...","item_id":1,"claim_id":"c1f0...","pass_number":1,
#       "answer":{"kind":"count","count":12},"created_at":"..."}

# 3. Same request again (e.g. the response was lost). Same receipt, not a new submission.
curl -si -X POST $H/work/claims/c1f0.../submission \
  -H 'X-User-Id: w1' -H 'Idempotency-Key: w1-item1-attempt1' -H 'Content-Type: application/json' \
  -d '{"answer":{"kind":"count","count":12}}'
# HTTP/1.1 200 OK
# idempotent-replayed: true
# {"submission_id":"5a2e...", ...same body as above...}

# Same key, different answer -> 409
#   {"error":{"code":"idempotency_key_reused","message":"this retry key was already used with a different request"}}

# 4. Reviewer r1 claims the item (now in needs_review)
curl -s -X POST $H/review/claims -H 'X-User-Id: r1'
# 201 {"claim_id":"9d77...","kind":"review","item_id":1,"photo_ref":"photos/shelf-0001.jpg",
#       "pass_number":1,"expires_at":"..."}

# 5. r1 records their own answer first. Only this response reveals the worker's answer.
curl -s -X POST $H/review/claims/9d77.../observation \
  -H 'X-User-Id: r1' -H 'Content-Type: application/json' \
  -d '{"answer":{"kind":"count","count":12}}'
# 201 {"observation_id":"b310...","claim_id":"9d77...","item_id":1,
#       "your_answer":{"kind":"count","count":12},
#       "worker_submission":{"submission_id":"5a2e...","worker_id":"w1","pass_number":1,
#                            "answer":{"kind":"count","count":12}}}

# 6. Decide. "approve" without final_answer approves the worker's answer.
curl -s -X POST $H/review/claims/9d77.../decision \
  -H 'X-User-Id: r1' -H 'Idempotency-Key: r1-item1-decision' -H 'Content-Type: application/json' \
  -d '{"decision":"approve"}'
# 201 {"decision_id":"e84c...","item_id":1,"claim_id":"9d77...","submission_id":"5a2e...",
#       "observation_id":"b310...","decision":"approve",
#       "final_answer":{"kind":"count","count":12},"created_at":"..."}
# To send it back instead: {"decision":"return"}  -> item goes to needs_work, pass 2.

# 7. Export
curl -s $H/exports/approved
# [{"item_id":1,"photo_ref":"photos/shelf-0001.jpg","final_answer":{"kind":"count","count":12},
#   "submission_revision_id":"5a2e...","review_decision_id":"e84c...","approved_at":"..."}]

# Extra: full audit trail for one item (claims, submissions, observations, decisions)
curl -s $H/items/1/history
```

An unclear answer is `{"kind":"unclear"}` with no `count`. Sending `{"kind":"unclear","count":0}` is rejected with 422.

## API

All endpoints except the export and history need `X-User-Id`. Endpoints marked "key" also need `Idempotency-Key` (1-200 chars).

| Method and path | Purpose | Notable errors |
|---|---|---|
| `POST /work/claims` | Lease the oldest available `needs_work` item | 204 queue empty; 403 `not_a_worker`; 401 `unknown_user` |
| `POST /work/claims/{id}/submission` (key) | Submit count or unclear. 201 first time, 200 + `Idempotent-Replayed: true` on replay | 409 `stale_claim`, 409 `idempotency_key_reused`, 403 `not_your_claim`, 409 `wrong_claim_kind`, 404 `claim_not_found`, 422 |
| `POST /review/claims` | Lease the oldest `needs_review` item the caller never submitted on | 204 queue empty; 403 `not_a_reviewer`; 401 |
| `POST /review/claims/{id}/observation` | Record the reviewer's own answer, reveal the worker's | 403 `self_review`, 409 `stale_claim`, 409 `observation_already_recorded`, 403 `not_your_claim`, 409 `wrong_claim_kind`, 422 |
| `POST /review/claims/{id}/decision` (key) | `approve` (optional `final_answer`) or `return`. 201 / 200 replay | 409 `observation_required`, 409 `stale_claim`, 409 `idempotency_key_reused`, 403 `not_your_claim`, 422 (e.g. `return` with a final answer) |
| `GET /exports/approved` | Approved items only | none |
| `GET /items/{id}/history` | Full audit trail for an item | 404 `item_not_found` |

Error body shape: `{"error": {"code": "...", "message": "..."}}`. Pydantic validation errors (422) use FastAPI's default shape.

## Data model

- `users`: seeded identities with `can_work` / `can_review`.
- `items`: one row per photo. Holds current state, `pass_number`, and the current lease (`current_claim_id`, `claim_expires_at`). Checks keep the lease columns paired and keep `state = 'approved'` in step with `approved_decision_id`.
- `claims`: every lease ever granted, work or review. Never deleted. `consumed_at` is set when used.
- `submissions`: worker answers, one per work claim. Its id is the "submission revision ID".
- `review_observations`: the reviewer's independent answer, one per review claim.
- `review_decisions`: approve or return, one per review claim. Its id is the "review decision ID".

Enforced in the database, not just the app:

- `submissions`, `review_observations`, `review_decisions` are append-only (triggers reject UPDATE and DELETE).
- `CHECK` constraints on all three: `kind = 'count'` requires `count >= 0`, `kind = 'unclear'` requires `count IS NULL`. So unclear can never be stored as zero.
- `UNIQUE (worker_id, idempotency_key)` and `UNIQUE (reviewer_id, idempotency_key)` back up the retry-key logic.
- `UNIQUE` on `claim_id` in submissions, observations and decisions: one result per lease.
- A trigger on `review_observations` rejects a reviewer who has any submission on that item (self-review backstop).

State machine:

```
needs_work --submit--> needs_review --approve--> approved
    ^                       |
    +-------- return -------+   (pass_number + 1, current submission cleared, old rows kept)
```

## Where transactions begin and end

The connection pool hands out **autocommit** connections, so nothing is in a transaction unless the code opens one. Each write operation in `app/service.py` runs as one explicit `with conn.transaction():` block (submit and decide may open a short second one, described below). The HTTP layer does no database work of its own. Writes use Postgres' default READ COMMITTED; correctness comes from row locks and unique constraints, not a stronger isolation level.

**The serialization point is the `items` row.** Submit, observe and decide take `SELECT ... FOR UPDATE` on the item and hold it until commit, so two writes to the same item run one after the other. Claiming is different: it uses `SKIP LOCKED`, so a claimer never waits on a row someone else is locking. It moves on to the next item (and gets 204 if every eligible item is momentarily locked).

**Claim** (`claim_next`): one transaction covering the user/role lookup and one SQL statement. A CTE picks the oldest eligible item with `FOR UPDATE SKIP LOCKED`, inserts the claim and points the item at it. "Eligible" means `state = needs_work` (or `needs_review`) and either no lease or `claim_expires_at <= now()`. For review it also excludes items the caller submitted on in any pass.

**Submit** (`submit`):
1. Begin.
2. Look up `(user, Idempotency-Key)`. If found, compare the request hash: identical returns the original receipt, different is 409. This comes before any claim check, so a replay works even after the claim expired or was used.
3. Load the claim (must exist, belong to the caller, be a work claim) and `SELECT ... FOR UPDATE` the item.
4. Look up the key again: an identical request may have committed while we waited for the lock.
5. With the lock held, check in a separate statement that the claim is still the item's current lease, that `claim_expires_at > clock_timestamp()`, and that the item is `needs_work`. Otherwise 409 `stale_claim`.
6. Insert the submission, mark the claim consumed, move the item to `needs_review`, clear the lease. Commit.
7. If the INSERT hits `UNIQUE(worker_id, idempotency_key)` (the same key used concurrently on a *different* item, so the lock didn't serialize them), the transaction rolls back, and a second short transaction re-reads the stored row and returns the receipt or 409.

**Observe** (`observe`): one transaction. Load the claim and lock the item. If this claim already has an observation, the same answer returns it and a different one is 409. Otherwise check the lease is live (as in step 5), that the caller never submitted on the item, and that the caller hasn't already observed this same submission on an earlier claim with a different answer. Insert, and only then read the worker's answer for the response.

**Decide** (`decide`): same shape as submit, including the second transaction on a unique-key conflict. Requires an observation on this claim. Approve sets `approved`; return sets `needs_work` with `pass_number + 1`.

**Export** (`export_approved`): a single read statement; no explicit transaction. **History** (`item_history`): one `REPEATABLE READ READ ONLY` transaction so all its reads come from one snapshot; it redacts answers while the item awaits review.

**Time** comes only from the database, never the app server. Leases are set with `now()` in the claim statement and judged with `clock_timestamp()` (the actual current time; `now()` is the transaction's start). The liveness check runs as its own statement *after* the row lock is acquired, so a lease that expires while a request waits for the lock is rejected.

**Expiry is lazy**: nothing sweeps expired leases. The claim query treats an expired lease as available and the liveness check rejects it, so an item is free again the moment its time passes.

## Design decisions and trade-offs

- Reviewers lease items from a review queue just like workers do, so two reviewers cannot work the same item at once.
- A reviewer is excluded from any item they submitted on in **any** pass, which is stricter than "the latest submission". The DB trigger enforces the same rule.
- `approve` without `final_answer` approves the worker's answer as submitted. With `final_answer`, the reviewer can set any valid answer, including one that matches neither their own observation nor the worker's.
- Retry keys are scoped per user, so two users can use the same string. The request hash includes the `claim_id`, so reusing a key on a different claim also counts as a different request.
- Replaying an identical observation after the claim has expired returns the stored result; the first write still requires a live claim.
- A returned item goes back to the shared work queue. The same worker is not blocked from claiming their own returned item.
- A reviewer who returned an item may do the next pass's work on it; only *reviewing* your own submission is blocked.
- While an item is back in `needs_work`, `GET /items/{id}/history` shows earlier passes' answers. Only the submission under review is hidden. History and export have no auth (see below).
- When a reviewer approves with a `final_answer` that differs from the worker's, the export's `submission_revision_id` still points at the reviewed submission. That ID is provenance (what was reviewed); the final answer lives on the decision.
- `claims` is the audit record of leases; `items` only has the current one. Returned passes keep their submissions, observations and decisions.

## What I'd change before production

- **Real auth.** `X-User-Id` is a seeded test identity, not authentication.
- **Retry-key lifetime.** Define a TTL and cleanup for stored keys (and decide what a replay after cleanup should do).
- **Claim lifecycle.** Add heartbeat/extend and an explicit release endpoint, so abandoned work returns to the queue before the TTL.
- **Claim retry safety.** Claiming is not idempotent; a lost response leaves a lease held until it expires.
- **Metrics.** Queue depth, expired-lease count, rework (return) rate, claim-to-submit latency.
- **Export.** Pagination or streaming, and filters such as "approved since".
- **Indexes.** A partial index on available items (state plus no lease) once the table is large.
- **Rate limiting** and **structured logging with request IDs.**
- **Stronger concurrency tools** (SERIALIZABLE or advisory locks) if the rules grow beyond what one item row lock covers.
- **Disagreement policy.** Decide what happens when the reviewer and worker answers differ (third reviewer, escalation, required note).
- **Downstream consumers.** An outbox or event on approval instead of polling the export.

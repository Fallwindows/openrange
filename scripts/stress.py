"""Stress test: many simulated workers and reviewers hit a running server at once,
with duplicated and retried requests, abandoned claims and late submits. Afterwards
the database and every HTTP response are checked against the service's rules.

It is a separate script (not part of `pytest`) because it is slow and needs a
running server. See README "Stress test" for how to run it.

    uv run python scripts/stress.py --url http://localhost:8020 \
        --database-url postgresql://postgres:postgres@localhost:5432/review_stress \
        --reset-database --ttl 2

--reset-database TRUNCATES every table in --database-url. Point it at a scratch database.
--ttl must match the server's CLAIM_TTL_SECONDS (keep it short so claims really expire).
"""
from __future__ import annotations

import argparse
import asyncio
import random
import sys
import time
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass, field

import httpx
import psycopg
from psycopg.rows import dict_row


# ------------------------------------------------------------------ config

@dataclass
class Config:
    url: str
    database_url: str
    ttl: float
    items: int
    workers: int
    reviewers: int
    both: int
    max_seconds: float
    seed: int
    p_duplicate: float = 0.35       # send 2-3 identical copies at the same instant
    p_abandon: float = 0.05         # claim, then never submit (lease must expire)
    p_late: float = 0.03            # submit after the lease expired (must be stale_claim)
    p_retry_after_expiry: float = 0.04  # replay a submit after the lease expired (must replay)
    p_key_reuse: float = 0.05       # same key, different payload (must be 409)
    p_unclear: float = 0.12
    p_return: float = 0.25
    max_passes: int = 3


# ------------------------------------------------------------------ recording

@dataclass
class Stats:
    requests: int = 0
    duplicates_sent: int = 0
    statuses: Counter = field(default_factory=Counter)
    violations: list = field(default_factory=list)
    # key -> list of (status, body) for every response to that key
    submit_responses: dict = field(default_factory=lambda: defaultdict(list))
    decide_responses: dict = field(default_factory=lambda: defaultdict(list))
    # key -> answer first sent with that key
    submit_payloads: dict = field(default_factory=dict)
    events: Counter = field(default_factory=Counter)

    def violation(self, msg: str) -> None:
        self.violations.append(msg)


EXPECTED = {
    "claim": {201, 204},
    "submit": {200, 201, 409},
    "observe": {201, 409},
    "decide": {200, 201, 409},
}


async def call(client: httpx.AsyncClient, stats: Stats, op: str, method: str, path: str, **kw) -> httpx.Response:
    stats.requests += 1
    r = await client.request(method, path, **kw)
    stats.statuses[(op, r.status_code)] += 1
    if r.status_code >= 500 or r.status_code not in EXPECTED[op]:
        stats.violation(f"{op} {path} -> unexpected HTTP {r.status_code}: {r.text[:200]}")
    return r


def random_answer(cfg: Config, rng: random.Random) -> dict:
    if rng.random() < cfg.p_unclear:
        return {"kind": "unclear"}
    return {"kind": "count", "count": rng.randint(0, 40)}


def err_code(r: httpx.Response):
    try:
        return r.json()["error"]["code"]
    except Exception:
        return None


# ------------------------------------------------------------------ agents

async def submit_copies(client, stats, cfg, rng, user, claim_id, key, answer) -> list[httpx.Response]:
    """Send one submit, or 2-3 identical copies at the same instant (lost-response retries)."""
    copies = rng.choice([2, 3]) if rng.random() < cfg.p_duplicate else 1
    stats.duplicates_sent += copies - 1
    stats.submit_payloads.setdefault(key, (user, claim_id, answer))
    headers = {"X-User-Id": user, "Idempotency-Key": key}
    rs = await asyncio.gather(*[
        call(client, stats, "submit", "POST", f"/work/claims/{claim_id}/submission",
             headers=headers, json={"answer": answer})
        for _ in range(copies)
    ])
    for r in rs:
        stats.submit_responses[key].append((r.status_code, r.json() if r.status_code in (200, 201) else err_code(r)))
    return list(rs)


async def worker(client, stats, cfg, rng, user, deadline):
    idle = 0
    while time.monotonic() < deadline:
        r = await call(client, stats, "claim", "POST", "/work/claims", headers={"X-User-Id": user})
        if r.status_code == 204:
            idle += 1
            if idle > 400:  # queue drained for a long time
                return
            await asyncio.sleep(0.05)
            continue
        idle = 0
        claim = r.json()
        cid = claim["claim_id"]

        if rng.random() < cfg.p_abandon:
            stats.events["abandoned_claims"] += 1
            continue  # never submit; the lease must expire and the item must go back to the queue

        answer = random_answer(cfg, rng)
        key = f"{user}-{uuid.uuid4()}"

        if rng.random() < cfg.p_late:
            await asyncio.sleep(cfg.ttl + 0.5)
            rs = await submit_copies(client, stats, cfg, rng, user, cid, key, answer)
            stats.events["late_submits"] += 1
            for x in rs:
                if not (x.status_code == 409 and err_code(x) == "stale_claim"):
                    stats.violation(f"late submit on expired claim {cid} was accepted: HTTP {x.status_code}")
            continue

        await asyncio.sleep(rng.uniform(0, 0.02))  # "counting the photo"
        rs = await submit_copies(client, stats, cfg, rng, user, cid, key, answer)
        if not any(x.status_code in (200, 201) for x in rs):
            continue  # e.g. lease expired under load; checked by invariants, not here

        if rng.random() < cfg.p_key_reuse:
            other = {"kind": "count", "count": (answer.get("count") or 0) + 1}
            x = await call(client, stats, "submit", "POST", f"/work/claims/{cid}/submission",
                           headers={"X-User-Id": user, "Idempotency-Key": key}, json={"answer": other})
            stats.events["key_reuse_attempts"] += 1
            if not (x.status_code == 409 and err_code(x) == "idempotency_key_reused"):
                stats.violation(f"key reuse with a different payload was not rejected: HTTP {x.status_code}")

        if rng.random() < cfg.p_retry_after_expiry:
            await asyncio.sleep(cfg.ttl + 0.3)
            x = await call(client, stats, "submit", "POST", f"/work/claims/{cid}/submission",
                           headers={"X-User-Id": user, "Idempotency-Key": key}, json={"answer": answer})
            stats.events["retries_after_expiry"] += 1
            stats.submit_responses[key].append((x.status_code, x.json() if x.status_code in (200, 201) else err_code(x)))
            if x.status_code != 200:
                stats.violation(f"replay after lease expiry did not return the receipt: HTTP {x.status_code}")


async def reviewer(client, stats, cfg, rng, user, deadline, memory):
    idle = 0
    while time.monotonic() < deadline:
        r = await call(client, stats, "claim", "POST", "/review/claims", headers={"X-User-Id": user})
        if r.status_code == 204:
            idle += 1
            if idle > 400:
                return
            await asyncio.sleep(0.05)
            continue
        idle = 0
        claim = r.json()
        cid, item, pass_no = claim["claim_id"], claim["item_id"], claim["pass_number"]

        if rng.random() < cfg.p_abandon:
            stats.events["abandoned_review_claims"] += 1
            continue

        # A reviewer who saw this pass before must give the same answer again.
        own = memory.setdefault((user, item, pass_no), random_answer(cfg, rng))
        copies = 2 if rng.random() < cfg.p_duplicate else 1
        stats.duplicates_sent += copies - 1
        obs = await asyncio.gather(*[
            call(client, stats, "observe", "POST", f"/review/claims/{cid}/observation",
                 headers={"X-User-Id": user}, json={"answer": own})
            for _ in range(copies)
        ])
        ok = [o for o in obs if o.status_code == 201]
        if not ok:
            continue
        worker_answer = ok[0].json()["worker_submission"]["answer"]

        if pass_no < cfg.max_passes and rng.random() < cfg.p_return:
            body = {"decision": "return"}
        elif rng.random() < 0.2:
            body = {"decision": "approve", "final_answer": own}
        else:
            body = {"decision": "approve"}
            if worker_answer is None:
                stats.violation("observation response did not include the worker's answer")

        key = f"{user}-{uuid.uuid4()}"
        copies = rng.choice([2, 3]) if rng.random() < cfg.p_duplicate else 1
        stats.duplicates_sent += copies - 1
        decs = await asyncio.gather(*[
            call(client, stats, "decide", "POST", f"/review/claims/{cid}/decision",
                 headers={"X-User-Id": user, "Idempotency-Key": key}, json=body)
            for _ in range(copies)
        ])
        for d in decs:
            stats.decide_responses[key].append((d.status_code, d.json() if d.status_code in (200, 201) else err_code(d)))


# ------------------------------------------------------------------ setup

def reset_database(cfg: Config) -> dict:
    users = (
        [(f"sw{i:03d}", f"Stress worker {i}", True, False) for i in range(cfg.workers)]
        + [(f"sr{i:03d}", f"Stress reviewer {i}", False, True) for i in range(cfg.reviewers)]
        + [(f"sb{i:03d}", f"Stress worker/reviewer {i}", True, True) for i in range(cfg.both)]
    )
    with psycopg.connect(cfg.database_url, autocommit=True) as conn:
        conn.execute("TRUNCATE review_decisions, review_observations, submissions, claims, items, users "
                     "RESTART IDENTITY CASCADE")
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO users (id, name, can_work, can_review) VALUES (%s, %s, %s, %s)", users)
        conn.execute("INSERT INTO items (photo_ref) SELECT 'photos/stress-' || lpad(g::text, 5, '0') || '.jpg' "
                     "FROM generate_series(1, %s) g", (cfg.items,))
    return {
        "workers": [u[0] for u in users if u[2]],
        "reviewers": [u[0] for u in users if u[3]],
    }


# ------------------------------------------------------------------ verification

def check_responses(stats: Stats) -> None:
    for kind, table in (("submit", stats.submit_responses), ("decide", stats.decide_responses)):
        for key, rs in table.items():
            bodies = [b for s, b in rs if s in (200, 201)]
            created = sum(1 for s, _ in rs if s == 201)
            if created > 1:
                stats.violation(f"{kind} key {key}: {created} responses were 201 (expected at most one original)")
            if bodies and any(b != bodies[0] for b in bodies):
                stats.violation(f"{kind} key {key}: retries returned different receipts")
            if bodies and created == 0 and kind == "submit":
                stats.violation(f"{kind} key {key}: only replays (200) seen, no original 201")


def check_database(cfg: Config, stats: Stats, http_export: list) -> dict:
    v = stats.violation
    with psycopg.connect(cfg.database_url, autocommit=True, row_factory=dict_row) as conn:
        q = lambda sql, *a: conn.execute(sql, a).fetchall()

        # 1. A result row always belongs to its claim's item, user and kind.
        for row in q("""SELECT s.id FROM submissions s JOIN claims c ON c.id = s.claim_id
                        WHERE c.item_id <> s.item_id OR c.user_id <> s.worker_id OR c.kind <> 'work'"""):
            v(f"submission {row['id']} does not match its claim")
        for row in q("""SELECT d.id FROM review_decisions d JOIN claims c ON c.id = d.claim_id
                        WHERE c.item_id <> d.item_id OR c.user_id <> d.reviewer_id OR c.kind <> 'review'"""):
            v(f"decision {row['id']} does not match its claim")

        # 2. No double work: at most one submission and one decision per item per pass.
        for row in q("SELECT item_id, pass_number, count(*) n FROM submissions GROUP BY 1, 2 HAVING count(*) > 1"):
            v(f"item {row['item_id']} pass {row['pass_number']} has {row['n']} submissions")
        for row in q("""SELECT d.item_id, s.pass_number, count(*) n FROM review_decisions d
                        JOIN submissions s ON s.id = d.submission_id GROUP BY 1, 2 HAVING count(*) > 1"""):
            v(f"item {row['item_id']} pass {row['pass_number']} has {row['n']} decisions")

        # 3. No overlapping leases: a claim that was never used must have expired
        #    before the next claim of the same kind on that item was granted.
        for row in q("""SELECT a.id a_id, b.id b_id, a.item_id FROM claims a
                        JOIN LATERAL (SELECT * FROM claims b WHERE b.item_id = a.item_id AND b.kind = a.kind
                                      AND b.created_at > a.created_at ORDER BY b.created_at LIMIT 1) b ON true
                        WHERE a.consumed_at IS NULL AND b.created_at < a.expires_at"""):
            v(f"item {row['item_id']}: claim {row['b_id']} granted while unexpired claim {row['a_id']} was live")
        for row in q("""SELECT c.id FROM claims c WHERE c.consumed_at IS NOT NULL AND NOT EXISTS
                        (SELECT 1 FROM submissions s WHERE s.claim_id = c.id) AND NOT EXISTS
                        (SELECT 1 FROM review_decisions d WHERE d.claim_id = c.id)"""):
            v(f"claim {row['id']} is marked used but produced nothing")

        # 4. Nothing was accepted on an expired lease.
        for table in ("submissions", "review_observations", "review_decisions"):
            for row in q(f"""SELECT t.id FROM {table} t JOIN claims c ON c.id = t.claim_id
                             WHERE t.created_at >= c.expires_at"""):
                v(f"{table} {row['id']} was written after its lease expired")

        # 5. No self-review: a reviewer never reviews an item they had already counted (any earlier pass).
        #    (Doing the NEXT pass's work after returning an item is allowed, so only earlier submissions count.)
        for row in q("""SELECT o.id FROM review_observations o WHERE EXISTS
                        (SELECT 1 FROM submissions s WHERE s.item_id = o.item_id AND s.worker_id = o.reviewer_id
                           AND s.created_at < o.created_at)"""):
            v(f"observation {row['id']} is a self-review")

        # 6. Every decision has an observation by the same reviewer on the same claim, made first.
        for row in q("""SELECT d.id FROM review_decisions d JOIN review_observations o ON o.id = d.observation_id
                        WHERE o.claim_id <> d.claim_id OR o.reviewer_id <> d.reviewer_id
                           OR o.created_at > d.created_at"""):
            v(f"decision {row['id']} is not backed by its own earlier observation")

        # 7. Unclear is never stored as a number.
        for table, kcol, ccol in (("submissions", "answer_kind", "count"),
                                  ("review_observations", "answer_kind", "count"),
                                  ("review_decisions", "final_answer_kind", "final_count")):
            for row in q(f"SELECT id FROM {table} WHERE {kcol} = 'unclear' AND {ccol} IS NOT NULL"):
                v(f"{table} {row['id']} stores unclear with a count")

        # 8. One stored row per retry key, holding the answer first sent with that key.
        stored = {(r["worker_id"], r["idempotency_key"]): r for r in q("SELECT * FROM submissions")}
        for key, (user, claim_id, answer) in stats.submit_payloads.items():
            row = stored.get((user, key))
            if row is None:
                continue
            got = {"kind": "unclear"} if row["answer_kind"] == "unclear" else {"kind": "count", "count": row["count"]}
            if got != answer or str(row["claim_id"]) != claim_id:
                v(f"submission for key {key} stores {got} on {row['claim_id']}, sent {answer} on {claim_id}")

        # 9. Export: exactly the approved items, once each, with the approving decision's IDs.
        approved = {r["item_id"]: r for r in q(
            """SELECT i.id item_id, d.id decision_id, d.submission_id, d.final_answer_kind, d.final_count
               FROM items i JOIN review_decisions d ON d.id = i.approved_decision_id WHERE i.state = 'approved'""")}
        exported_ids = [row["item_id"] for row in http_export]
        if len(exported_ids) != len(set(exported_ids)):
            v("export lists an item more than once")
        if set(exported_ids) != set(approved):
            v(f"export has {len(set(exported_ids))} items but {len(approved)} are approved")
        for row in http_export:
            a = approved.get(row["item_id"])
            if a is None:
                continue
            final = ({"kind": "unclear"} if a["final_answer_kind"] == "unclear"
                     else {"kind": "count", "count": a["final_count"]})
            if (row["review_decision_id"] != str(a["decision_id"])
                    or row["submission_revision_id"] != str(a["submission_id"]) or row["final_answer"] != final):
                v(f"export row for item {row['item_id']} does not match its approve decision")
        for row in q("""SELECT i.id FROM items i JOIN review_decisions d ON d.id = i.approved_decision_id
                        WHERE d.decision <> 'approve'"""):
            v(f"item {row['id']} is approved by a non-approve decision")

        summary = q("SELECT state, count(*) n FROM items GROUP BY state ORDER BY state")
        totals = {t: q(f"SELECT count(*) n FROM {t}")[0]["n"]
                  for t in ("claims", "submissions", "review_observations", "review_decisions")}
        returns = q("SELECT count(*) n FROM review_decisions WHERE decision = 'return'")[0]["n"]
    return {"states": {r["state"]: r["n"] for r in summary}, "totals": totals, "returns": returns}


# ------------------------------------------------------------------ main

async def run(cfg: Config) -> int:
    rng = random.Random(cfg.seed)
    users = reset_database(cfg)
    stats = Stats()
    memory: dict = {}
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=200)
    async with httpx.AsyncClient(base_url=cfg.url, limits=limits, timeout=30) as client:
        start = time.monotonic()
        deadline = start + cfg.max_seconds
        agents = [worker(client, stats, cfg, random.Random(rng.random()), u, deadline) for u in users["workers"]]
        agents += [reviewer(client, stats, cfg, random.Random(rng.random()), u, deadline, memory)
                   for u in users["reviewers"]]

        async def until_done():
            # Stop early once every item is approved.
            while time.monotonic() < deadline:
                await asyncio.sleep(0.5)
                with psycopg.connect(cfg.database_url, autocommit=True) as c:
                    left = c.execute("SELECT count(*) FROM items WHERE state <> 'approved'").fetchone()[0]
                if left == 0:
                    return

        tasks = [asyncio.create_task(a) for a in agents]
        await until_done()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        elapsed = time.monotonic() - start
        export = (await client.get("/exports/approved")).json()

    check_responses(stats)
    db = check_database(cfg, stats, export)

    print("\n=== Stress test ===")
    print(f"agents: {len(users['workers'])} workers, {len(users['reviewers'])} reviewers "
          f"({cfg.both} can do both); items: {cfg.items}; lease: {cfg.ttl}s; seed: {cfg.seed}")
    print(f"requests: {stats.requests} in {elapsed:.1f}s ({stats.requests / elapsed:.0f} req/s), "
          f"of which {stats.duplicates_sent} were duplicate copies sent at the same instant")
    print("events: " + ", ".join(f"{k}={v}" for k, v in sorted(stats.events.items())))
    print("responses: " + ", ".join(f"{op} {s}={n}" for (op, s), n in sorted(stats.statuses.items())))
    print(f"items by state: {db['states']}; rework returns: {db['returns']}")
    print(f"rows: {db['totals']}; exported rows: {len(export)}")
    if stats.violations:
        print(f"\nVIOLATIONS: {len(stats.violations)}")
        for line in stats.violations[:50]:
            print("  - " + line)
        return 1
    if db["states"].get("approved", 0) != cfg.items:
        print(f"\nNot every item was approved before the time limit ({cfg.max_seconds}s); rules still held.")
    print("\nRule violations: 0")
    return 0


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url", default="http://localhost:8020")
    p.add_argument("--database-url", required=True)
    p.add_argument("--reset-database", action="store_true", help="required: truncates every table first")
    p.add_argument("--ttl", type=float, default=2.0, help="must equal the server's CLAIM_TTL_SECONDS")
    p.add_argument("--items", type=int, default=500)
    p.add_argument("--workers", type=int, default=60)
    p.add_argument("--reviewers", type=int, default=20)
    p.add_argument("--both", type=int, default=5, help="users who can work and review")
    p.add_argument("--max-seconds", type=float, default=120)
    p.add_argument("--seed", type=int, default=1)
    a = p.parse_args()
    if not a.reset_database:
        sys.exit("refusing to run without --reset-database (it truncates every table in --database-url)")
    cfg = Config(url=a.url, database_url=a.database_url, ttl=a.ttl, items=a.items, workers=a.workers,
                 reviewers=a.reviewers, both=a.both, max_seconds=a.max_seconds, seed=a.seed)
    sys.exit(asyncio.run(run(cfg)))


if __name__ == "__main__":
    main()

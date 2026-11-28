"""Workflow helpers shared by the test modules."""


def count(n):
    return {"kind": "count", "count": n}


UNCLEAR = {"kind": "unclear"}


def work(api, user, answer, key=None):
    """Claim the next work item and submit `answer`. Returns (claim, submit_response)."""
    claim = api.claim_work(user).json()
    return claim, api.submit(user, claim["claim_id"], answer, key=key)


def to_review(api, user, answer):
    """Worker `user` claims+submits. Returns the item id."""
    claim, resp = work(api, user, answer)
    assert resp.status_code == 201, resp.text
    return claim["item_id"]


def review(api, reviewer, own_answer, decision="approve", final_answer=None):
    """Reviewer claims next review item, observes, decides. Returns (obs, decision_response)."""
    rc = api.claim_review(reviewer).json()
    obs = api.observe(reviewer, rc["claim_id"], own_answer)
    assert obs.status_code == 201, obs.text
    dec = api.decide(reviewer, rc["claim_id"], decision, final_answer)
    return obs.json(), dec


def approve_item(api, worker, reviewer, answer):
    """Full happy path for the next item; returns (submission receipt, observation, decision receipt)."""
    claim, sub = work(api, worker, answer)
    assert sub.status_code == 201, sub.text
    obs, dec = review(api, reviewer, answer)
    assert dec.status_code == 201, dec.text
    return sub.json(), obs, dec.json()

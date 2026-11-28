def test_full_flow(api, make_items):
    make_items(1)
    claim = api.claim_work("w1").json()
    assert api.submit("w1", claim["claim_id"], {"kind": "count", "count": 7}).status_code == 201
    rclaim = api.claim_review("r1").json()
    assert "answer" not in rclaim and "worker_submission" not in rclaim
    obs = api.observe("r1", rclaim["claim_id"], {"kind": "count", "count": 7}).json()
    assert obs["worker_submission"]["answer"] == {"kind": "count", "count": 7}
    dec = api.decide("r1", rclaim["claim_id"], "approve").json()
    rows = api.export().json()
    assert rows == [{
        "item_id": 1, "photo_ref": rows[0]["photo_ref"], "final_answer": {"kind": "count", "count": 7},
        "submission_revision_id": obs["worker_submission"]["submission_id"],
        "review_decision_id": dec["decision_id"], "approved_at": rows[0]["approved_at"],
    }]

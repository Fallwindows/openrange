"""Export: only approved items, with correct provenance ids."""
from tests.helpers import UNCLEAR, approve_item, count, review, to_review, work


def test_only_approved_items_are_exported(api, make_items, conn):
    """Requirement: the export contains approved items only; needs_work, claimed (work) and
    needs_review items are excluded."""
    make_items(5)
    approve_item(api, "w1", "r1", count(1))   # item 1: approved
    work(api, "w1", count(2))                 # item 2: needs_review
    api.claim_work("w2")                      # item 3: claimed, unsubmitted
    states = [r["state"] for r in conn.execute("SELECT state FROM items ORDER BY id")]
    assert states == ["approved", "needs_review", "needs_work", "needs_work", "needs_work"]
    assert [r["item_id"] for r in api.export().json()] == [1]


def test_exported_ids_match_submission_and_decision(api, make_items):
    """Requirement: submission_revision_id is the approved submission's id and
    review_decision_id is the approving decision's id."""
    make_items(1)
    sub, obs, dec = approve_item(api, "w1", "r1", count(7))
    (row,) = api.export().json()
    assert row["submission_revision_id"] == sub["submission_id"]
    assert row["review_decision_id"] == dec["decision_id"]
    assert row["final_answer"] == count(7)


def test_returned_item_is_excluded_until_reapproved(api, make_items):
    """Requirement: after a return (before re-approval) the item is not exported."""
    make_items(1)
    to_review(api, "w1", count(5))
    review(api, "r1", count(5), decision="return")
    assert api.export().json() == []


def test_item_approved_after_rework_exports_pass2_submission_and_approve_decision(api, make_items):
    """Requirement: an item approved after rework exports the pass-2 submission id and the
    approving decision id, not the earlier submission or the return decision."""
    (item,) = make_items(1)
    to_review(api, "w1", count(5))
    _, ret = review(api, "r1", count(5), decision="return")
    sub2, obs2, dec2 = approve_item(api, "w2", "r2", count(6))
    (row,) = api.export().json()
    h = api.history(item).json()
    assert row["submission_revision_id"] == sub2["submission_id"]
    assert row["review_decision_id"] == dec2["decision_id"]
    assert row["review_decision_id"] != ret.json()["decision_id"]
    assert h["submissions"][0]["submission_id"] != row["submission_revision_id"]
    assert row["final_answer"] == count(6)


def test_unclear_exports_as_unclear_without_count_distinct_from_zero(api, make_items):
    """Requirement: an approved "unclear" exports as {"kind":"unclear"} with no count key,
    distinct from {"kind":"count","count":0}."""
    make_items(2)
    approve_item(api, "w1", "r1", UNCLEAR)
    approve_item(api, "w1", "r1", count(0))
    rows = api.export().json()
    assert rows[0]["final_answer"] == {"kind": "unclear"}
    assert "count" not in rows[0]["final_answer"]
    assert rows[1]["final_answer"] == {"kind": "count", "count": 0}

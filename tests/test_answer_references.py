"""An answer that cites its evidence twice, or too often, is kept."""
import pytest


@pytest.mark.parametrize("quoted,grouped", [(9, 9), (3, 16), (16, 16), (0, 16)])
def test_a_reference_counts_once_and_extra_ones_do_not_refuse_the_answer(quoted, grouped):
    from nullion.request_outcomes import MAX_OUTCOME_EVIDENCE, _research_answer_updates

    refs = [f"E{number:016x}" for number in range(32)]
    first = [{"evidence_ref": ref, "quote": "値"} for ref in refs[:quoted]]
    group = refs[:grouped] if quoted != 3 else refs[1:17]
    updates = _research_answer_updates({
        "outcome_updates": [{"id": "a", "status": "verified", "evidence": first}] if first else [],
        "proofs": [{"outcomes": ["a"], "refs": group}]}, outcomes={"a": {"kind": "fact"}})
    evidence = updates[0]["evidence"]
    # The quoted references come first and stay as they are.
    assert evidence[:quoted] == first
    names = [row["evidence_ref"] for row in evidence]
    assert len(names) == len(set(names)) == min(MAX_OUTCOME_EVIDENCE, len({*refs[:quoted], *group}))


def test_references_with_a_quote_stay_when_there_are_too_many():
    from nullion.request_outcomes import MAX_OUTCOME_EVIDENCE, _research_answer_updates

    refs = [f"E{number:016x}" for number in range(24)]
    quoted = {refs[number]: f"値{number}" for number in (3, 9, 14)}
    evidence = [{"evidence_ref": ref, **({"quote": quoted[ref]} if ref in quoted else {})} for ref in refs[:15]]
    update, = _research_answer_updates({"outcome_updates": [{"id": "a", "status": "verified", "evidence": evidence}],
                                        "proofs": [{"outcomes": ["a"], "refs": refs[8:]}]}, outcomes={"a": {"kind": "fact"}})
    kept = update["evidence"]
    assert len(kept) == MAX_OUTCOME_EVIDENCE
    assert {row["evidence_ref"]: row["quote"] for row in kept if "quote" in row} == quoted
    # What the outcome itself named comes before the shared group.
    assert {row["evidence_ref"] for row in kept} == {*refs[:15], refs[15]}

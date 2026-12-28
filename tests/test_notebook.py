"""A request keeps what it has found out in short sentences that always stand on proof."""
import json

from hypothesis import given, strategies as st

from nullion.notebook import add_field, goal_finding, keep, kept, replace
from nullion.request_outcomes import apply_scope, outcome_only_scope_receipt, refresh, research_findings, snapshot
from nullion.tools import ToolInvocation, ToolResult
from nullion.workflow_recovery import WorkflowCheckpoint

FEE = "Beitrag 42,50 € ab 3. März"


def read(text=FEE, identity="page"):
    return ToolResult(identity, "web_fetch", "completed", {"url": "https://club.example/preise", "text": text})


def proven(finding, *, text=FEE, status="verified"):
    source = read(text)
    checkpoint = WorkflowCheckpoint("run", "chat", "goal")
    declared = apply_scope({}, {"required_outcomes": [{"id": "fee", "description": "Was kostet der Beitrag"}]}, [])
    checkpoint.outcomes = apply_scope(declared, {"outcome_updates": [{
        "id": "fee", "status": status, **({"finding": finding} if finding else {}),
        "evidence": [{"invocation_id": "page", "json_pointer": "/text", "value": text}]}]}, [source])
    return checkpoint, source


def shown(checkpoint, *results, **options):
    return research_findings(checkpoint, results, lambda _: True, **options)


def test_the_sentence_of_a_goal_stands_in_place_of_its_raw_value():
    checkpoint, source = proven("Ab dem 3. März kostet der Beitrag 42,50 €.")
    assert shown(checkpoint, source) == [f"Ab dem 3. März kostet der Beitrag 42,50 €. — {FEE}"]
    plain, source = proven("")
    assert shown(plain, source) == [f"Was kostet der Beitrag — {FEE}"]


def test_a_wrong_sentence_never_stands_without_what_the_source_says():
    text = "Die Erstattung wurde abgelehnt. Betrag 40 €"
    checkpoint, source = proven("Die Erstattung von 40 € wurde bewilligt.", text=text)
    assert shown(checkpoint, source) == [f"Die Erstattung von 40 € wurde bewilligt. — {text}"]
    checkpoint, source = proven(f"Es heißt: {FEE}.")
    assert shown(checkpoint, source) == [f"Es heißt: {FEE}."]


def test_a_number_that_the_passage_does_not_have_is_unconfirmed_and_never_shown_as_found():
    checkpoint, source = proven("Der Beitrag kostet 45 €.")
    assert checkpoint.outcomes["fee"]["finding"]["unconfirmed"] is True
    assert shown(checkpoint, source) == [f"Was kostet der Beitrag — {FEE}"]


@given(cited=st.integers(0, 9999), said=st.integers(0, 9999))
def test_only_the_numbers_of_the_passage_are_confirmed(cited, said):
    note = goal_finding(f"料金は {said} 円", [{"value": f"料金 {cited} 円"}])
    assert note.get("unconfirmed", False) is (cited != said)


def test_a_sentence_goes_with_its_proof():
    checkpoint, source = proven("Der Beitrag ist 42,50 €.")
    changed = read("Beitrag 50 €")
    refresh(checkpoint.outcomes, [changed])
    assert checkpoint.outcomes["fee"]["status"] == "pending" and "finding" not in checkpoint.outcomes["fee"]
    assert shown(checkpoint, changed) == []


def test_an_open_goal_takes_no_sentence():
    declared = apply_scope({}, {"required_outcomes": [{"id": "fee", "description": "Beitrag"}]}, [])
    still_open = apply_scope(declared, {"outcome_updates": [{"id": "fee", "status": "pending", "finding": "42 €"}]}, [])
    assert "finding" not in still_open["fee"]


def test_the_model_sees_its_sentence_beside_the_goal():
    checkpoint, _ = proven("Der Beitrag ist 42,50 €.")
    goal, = snapshot(checkpoint.outcomes)["outcomes"]
    assert goal["finding"] == {"text": "Der Beitrag ist 42,50 €."}


def test_checked_sentences_without_a_goal_need_their_unchanged_source():
    checkpoint, source = proven("")
    proof = checkpoint.outcomes["fee"]["evidence"]
    keep(checkpoint, {"Der Beitrag steigt.": proof, "Es gibt einen Beitrag.": proof})
    assert shown(checkpoint, source, noted=True) == ["Der Beitrag steigt.", "Es gibt einen Beitrag."]
    assert kept(checkpoint, [read("anders")]) == kept(checkpoint, []) == []
    assert shown(checkpoint, source) == [f"Was kostet der Beitrag — {FEE}"]
    replace(checkpoint, ["Es gibt einen Beitrag."])
    assert kept(checkpoint, [source]) == ["Es gibt einen Beitrag."] and kept(checkpoint, []) == []


def restored(checkpoint, findings=None):
    saved = json.loads(json.dumps(checkpoint.to_dict()))
    if findings is not None:
        saved["findings"] = findings
    return WorkflowCheckpoint.restore(saved, workflow_id="run", conversation_id="chat", goal_digest="goal")


def test_a_paused_request_goes_on_with_its_notebook():
    checkpoint, source = proven("Der Beitrag ist 42,50 €.")
    keep(checkpoint, {"Der Beitrag steigt.": checkpoint.outcomes["fee"]["evidence"]})
    again = restored(checkpoint)
    assert kept(again, [source]) == ["Der Beitrag steigt."] and shown(again, source) == [f"Der Beitrag ist 42,50 €. — {FEE}"]
    assert restored(checkpoint, {"x": [{}]}).findings == restored(checkpoint, ["x"]).findings == {}
    assert restored(checkpoint, ["x"]).outcomes == again.outcomes


def test_the_form_offers_the_sentence_and_takes_it_in_a_call_that_only_updates_goals():
    from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC

    update = _SCOPE_REQUEST_TOOL_SPEC.input_schema["properties"]["outcome_updates"]["items"]["properties"]
    assert update["finding"]["maxLength"] == add_field({"items": {"properties": {}}})["items"]["properties"]["finding"]["maxLength"]
    call = ToolInvocation("scope", "request_tool_scope", "me", {"capabilities": [], "outcome_updates": [
        {"id": "fee", "status": "verified", "finding": "42,50 €", "evidence": [{"evidence_ref": "E0123456789abcdef"}]}]})
    assert outcome_only_scope_receipt(call, research_effort=None).status == "completed"

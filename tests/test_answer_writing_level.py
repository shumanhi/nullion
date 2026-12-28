"""Writing an answer uses the lighter level unless the person chose High. A whole quoted name never hides a detail."""
from dataclasses import dataclass
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from nullion.request_outcomes import register_excerpt_reference, register_field_reference
from nullion.tools import ToolResult
from nullion.workflow_reasoning import answer_writing_client


@dataclass
class Client:
    model: str = "saved"
    reasoning_effort: str | None = "medium"


@pytest.mark.parametrize(("chosen", "last_chance", "used"), [
    ("medium", False, "low"), ("medium", True, "low"), ("high", False, "high"), ("high", True, "low"),
    ("low", False, "low"), ("low", True, "low"), (None, False, None)])
def test_a_chosen_high_level_is_kept_while_there_is_time(monkeypatch, chosen, last_chance, used):
    monkeypatch.delenv("NULLION_WORKFLOW_CHECK_REASONING_EFFORT", raising=False)
    client = Client(reasoning_effort=chosen)
    lighter = answer_writing_client(client, last_chance=last_chance)
    assert (lighter.model, lighter.reasoning_effort, client.reasoning_effort) == ("saved", used, chosen)


@pytest.mark.parametrize("last_chance", [False, True])
def test_a_client_without_levels_is_left_alone(last_chance):
    client = SimpleNamespace(model="other")
    assert answer_writing_client(client, last_chance=last_chance) is client


def _shown(name, claim, **field):
    url = "https://shop.test/1"
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "requested_url": url, "page_url": url, "read_kind": "text"}],
        "documents": [{"url": url, "document_title": name, "observed_title": name, "text": name + "\n¥990", "links": [],
                       "atomic_text_capture": True}]})
    publication = PublicationEvidence()
    title = register_field_reference(read, "/documents/0/observed_title", name, publication=publication)
    text = register_excerpt_reference(read, "/documents/0/text", 0, name + "\n¥990", publication=publication)
    publication.admit([title, text])
    definition = {"id": "size", "label": "容量", "kind": "fact", "required": True, **field}
    plan = {"r": {"itemized": {"minimum": 1, "allow_alternative_items": True, "fields": [definition]}}}
    claim = {"id": "size", "publication_status": "supported", **claim, "evidence": {"evidence_ref": title, **claim.get("evidence", {})}}
    item, = _project_itemized_research([{"outcome": "r", "title": {"evidence_ref": title}, "fields": [claim]}], plan,
                                       {"r": read}, publication=publication)
    return item.presentation.fields[0]

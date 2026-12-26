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


@settings(max_examples=40, deadline=None)
@given(st.text(st.characters(categories=("L", "Nd")), min_size=1, max_size=20), st.sampled_from(["樹脂", "Résine blanche,", "حبر أبيض"]))
def test_quoting_the_whole_name_still_shows_the_detail(tail, head):
    name = f"{head} {tail} 900g"
    field = _shown(name, {"statement": "900 g", "evidence": {"quote": name}})
    assert field.value == "900 g" and field.source_url == "https://shop.test/1"


def test_a_name_without_a_statement_or_for_a_date_is_still_no_detail():
    name = "夜の展示 2026-12-25"
    assert _shown(name, {"evidence": {"quote": name}}).value is None
    assert _shown(name, {"statement": "25日", "evidence": {"quote": name}},
                  date_window={"start": "2026-12-25", "end": "2026-12-25"}).value != "25日"


def test_a_doubtful_detail_from_the_name_stays_doubtful():
    field = _shown("樹脂 白 900g", {"publication_status": "partial", "statement": "P1Sに合う", "evidence": {"quote": "樹脂 白 900g"}})
    assert field.value is None


@pytest.mark.parametrize("quoted", [False, True])
def test_quoting_the_name_never_opens_a_whole_table(quoted):
    url, names = "https://shop.test/list", ("光の庭 A100", "海の声 B200")
    table = f"名前\t価格\n{names[0]}\t¥25\n{names[1]}\t¥27"
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "requested_url": url, "page_url": url, "read_kind": "text"}],
        "documents": [{"url": url, "document_title": "一覧", "observed_title": "一覧", "text": table, "links": [],
                       "atomic_text_capture": True, "table_text": table,
                       "table_headers": [{"offset": 0, "columns": ["名前", "価格"]}]}]})
    publication = PublicationEvidence()
    whole = register_excerpt_reference(read, "/documents/0/table_text", 0, table, publication=publication)
    publication.admit([whole])
    evidence = {"evidence_ref": whole, **({"quote": names[0]} if quoted else {})}
    plan = {"r": {"itemized": {"minimum": 1, "allow_alternative_items": True, "fields": [
        {"id": "price", "label": "価格", "kind": "fact", "required": True}]}}}
    items = _project_itemized_research([{"outcome": "r", "title": {"evidence_ref": whole, "quote": names[0]}, "fields": [
        {"id": "price", "publication_status": "supported", "statement": "¥27", "evidence": evidence}]}], plan,
        {"r": read}, publication=publication)
    assert all(item.presentation.fields[0].value != "¥27" for item in items)

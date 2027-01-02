"""A request for the whole of a long document: every piece is read once, and the answer says how much was read."""
import json
from types import SimpleNamespace

import pytest

from nullion import notebook
from nullion.agent_turn import document_portions
from nullion.agent_turn.document_portions import (
    MOST_QUESTIONS, PIECE_CHARS, coverage_line, document_notes_by_place, long_documents, read_long_documents,
)
from nullion.page_answer import PAGE_CHARS, PageEvidence
from nullion.request_sources import request_sources
from nullion.retained_work_context import INSPECT_TOOL
from nullion.tools import ToolResult
from nullion.workflow_recovery import WorkflowCheckpoint

LINE = {"de": "Zeile {}: Der Rat spricht über den Haushalt der Stadt.", "ja": "{}行目: 議会は市の予算について話し合います。"}


def text(size, language="de", name=""):
    lines, length = [], 0
    while length < size:
        lines.append(name + LINE[language].format(len(lines)))
        length += len(lines[-1]) + 1
    return "\n".join(lines)


def pages(identity, *texts, **more):
    return opened(identity, *({"url": f"https://example.test/{identity}/{n}", "document_title": f"Protokoll {identity}{n}", "text": body, **more}
                              for n, body in enumerate(texts)))


def opened(identity, *documents):
    return ToolResult(identity, "browser_read_pages", "completed", {
        "status": "completed", "result_kind": "browser_page_collection", "documents": [{"links": [], **row} for row in documents],
        "pages": [{"status": "completed", "requested_url": row["url"], "page_url": row["url"], "read_kind": "text"} for row in documents]})


def file(identity, body, **more):
    return ToolResult(identity, "file_read", "completed", {"path": f"/tmp/files/{identity}.pdf", "type": "pdf", "content": body, **more})


def part(options):
    return json.loads(options["messages"][0]["content"][0]["text"].split("[BEGIN", 1)[-1].split("\n", 1)[1].rsplit("\n", 1)[0])


def first_line(row):
    line = row["text"].strip().split("\n")[0]
    return {"relevant": "yes", "notes": [{"text": line, "quote": line}]}


class Model:
    def __init__(self, answer=first_line):
        self.answer, self.asked = answer, []

    def create(self, **options):
        row = part(options)
        self.asked.append(row)
        filled = self.answer(row)
        if isinstance(filled, Exception):
            raise filled
        return {"content": [] if filled is None else [{"type": "tool_use", "id": "x", "name": "report_notes", "input": filled}], "usage": {}}


def chat(results, model, *, whole=True, scheduled=False, checkpoint=None, cancelled=lambda: False):
    return SimpleNamespace(
        state={"user_message": "Fass alles zusammen", "messages": [], "tool_flow_context": {"scheduled_task_run": scheduled},
               "tool_results": results, "orchestrator": SimpleNamespace(model_client=model), "cancellation_checker": cancelled},
        usage={}, results=results, budget=None, verified_delivery=False, registry=registry(whole),
        checkpoint=checkpoint or WorkflowCheckpoint("w", "c", "g"))


def registry(whole):
    return SimpleNamespace(turn_tool_scope_decision=SimpleNamespace(whole_documents=whole))


def line(turn):
    return coverage_line(turn.checkpoint, turn.results, turn.registry)


@pytest.mark.parametrize("language", ["de", "ja"])
@pytest.mark.parametrize("make", [pages, file])
def test_every_piece_is_read_once_and_in_full(make, language):
    body = text(3 * PIECE_CHARS - 5_000, language)
    model, turn = Model(), chat([make("a", body)], None)
    turn.state["orchestrator"].model_client = model
    read_long_documents(turn)
    asked = sorted(model.asked, key=lambda row: int(row["characters"].split()[0]))
    assert "".join(row["text"] for row in asked) == body and len(asked) == 3 == turn.usage["model_calls"]
    (notes, whole), = document_notes_by_place(turn.checkpoint, turn.results).values()
    assert whole and [body[note["offset"]:].startswith(note["quote"]) for note in notes] == [True] * 3
    assert line(turn).startswith("I read “") and "completely" in line(turn)
    # The next step reads nothing again, and only what is new.
    read_long_documents(turn)
    assert len(model.asked) == 3
    turn.results.append(make("b", text(2 * PIECE_CHARS + 1_000, language, "b ")))
    read_long_documents(turn)
    assert len(model.asked) == 6 and line(turn).startswith("I read all 2 long documents completely")


def test_other_requests_short_texts_and_jobs_ask_nothing_more():
    model, long = Model(), [pages("a", text(3 * PIECE_CHARS))]
    for turn in (chat(long, model, whole=False), chat(long, model, scheduled=True), chat([pages("a", text(PAGE_CHARS - 1_000))], model)):
        read_long_documents(turn)
        assert not turn.checkpoint.portions
    assert not line(chat(long, model, whole=False))
    assert not model.asked


def test_mails_and_result_pages_are_never_read_this_way_and_many_shorter_pages_are():
    mail = ToolResult("m", "email_read", "completed", {"id": "1", "evidence_scope": {"kind": "email_message"}, "message": {
        "id": "1", "subject": "x", "from": "a@example.test", "date": "2026-12-01", "body": text(3 * PIECE_CHARS)}})
    found = opened("s", {"url": "https://www.google.com/search?q=rat", "document_title": "rat", "text": text(3 * PIECE_CHARS)})
    assert not long_documents(request_sources([mail, found]))
    many = [pages(f"p{n}", text(50_000, name=f"{n} ")) for n in range(4)]
    assert len(long_documents(request_sources(many))) == 4 and not long_documents(request_sources(many[:3]))


UNCLEAR = {
    "unsure": lambda row: {**first_line(row), "relevant": "unsure"},
    "yes without a note": lambda row: {"relevant": "yes", "notes": []},
    "no with a note": lambda row: {**first_line(row), "relevant": "no"},
    "quotes from nowhere": lambda row: {"relevant": "yes", "notes": [{"text": "x", "quote": "nie gesagt"}]},
}


@pytest.mark.parametrize("kind", UNCLEAR)
def test_an_unclear_piece_is_asked_about_again_in_halves_and_then_called_unread(kind):
    body = text(3 * PIECE_CHARS - 5_000)
    model = Model(lambda row: UNCLEAR[kind](row) if row["characters"].startswith("0 ") else first_line(row))
    turn = chat([pages("a", body)], model)
    read_long_documents(turn)
    assert len(model.asked) == 5
    (notes, whole), = document_notes_by_place(turn.checkpoint, turn.results).values()
    assert not whole and len(notes) == 2
    assert line(turn).startswith("I did not read everything.") and "about 6" in line(turn)
    # When the halves are clear, the piece counts.
    model = Model(lambda row: UNCLEAR[kind](row) if len(row["text"]) > PIECE_CHARS * .6 else first_line(row))
    turn = chat([pages("a", body)], model)
    read_long_documents(turn)
    assert "completely" in line(turn)


def test_a_wrong_quote_costs_only_its_note_and_a_full_form_is_split():
    def one_wrong(row):
        return {"relevant": "yes", "notes": [*first_line(row)["notes"], *first_line(row)["notes"], {"text": "x", "quote": "nie gesagt"}]}

    turn = chat([pages("a", text(2 * PIECE_CHARS + 2_000))], Model(one_wrong))
    read_long_documents(turn)
    (notes, whole), = document_notes_by_place(turn.checkpoint, turn.results).values()
    assert whole and len(notes) == 6
    full = Model(lambda row: {"relevant": "yes", "notes": first_line(row)["notes"] * 30})
    turn = chat([pages("a", text(2 * PIECE_CHARS + 2_000))], full)
    read_long_documents(turn)
    assert len(full.asked) > 6 and "completely" in line(turn)


def test_a_piece_that_says_nothing_for_the_request_was_still_read():
    turn = chat([pages("a", text(3 * PIECE_CHARS))], Model(lambda row: {"relevant": "no", "notes": []}))
    read_long_documents(turn)
    assert "completely" in line(turn) and list(document_notes_by_place(turn.checkpoint, turn.results).values()) == [([], True)]


@pytest.mark.parametrize("answer", [lambda row: ConnectionError("down"), lambda row: None])
def test_a_provider_out_of_reach_ends_it_after_one_round(answer):
    model = Model(answer)
    turn = chat([pages("a", text(12 * PIECE_CHARS))], model)
    read_long_documents(turn)
    read_long_documents(turn)
    assert len(model.asked) == 4
    # The text stays as it was, so the line counts what the answer could see of it.
    evidence = PageEvidence(turn.results, request="Rat", notes=document_notes_by_place(turn.checkpoint, turn.results))
    turn.checkpoint._pages_in_answer = evidence.in_answer()
    seen = 100 * evidence.pages[0].shown // (12 * PIECE_CHARS)
    assert 0 < seen < 20 and f"about {seen}%" in line(turn)


def test_a_stopped_request_asks_nothing_more_and_claims_only_what_it_read():
    stopped = []
    def answer(row):
        stopped.append(1)
        return first_line(row)

    turn = chat([pages("a", text(12 * PIECE_CHARS))], Model(answer), cancelled=lambda: len(stopped) >= 4)
    read_long_documents(turn)
    assert len(stopped) == 4 and line(turn).startswith("I did not read everything.")


def test_the_limit_of_one_request_is_named():
    model = Model()
    turn = chat([pages("a", text((MOST_QUESTIONS + 6) * PIECE_CHARS))], model)
    read_long_documents(turn)
    read_long_documents(turn)
    assert len(model.asked) == MOST_QUESTIONS and "about 86%" in line(turn)


def test_a_document_cut_while_it_was_opened_is_never_called_complete():
    turn = chat([pages("a", text(3 * PIECE_CHARS), truncated=True)], Model())
    read_long_documents(turn)
    assert line(turn).startswith("I did not read everything.") and "could be opened" in line(turn)


def test_a_page_that_never_opened_is_counted():
    turn = chat([pages("a", text(3 * PIECE_CHARS))], Model())
    turn.results.append(ToolResult("b", "browser_read_pages", "completed", {"status": "completed", "pages": [
        {"status": "failed", "requested_url": "https://example.test/weg"}, {"status": "failed", "requested_url": "https://example.test/a/0"}]}))
    read_long_documents(turn)
    assert line(turn).endswith("characters. 1 page could not be opened.")


def test_without_the_plan_a_long_file_and_a_cut_page_still_say_how_much_was_read():
    body = text(200_000)
    turn = chat([file("vertrag", body)], Model(), whole=False)
    assert line(turn) == "I did not read everything. Read: “vertrag.pdf” about 23%."
    turn.results.append(ToolResult("i", INSPECT_TOOL, "completed", {"windows": [
        {"invocation_id": "vertrag", "json_pointer": "/content", "offset": 40_000, "shown_chars": len(body) - 40_000, "content": body[40_000:]}]}))
    assert not line(turn)
    turn = chat([pages("a", body)], Model(), whole=False)
    evidence = PageEvidence(turn.results, request="Rat")
    assert not line(turn)
    evidence.needs_all = True
    turn.checkpoint._pages_in_answer = evidence.in_answer()
    assert line(turn) == "I did not read everything. Read: “Protokoll a0” about 59%."


def test_the_writer_gets_the_notes_and_not_the_text():
    body = text(5 * PIECE_CHARS - 5_000)
    turn = chat([pages("a", body), pages("b", "Kurz und ganz.")], Model())
    read_long_documents(turn)
    evidence = PageEvidence(turn.results, request="Rat", notes=document_notes_by_place(turn.checkpoint, turn.results))
    shown = evidence.message()
    assert shown.count("- (character ") == 5 and len(shown) < 5_000 and "Kurz und ganz." in shown
    assert evidence.counts()["packet_status"] == "ready" and not evidence.in_answer().cut


def many_notes(row):
    return {"relevant": "yes", "notes": [{"text": f"{row['characters'].split()[0]} {n} " + "Der Rat spricht lange darüber. " * 8, "quote": row["text"][n * 200:n * 200 + 150]}
                                         for n in range(29)]}


@pytest.mark.parametrize("make", [pages, file])
def test_every_part_of_a_very_long_document_stays_in_view(make):
    turn = chat([make("a", text(29 * PIECE_CHARS - 5_000))], Model(many_notes))
    read_long_documents(turn)
    notes = notebook.portion_notes(turn.checkpoint, request_sources(turn.results), turn.results)["read_documents"]["documents"][0]["notes"]
    places = {note["text"].split()[0] for note in notes}
    if make is pages:
        evidence = PageEvidence(turn.results, request="Rat", notes=document_notes_by_place(turn.checkpoint, turn.results))
        turn.checkpoint._pages_in_answer = evidence.in_answer()
        shown = evidence.message()
        places &= {row.split(") ")[1].split()[0] for row in shown.split("- (character ")[1:]}
    assert len(places) == 29
    # The line names missing notes exactly when some are missing.
    fits = make is pages and shown.count("- (character ") == 29 * 29
    assert "completely" in line(turn) and (f"of my {29 * 29} notes, spread over all parts, because more did not fit." in line(turn)) is not fits


def test_a_page_and_a_file_together_count_the_notes_of_both():
    turn = chat([pages("a", text(3 * PIECE_CHARS - 5_000)), file("b", text(25 * PIECE_CHARS - 5_000))], Model(many_notes))
    read_long_documents(turn)
    evidence = PageEvidence(turn.results, request="Rat", notes=document_notes_by_place(turn.checkpoint, turn.results))
    turn.checkpoint._pages_in_answer = evidence.in_answer()
    assert f"of my {28 * 29} notes" in line(turn)


def test_every_part_keeps_one_quote_when_notes_have_to_go():
    notes = [("a", {"text": "x" * 100, "quote": "y" * 100, "offset": part * PIECE_CHARS + n}) for part in range(5) for n in range(10)]
    for room in (1_500, 3_000, 5_400):
        fitted = notebook.fitted_notes(notes, room, around=10)
        assert len(fitted) < 50 and sum(210 if quoted else 110 for *_, quoted in fitted) <= room
        assert {note["offset"] // PIECE_CHARS for _, note, quoted in fitted if quoted} == set(range(5))
    assert all(quoted for *_, quoted in notebook.fitted_notes(notes, 20_000, around=10))


def test_a_file_that_a_program_worked_through_needs_no_line():
    read = file("log", text(200_000))
    program = ToolResult("p", "code_mode", "completed", {"operations": [{"invocation_id": "log", "tool_name": "file_read", "output": read.output}]})
    assert not line(chat([program, read], Model(), whole=False))
    assert line(chat([read], Model(), whole=False))


def test_reading_ends_after_its_time(monkeypatch):
    monkeypatch.setattr(document_portions, "MOST_SECONDS", 0)
    model = Model()
    turn = chat([pages("a", text(3 * PIECE_CHARS))], model)
    read_long_documents(turn)
    assert not model.asked and line(turn).startswith("I did not read everything.")


def test_other_steps_find_the_notes_with_their_proof_in_the_index():
    turn = chat([file("vertrag", text(3 * PIECE_CHARS - 5_000))], Model())
    read_long_documents(turn)
    row, = notebook.portion_notes(turn.checkpoint, request_sources(turn.results), turn.results)["read_documents"]["documents"]
    assert row["read_to_the_end"] and len(row["notes"]) == 3 and all(note["evidence_ref"] for note in row["notes"])
    saved = notebook.readable_portions(json.loads(json.dumps(turn.checkpoint.portions)))
    assert saved == turn.checkpoint.portions


def test_the_plan_keeps_its_wish_for_the_whole_text():
    from nullion.turn_context_policy import _research_scope_values

    assert _research_scope_values({"whole_documents": True})["whole_documents"] is True
    assert not any(_research_scope_values(payload)["whole_documents"] for payload in ({}, {"whole_documents": "yes"}, {"whole_documents": None}))
    assert document_portions.wants_whole_documents(registry(True)) and not document_portions.wants_whole_documents(None)


def _turn(tmp_path, monkeypatch, *, whole, form=None, kind="page"):
    """A whole request through the real turn: plan, one long page or file, answer. Returns each call of the model, and the result."""
    from datetime import UTC, datetime

    from nullion import chat_store, crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind, BoundaryPolicyRule, PolicyMode
    from nullion.research_budget import research_scope
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision

    for name in ("NULLION_HOME", "NULLION_DATA_DIR", "NULLION_WORKSPACE_STORAGE_ROOT"):
        monkeypatch.setenv(name, str(tmp_path / name))
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    monkeypatch.setattr(chat_store, "_store", None)
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    for boundary in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.FILESYSTEM_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            boundary.value, GLOBAL_PERMISSION_PRINCIPAL, boundary, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    body, registry = text(4 * PIECE_CHARS - 5_000), ToolRegistry()
    if kind == "page":
        tool, arguments = "browser_read_pages", {"pages": [{"url": "https://rat.test/protokoll"}]}
        registry.register(ToolSpec(tool, "Read", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5, capability_tags=("web",),
                                   independent_batch=("pages", "independent_pages"), input_schema=page_read_batch_schema()),
                          lambda call, spec=None: ToolResult(call.invocation_id, call.tool_name, "completed", opened(
                              "x", {"url": "https://rat.test/protokoll", "document_title": "Protokoll", "text": body}).output))
    else:
        tool, arguments = "file_read", {"path": "/tmp/files/Protokoll.pdf"}
        registry.register(ToolSpec(tool, "Read a file", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5, capability_tags=("file",),
                                   input_schema={"type": "object", "required": ["path"], "properties": {"path": {"type": "string"}}}),
                          lambda call, spec=None: ToolResult(call.invocation_id, call.tool_name, "completed", file("Protokoll", body).output))
    steps = [("request_tool_scope", {
        "capabilities": ["web" if kind == "page" else "file"], "tool_names": [tool], "required_tool_names": [tool],
        **({"evidence_policy": "fresh"} if kind == "page" else {}), **({"whole_documents": True} if whole else {}),
        "required_outcomes": [{"id": "inhalt", "kind": "fact", "description": "Was der Rat besprochen hat"}]}), (tool, arguments)]
    asked, seen = [], []

    class Turn:
        def create(self, **request):
            names = {tool["name"] for tool in request.get("tools") or ()}
            if names == {"report_notes"}:
                asked.append(part(request))
                return {"stop_reason": "tool_use", "content": [
                    {"type": "tool_use", "id": f"n{len(asked)}", "name": "report_notes", "input": first_line(asked[-1])}]}
            seen.append((names, json.dumps(request["messages"], ensure_ascii=False)))
            if len(seen) <= 2:
                name, filled = steps[len(seen) - 1]
            elif form is not None and "present_research_answer" in names:
                name, filled = "present_research_answer", form
            else:
                return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Der Rat sprach über den Haushalt."}]}
            return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": f"m{len(seen)}", "name": name, "input": filled}]}

    ask = "Fass das ganze Protokoll zusammen"
    scoped = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(current_user_message=ask),
                                    tool_scope_decision=TurnToolScopeDecision(valid=True))
    result = research_scope(lambda: AgentOrchestrator(model_client=Turn()).run_turn(
        conversation_id="web:x", principal_id="web:x", user_message=ask, conversation_history=[], tool_registry=scoped,
        policy_store=runtime.store, approval_store=runtime.store))()
    return asked, seen, result


FORM = {"answer": "Der Rat sprach über den Haushalt der Stadt. [P1]", "outcomes": [{"id": "inhalt", "complete": True, "evidence": [
    {"page": "P1", "quote": "Zeile 0: Der Rat spricht über den Haushalt der Stadt."}]}]}


@pytest.mark.parametrize("kind, form", [("page", FORM), ("file", None)])
def test_a_request_for_all_of_it_writes_from_the_notes_and_says_so(tmp_path, monkeypatch, kind, form):
    asked, seen, result = _turn(tmp_path, monkeypatch, whole=True, form=form, kind=kind)

    assert len(asked) == 4
    assert "Zeile 0: Der Rat" in seen[2][1] and len(seen[2][1]) < 40_000
    assert result.final_text.startswith("I read “Protokoll") and "completely, about 235,000 characters." in result.final_text
    assert "Der Rat sprach über den Haushalt" in result.final_text


@pytest.mark.parametrize("needed", [True, False])
def test_a_plan_that_forgot_it_still_leads_to_the_line(tmp_path, monkeypatch, needed):
    asked, seen, result = _turn(tmp_path, monkeypatch, whole=False, form={**FORM, "needs_whole_pages": needed})

    assert not asked and ("I did not read everything. Read: “Protokoll” about 5" in result.final_text) is needed

"""What was read from many mails stays in front of the model, so it does not go back for it."""
import json

import pytest

from nullion.agent_turn.context import _tool_result_message_payload
from nullion.retained_work_context import RESEARCH_EVIDENCE_CHARS, mail_history_chars, producer_context
from nullion.tools import ToolResult

FILLER = {"fr": "Bonjour et merci pour votre visite. ", "ja": "ご利用ありがとうございます。またお越しください。"}
TOTAL = {"fr": "Montant payé {},{} €", "ja": "お支払い合計 {}.{}円"}


def total(language, n):
    return TOTAL[language].format(4100 + n, 10 + n)


def mail(language, n, *, number=True):
    side = FILLER[language] * (20 + n * 13 % 90)
    body = f"{side}\n{total(language, n) if number else FILLER[language]}\n{side}"
    return {"id": f"m{n}", "evidence_scope": {"kind": "email_message"}, "message": {
        "id": f"m{n}", "subject": f"S{n}", "from": f"shop{n}@example.test", "date": "2026-12-01", "body": body}}


def read(identity, mails, *, single=False):
    if single:
        return [ToolResult(f"{identity}-{row['id']}", "email_read", "completed", row) for row in mails]
    return [ToolResult(f"{identity}-read", "email_read", "completed", {
        "result_kind": "email_message_batch", "requested_messages": len(mails), "completed_messages": len(mails),
        "complete": True, "messages": [{"id": row["id"], "status": "completed", "output": row} for row in mails]})]


def later_view(language, sizes, *, program, single=False, number=True):
    """The request as the model gets it two small steps after the last mail was opened."""
    from nullion.code_mode import _program_observations

    messages, results, metadata, n = [{"role": "user", "content": [{"type": "text", "text": "?"}]}], [], {}, 0
    for step in range(len(sizes) + 2):
        reads = []
        if step < len(sizes):
            reads = read(f"s{step}", [mail(language, n + k, number=number) for k in range(sizes[step])], single=single)
            n += sizes[step]
        if program and reads:
            result = ToolResult(f"s{step}", "code_mode", "completed", {
                "value": {"opened": sizes[step]}, "opened_items": sizes[step],
                "operations": [{"invocation_id": row.invocation_id, "tool_name": "email_read", "operation_kind": "read",
                                "status": "completed"} for row in reads],
                "native_observations": _program_observations(reads)["observations"]})
        elif reads:
            result, = reads
            reads = []
        else:
            result = ToolResult(f"s{step}", "memory_search", "completed", {"note": "x" * 1500})
        results += [*reads, result]
        metadata.update({row.invocation_id: {"model_iteration": step} for row in reads})
        metadata[result.invocation_id] = {"tool_use_id": f"s{step}", "model_iteration": step}
        messages += [
            {"role": "assistant", "content": [{"type": "tool_use", "id": f"s{step}", "name": result.tool_name, "input": {}}]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": f"s{step}", "content": [
                {"type": "text", "text": _tool_result_message_payload(result, native_results=reads)}]}]}]
    limit = max(RESEARCH_EVIDENCE_CHARS, mail_history_chars(results, metadata, step, standard=RESEARCH_EVIDENCE_CHARS))
    view, _ = producer_context(messages, results, metadata, history_chars=limit)
    payloads = [json.loads(block["content"][0]["text"]) for message in view for block in message["content"]
                if block.get("type") == "tool_result"]
    return [row["output"] for row in payloads if isinstance(row.get("output"), dict)], {row.invocation_id: row for row in results}, limit


def passages(value):
    """Every shown passage, in the short rows, in a longer view, and in a text that is shown in full."""
    if isinstance(value, dict):
        for block in value.get("evidence_blocks") or ():
            yield {"text": value["body"][block["offset"]:block["offset"] + block["length"]],
                   "evidence_ref": block["evidence_ref"]}
        if isinstance(value.get("text"), str) and "evidence_ref" in value:
            yield value
        value = list(value.values())
    if isinstance(value, list):
        for item in value:
            yield from passages(item)


@pytest.mark.parametrize("language", ["fr", "ja"])
@pytest.mark.parametrize("program,single", [(False, False), (True, False), (True, True)])
@pytest.mark.parametrize("sizes", [[10, 10, 8], [10, 10, 8, 10, 8]])
def test_every_total_is_still_there_with_its_proof(language, program, single, sizes):
    from nullion.request_outcomes import excerpt_references

    outputs, owners, limit = later_view(language, sizes, program=program, single=single)
    shown = list(passages(outputs))
    issued = {key for row in owners.values() for key in excerpt_references(row)}
    for n in range(sum(sizes)):
        assert any(total(language, n) in fact["text"] and fact["evidence_ref"] in issued for fact in shown), n
    assert len(json.dumps(outputs, ensure_ascii=False)) <= limit


@pytest.mark.parametrize("single", [False, True])
@pytest.mark.parametrize("sizes", [[14], [10, 8], [13, 12]])
def test_facts_in_words_stay_until_the_answer(sizes, single, monkeypatch):
    """No amount or date marks them, so the short rows leave them out. So the texts stay while they fit."""
    side = "Vielen Dank für Ihre Nachricht und bis bald. " * 30

    def worded(language, n, *, number=True):
        return plain_mail(n, f"{side}\nKontakt: Frau Muster{chr(65 + n) * 2}.\n{side}")

    monkeypatch.setitem(globals(), "mail", worded)
    outputs, _, limit = later_view("fr", sizes, program=True, single=single)
    text = json.dumps(outputs, ensure_ascii=False)
    assert all(f"Muster{chr(65 + n) * 2}." in text for n in range(sum(sizes)))
    assert len(text) <= limit <= 96_000


def test_one_short_mail_asks_for_no_extra_room():
    result, = read("one", [plain_mail(0, "Hallo " * 40)])
    assert mail_history_chars([result], {result.invocation_id: {"model_iteration": 1}}, 5,
                              standard=RESEARCH_EVIDENCE_CHARS) < RESEARCH_EVIDENCE_CHARS


@pytest.mark.parametrize("language", ["fr", "ja"])
def test_a_mail_without_a_number_keeps_its_first_words(language):
    outputs, _, _ = later_view(language, [10, 10, 8], program=False, number=False)
    text = json.dumps(outputs, ensure_ascii=False)
    # Either the longer text stays or the short row carries the beginning.
    assert text.count(FILLER[language][:10]) >= 28 and all(f"shop{n}@example.test" in text for n in range(28))


def plain_mail(n, body):
    return {"id": f"m{n}", "evidence_scope": {"kind": "email_message"}, "message": {
        "id": f"m{n}", "subject": f"S{n}", "from": f"p{n}@example.test", "date": "2026-12-01", "body": body}}


def archived_view(reads, *, limit, program=False, others=()):
    from nullion.code_mode import _program_observations
    from nullion.retained_work_context import bounded_mail_view

    if not program:
        result, = reads
        return bounded_mail_view(result, result.output, {result.invocation_id: result}, max_chars=limit, archived=True)
    rows = [*reads, *others]
    result = ToolResult("program", "code_mode", "completed", {
        "value": {"n": len(rows)}, "native_observations": _program_observations(rows)["observations"],
        "operations": [{"invocation_id": row.invocation_id, "tool_name": row.tool_name, "operation_kind": "read",
                        "status": "completed"} for row in rows]})
    return bounded_mail_view(result, result.output, {row.invocation_id: row for row in rows}, max_chars=limit, archived=True)


@pytest.mark.parametrize("language", ["fr", "ja"])
def test_only_references_that_exist_are_shown(language):
    from nullion.request_outcomes import excerpt_references, register_field_reference

    result, = read("full", [mail(language, n) for n in range(10)])
    result.output["seen"] = [f"v{n}" for n in range(120)]
    for n in range(120):
        assert register_field_reference(result, f"/seen/{n}", f"v{n}")
    view = archived_view([result], limit=6000)
    shown = [ref for row in view["opened_messages"] for ref in (
        *row.get("evidence_refs", {}).values(), *(fact.get("evidence_ref") for fact in row["facts"])) if ref]
    assert shown and set(shown) <= set(excerpt_references(result))
    # The hidden longer view left nothing behind.
    assert len(excerpt_references(result)) == 120 + len(set(shown))
    assert all(total(language, n) in str(row["facts"]) for n, row in enumerate(view["opened_messages"]))


@pytest.mark.parametrize("program", [False, True])
def test_unopened_mails_are_still_named(program):
    result, = read("part", [mail("ja", n) for n in range(10)])
    for row in result.output["messages"][8:]:
        row.update(status="failed", error="unavailable")
        del row["output"]
    result.output.update(completed_messages=8, complete=False, not_opened=2)
    view = archived_view([ToolResult("part", "email_read", "failed", result.output, "2 not opened")], limit=5000, program=program)
    status = view["mail_reads"][0] if program else view
    assert len(view["opened_messages"]) == 8
    assert (status["complete"], status["completed_messages"], status["requested_messages"], status["not_opened"]) == (False, 8, 10, 2)
    assert status["not_read"] == ["m8", "m9"]


def test_other_results_of_a_program_are_named():
    reads = read("p", [mail("fr", n) for n in range(10)])
    calendar = ToolResult("cal", "calendar_read", "completed", {"events": [{"title": "Dîner"}]})
    view = archived_view(reads, limit=5000, program=True, others=[calendar])
    assert len(view["opened_messages"]) == 10
    assert view["omitted_native_observation_count"] == 1
    assert view["omitted_native_observations"] == [{"invocation_id": "cal", "tool_name": "calendar_read", "status": "completed"}]


@pytest.mark.parametrize("sentence", ["Nous avons parlé du jardin et des roses. ", "庭のバラについて話しました。とても楽しかったです。"])
def test_mails_in_prose_keep_their_longer_text(sentence):
    result, = read("prose", [plain_mail(n, sentence * 60) for n in range(10)])
    view = archived_view([result], limit=9000)
    assert "opened_messages" not in view
    assert all(len(row["output"]["message"]["body"]) >= 200 for row in view["messages"])


def test_a_number_with_hundreds_of_digits_is_no_amount():
    body = "x" * 3000 + "\n" + "7" * 350 + "\n" + "Montant payé 41,50 €\n" + "x" * 3000
    result, = read("long", [plain_mail(n, body) for n in range(6)])
    view = archived_view([result], limit=3000)
    assert all("41,50 €" in str(row["facts"]) for row in view["opened_messages"])


@pytest.mark.parametrize("before", range(40, 130, 6))
def test_a_cut_never_shows_a_part_of_a_secret(before):
    secret = "Authorization: Bearer " + "Zq9" * 30
    body = "é " * 2000 + "\n" + secret + " " * (before - 30) + "41,50 €\n" + "é " * 2000
    result, = read("secret", [plain_mail(n, body) for n in range(6)])
    view = archived_view([result], limit=3000)
    assert "opened_messages" in view and "Zq9" not in json.dumps(view)


@pytest.mark.parametrize("language", ["fr", "ja"])
def test_little_room_still_shows_who_and_how_much(language):
    result, = read("many", [mail(language, n) for n in range(12)])
    view = archived_view([result], limit=2600)
    assert [row["from"] for row in view["opened_messages"]] == [f"shop{n}@example.test" for n in range(12)]
    for n, row in enumerate(view["opened_messages"]):
        assert f"{4100 + n}" in row["facts"][0]["text"] and row["facts"][0]["evidence_ref"]


@pytest.mark.parametrize("language", ["fr", "ja"])
def test_every_amount_keeps_its_proof_when_the_rows_get_smaller(language):
    from nullion.agent_turn.context import _tool_result_message_payload

    mails = [mail(language, n) for n in range(10)]
    for n, row in enumerate(mails):
        row["message"]["body"] += "".join(f"\n{FILLER[language] * 9}\n{TOTAL[language].format(10 + k, 50 + n)}" for k in range(8))
    result, = read("steps", mails)
    _tool_result_message_payload(result)
    for limit in (9000, 5200, 3600):
        view = archived_view([result], limit=limit)
        for n, row in enumerate(view["opened_messages"]):
            assert total(language, n) in row["facts"][0]["text"] and row["facts"][0]["evidence_ref"], (limit, n)

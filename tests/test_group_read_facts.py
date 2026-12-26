"""A group read shows the facts of every item at once, each with its proof, whatever the language."""
import json

import pytest

from nullion.agent_turn.context import _tool_result_message_payload
from nullion.code_mode import _program_observations
from nullion.request_outcomes import MAX_CITABLE_EXCERPT
from nullion.source_context_projection import fact_passages
from nullion.tools import ToolResult

FORMS = ["Total payé\n{n},50 €", "Betrag: {n},50 EUR am 03.12.2026", "Your card was charged ${n}.50", "合計 {n}円",
         "총 결제 금액 ₩{n}", "المبلغ المدفوع {n}.50 ر.س", "Kwota do zapłaty {n},50 PLN", "कुल राशि ₹{n}.50"]
FILL = "\n".join(["Lorem ipsum dolor sit amet consectetur"] * 90)


def group(number, start, *, count=10, form=None):
    rows = []
    for i in range(start, start + count):
        fact = None if i % 7 == 6 else (form or FORMS[i % len(FORMS)]).format(n=1000 + i)
        body = f"{FILL}\n{fact or 'Nada que pagar'}\n{FILL}"
        rows.append({"id": f"m{i}", "invocation_id": f"g{number}:{i}", "status": "completed", "output": {
            "id": f"m{i}", "evidence_scope": {"kind": "email_message"},
            "message": {"id": f"m{i}", "subject": f"S{i}", "from": f"shop{i}@example.com", "date": "2026-12-01", "body": body}}})
    return ToolResult(f"g{number}", "email_read", "completed", {"result_kind": "email_message_batch", "messages": rows,
        "requested_messages": count, "completed_messages": count, "complete": True}, response_requirements={})


def program(groups, value):
    view = _program_observations(groups)
    return ToolResult("p", "code_mode", "completed", {
        "session_id": "s", "value": value, "opened_items": 30, "native_observations": view["observations"],
        "operations": [{"invocation_id": g.invocation_id, "tool_name": g.tool_name, "operation_kind": "read",
                        "status": "completed"} for g in groups]})


@pytest.mark.parametrize("value", [None, {"count": 30}])
def test_thirty_messages_show_every_amount_with_its_own_proof(value):
    groups = [group(0, 0), group(1, 10), group(2, 20)]
    shown = _tool_result_message_payload(program(groups, value), native_results=groups)
    assert len(shown) < 62_000
    output = json.loads(shown)["output"]
    assert value is None or output["value"] == value
    messages = {row["output"]["message"]["id"]: row["output"]["message"]
                for item in output["native_observations"] for row in item["output"]["messages"]}
    assert len(messages) == 30
    for i in range(30):
        message = messages[f"m{i}"]
        assert message["subject"] == f"S{i}" and message["from"] and message["date"]
        passages = message.get("passages", [])
        assert bool(passages) == (i % 7 != 6), message
        native = groups[i // 10].output["messages"][i % 10]["output"]["message"]["body"]
        for row in passages:
            assert str(1000 + i) in row["text"] and row["evidence_ref"]
            assert native[row["offset"]:row["offset"] + len(row["text"])] == row["text"]
    assert "Total payé" in messages["m0"]["passages"][0]["text"], "A bare amount keeps the line that names it"


def test_a_native_group_read_shows_the_same_facts():
    shown = json.loads(_tool_result_message_payload(group(0, 0)))["output"]
    for i, row in enumerate(shown["messages"]):
        assert any(str(1000 + i) in passage["text"] and passage["evidence_ref"]
                   for passage in row["output"]["message"].get("passages", [])) == (i != 6)


def test_a_group_of_files_shows_their_facts_too():
    files = [ToolResult(f"f{i}", "file_read", "completed", {"path": f"/tmp/{i}.txt", "content":
             f"{FILL}\nMontant {2000 + i},10 €\n{FILL}"}, response_requirements={}) for i in range(12)]
    shown = json.loads(_tool_result_message_payload(ToolResult("p", "code_mode", "completed", {
        "session_id": "s", "value": 12, "opened_items": 12, "native_observations": _program_observations(files)["observations"],
        "operations": [{"invocation_id": f.invocation_id, "tool_name": "file_read", "operation_kind": "read",
                        "status": "completed"} for f in files]}), native_results=files))["output"]
    for i, row in enumerate(shown["native_observations"]):
        assert any(f"{2000 + i},10 €" in passage["text"] and passage["evidence_ref"] for passage in row["output"]["passages"])


def test_amounts_go_first_and_short_texts_stay_whole():
    text = "Ref 12345\n" + "\n".join(f"Pos {i}" for i in range(50)) + "\nEndbetrag 99,90 €\nBezahlt am 03.12.2026"
    first, second = (text[a:b] for a, b in fact_passages(text)[:2])
    assert first == "Endbetrag 99,90 €" and second == "Bezahlt am 03.12.2026"
    assert all(b - a <= MAX_CITABLE_EXCERPT for a, b in fact_passages("9 " * 20_000))
    small = group(0, 0)
    for row in small.output["messages"]:
        row["output"]["message"]["body"] = "Montant 12,00 €"
    assert "passages" not in _tool_result_message_payload(small)


@pytest.mark.parametrize("sign", ["€", "円", "PLN"])
def test_a_total_is_shown_even_among_many_item_prices(monkeypatch, sign):
    prices = "\n".join(f"Art {i} ref {7_000_000 + i} {i % 90 + 1},{i % 90 + 10} {sign}" for i in range(80))
    monkeypatch.setitem(globals(), "FILL", prices)
    groups = [group(0, 0, form="Suma {n} " + sign), group(1, 10, form="Suma {n} " + sign), group(2, 20, form="Suma {n} " + sign)]
    shown = _tool_result_message_payload(program(groups, {"count": 30}), native_results=groups)
    assert len(shown) < 62_000
    messages = [row["output"]["message"] for item in json.loads(shown)["output"]["native_observations"]
                for row in item["output"]["messages"]]
    for i, message in enumerate(messages):
        assert message["passages_omitted"] > 0
        assert any(f"Suma {1000 + i}" in row["text"] and row["evidence_ref"] for row in message["passages"]) == (i % 7 != 6)


@pytest.mark.parametrize("count", [200, 3000])
@pytest.mark.parametrize("kind", ["mail", "file"])
def test_a_long_list_of_amounts_without_spaces_is_not_one_number(count, kind):
    line = ",".join(f"{i % 90 + 1}.{i % 90 + 10}" for i in range(count))
    body = f"{FILL}\n{line}\nSuma 1234,50 €\n{FILL}"
    if kind == "mail":
        reads = [group(0, 0)]
        for row in reads[0].output["messages"]:
            row["output"]["message"]["body"] = body
    else:
        reads = [ToolResult(f"f{i}", "file_read", "completed", {"path": f"/tmp/{i}.csv", "content": body},
                            response_requirements={}) for i in range(10)]
    output = json.loads(_tool_result_message_payload(program(reads, {"count": 10}), native_results=reads))["output"]
    views = ([row["output"]["message"] for row in output["native_observations"][0]["output"]["messages"]] if kind == "mail"
             else [row["output"] for row in output["native_observations"]])
    assert len(views) == 10
    for view in views:
        assert any("Suma 1234,50 €" in row["text"] and row["evidence_ref"] for row in view["passages"])
        assert all(len(row["text"]) <= MAX_CITABLE_EXCERPT for row in view["passages"])

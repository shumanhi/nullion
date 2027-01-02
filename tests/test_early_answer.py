"""Finished paragraphs of an answer can be read before the rest is written. The finished answer alone counts."""
import asyncio
from itertools import count
import json
from types import SimpleNamespace

from hypothesis import given, settings, strategies as st
import pytest

from nullion import model_clients
from nullion.agent_turn.early_answer import SHORT_REPLY_CHARS, EarlyAnswer, EarlyReply, FormText, ReadTogether, _needs_no_cleaning, finished_paragraphs
from tests.test_page_answer import FACT, page, read
from tests.test_provider_stream_deadline import Response, adapter, stream_client

FORM = "present_research_answer"


@settings(max_examples=200, deadline=None)
@given(st.dictionaries(st.sampled_from(["headline", "answer", "open_first", "outcomes"]),
                       st.recursive(st.text(), lambda inner: st.lists(inner, max_size=3)
                                    | st.dictionaries(st.sampled_from(["answer", "page"]), inner, max_size=2), max_leaves=5)),
       st.booleans(), st.integers(1, 9))
def test_the_text_of_an_unfinished_form_is_always_a_beginning_of_the_real_one(form, ascii_only, size):
    raw = json.dumps(form, ensure_ascii=ascii_only)
    fields = FormText("headline", "answer")
    for at in range(0, len(raw), size):
        fields.feed(raw[at:at + size])
        for name in ("headline", "answer"):
            value = form.get(name)
            assert (value if isinstance(value, str) else "").startswith(fields.text(name))
    for name in ("headline", "answer"):
        value = form.get(name)
        assert fields.text(name) == (value if isinstance(value, str) else "") and (name in fields.closed) == isinstance(value, str)


def test_a_field_that_comes_twice_is_not_trusted():
    fields = FormText("answer")
    fields.feed('{"answer": "Eins.", "answer": "Zwei."}')
    assert fields.broken


@pytest.mark.parametrize("text, whole, shown", [
    ("Erster Satz. Zweiter", False, ""),
    ("Erster.\n\nZweiter", False, "Erster."),
    ("Erster.\n \nZweiter.\n\n", False, "Erster.\n\nZweiter."),
    ("Erster.\n\n## Morgen\n\nVon 9", False, "Erster."),
    ("Erster.\n\n**Morgen**\n\nVon 9 bis 12.\n\n", False, "Erster.\n\n**Morgen**\n\nVon 9 bis 12."),
    ("Erster.\n\nZweiter.", True, "Erster.\n\nZweiter."),
    ("Erster.\n\n```\na = 1\n\nb = 2\n\n", False, "Erster."),
    ("Erster.\n\n```\na = 1\n\nb = 2\n```\n\nZwei", False, "Erster.\n\n```\na = 1\n\nb = 2\n```"),
])
def test_only_finished_paragraphs_count_and_a_heading_waits_for_its_text(text, whole, shown):
    assert finished_paragraphs(text, whole=whole) == shown


def reader(evidence, *, results=()):
    from nullion.page_answer import prepare_prose

    tool = {"name": FORM, "input_schema": {"type": "object", "properties": {}}}
    request = prepare_prose({"tools": [tool], "messages": []}, tool, outcomes={"hours": FACT}, evidence=evidence,
                            native={row.invocation_id: row for row in results}, early=True)
    shown = []
    turn = SimpleNamespace(state={"user_message": "¿Cuándo?"}, results=list(results))
    early = EarlyAnswer(FORM, clean=lambda text: _needs_no_cleaning(text, turn),
                        show=lambda text: shown.append(text) or True, preview=request.preview)
    return early, shown, request


def pages(text="Sonntag 10-17. Eintritt 12 €."):
    from nullion.page_answer import PageEvidence

    results = (read(page(text)),)
    return PageEvidence(results), results


def write(early, form, *, size=3):
    early.start()
    raw = json.dumps(form, ensure_ascii=False)
    for at in range(0, len(raw), size):
        early.feed(FORM, raw[at:at + size])


def test_paragraphs_come_one_after_another_without_marks_and_below_their_headline():
    evidence, results = pages()
    early, shown, request = reader(evidence, results=results)
    assert list(request.options["tools"][0]["input_schema"]["properties"])[:2] == ["headline", "answer"]
    write(early, {"headline": "Öffnungszeiten am Sonntag", "answer": "Sonntag 10-17. [P1]\n\nDer Eintritt kostet 12 €, sagt [das Haus](P1).",
                  "outcomes": []})
    assert len(shown) == 2 and shown[1].startswith(shown[0]) and shown == sorted(shown, key=len)
    assert "Sonntag" in shown[0].splitlines()[0] and "Der Eintritt" not in shown[0]
    assert shown[1].endswith("sagt [das Haus](https://shop.example.com/a).") and "P1" not in shown[1]
    assert early.stopped == "complete"


def linked_run(answer, *pages_read):
    """The shown beginnings and the finished answer, both with drawn links."""
    from nullion.page_answer import PageEvidence
    from nullion.request_outcomes import show_page_links

    results = tuple(read(page(text, url=url), call=f"read-{url[-1]}") for url, text in pages_read)
    evidence = PageEvidence(results)
    early, shown, request = reader(evidence, results=results)
    form = {"answer": answer, "outcomes": []}
    write(early, form)
    reply = request.decode({"stop_reason": "tool_use", "completion": {"status": "completed"}, "content": [
        {"type": "tool_use", "id": "x", "name": FORM, "input": form}]})
    final = next(block["input"]["answer"] for block in reply["content"] if block.get("type") == "tool_use")
    return shown, show_page_links(final, evidence.addresses)


A, B, C = (("https://haus.test/a", "Sonntag 10-17."), ("https://haus.test/b", "Eintritt frei."), ("https://haus.test/c", "Mit Garten."))
CHECK = ("https://haus.test/.well-known/check/a", "Sonntag 10-17.")


def addresses(text):
    import re

    return "".join(re.findall(r"\]\(https://haus\.test/(\w)\)", text))


@pytest.mark.parametrize(("answer", "early", "whole"), [
    # The opening waits for one paragraph. The others bring their own links.
    ("Sonntag 10-17. [P1]\n\nEintritt frei. [P2]\n\nMit Garten. [P3]\n\nBis bald.", ["", "ab", "abc", "abc"], "abc"),
    # A list below the opening has its own links, so the opening shows none.
    ("Sonntag 10-17. [P1]\n\n- Haus: Eintritt frei. [P2]\n- Garten: Mit Garten. [P1]\n\nBis bald. [P3]", ["", "ba", "bac"], "bac"),
    # A list after two paragraphs takes their links over. The finished answer never has them twice.
    ("Sonntag 10-17. [P1]\n\nEintritt frei. [P2]\n\n- Haus: Sonntag. [P1]\n- Garten: frei. [P2]", ["", "ab", "ab"], "ab"),
    # A later entry with two pages puts all sources below their entries.
    ("- Haus: Sonntag 10-17. [P1]\n\n- Garten: Eintritt frei. [P2][P3]", ["a", "abc"], "abc"),
])
def test_paragraphs_bring_their_links_and_leave_the_finished_answer_as_it_is(answer, early, whole):
    shown, final = linked_run(answer, A, B, C)
    assert [addresses(text) for text in shown] == early
    assert addresses(final) == whole
    assert shown[-1] == final


def test_the_finished_answer_does_not_depend_on_what_was_shown():
    from nullion.page_answer import PageEvidence, _with_sources

    results = tuple(read(page(text, url=url), call=f"read-{url[-1]}") for url, text in (A, B))
    evidence, native = PageEvidence(results), {result.invocation_id: result for result in results}
    answer = "Offen. [P1]\n\n- Haus: Sonntag. [P1]\n- Garten: frei. [P2]"
    before = _with_sources(answer, evidence, native)
    _with_sources("Sonntag 10-17. [P1]\n\nEintritt frei. [P2]", evidence, native, growing=True)
    assert _with_sources(answer, evidence, native) == before
    assert "[[" not in before.split("\n")[0]


def test_a_link_to_a_page_that_nobody_opened_shows_early_and_its_remark_comes_at_the_end():
    from nullion.page_answer import PageEvidence
    from nullion.request_outcomes import name_unopened_pages_once, show_page_links

    links = [("https://haus.test/b", "Haus"), ("https://haus.test/.well-known/check/c", "Garten")]
    results = (read(page("Haus frei. Garten zu.", url="https://haus.test/a", links=links)),)
    evidence = PageEvidence(results)
    early, shown, request = reader(evidence, results=results)
    form = {"answer": "Hallo.\n\n- [Haus](P1-1): frei.\n- [Garten](P1-2): zu.\n\nBis bald.", "outcomes": []}
    write(early, form)
    reply = request.decode({"stop_reason": "tool_use", "completion": {"status": "completed"}, "content": [
        {"type": "tool_use", "id": "x", "name": FORM, "input": form}]})
    final = show_page_links(next(block["input"]["answer"] for block in reply["content"] if block.get("type") == "tool_use"),
                            evidence.addresses)
    assert "[Haus](https://haus.test/b): frei." in shown[1] and early.stopped == "complete"
    # The remark stands once, below the finished answer. An address of a robot check still waits.
    assert not any("not opened" in text or "well-known" in text for text in shown)
    assert "[Haus](https://haus.test/b) (not opened)" in final
    assert "[Haus](https://haus.test/b): frei." in name_unopened_pages_once(final)


def test_an_address_of_a_robot_check_is_never_shown_early():
    shown, _ = linked_run("Hallo.\n\nSonntag 10-17. [P1]\n\nBis bald.", CHECK)
    assert shown and not any("well-known" in text for text in shown)


# Each second paragraph needs something that only the whole answer or its cleaning can settle.
@pytest.mark.parametrize("second", [
    "Der Eintritt kostet 99 €.",
    "| Tag | Zeit |\n|---|---|\n| So | 10-17 |",
    "Mehr auf https://haus.test/plan.",
    "Mehr auf www.haus.test.",
    "[Plan](https://haus.test/plan)",
    "MEDIA: /Users/ada/plan.pdf",
    "Die Datei liegt in /Users/ada/Library/plan.txt.",
    "api_key=sk-proj-abcdefghijklmnopqrstuvwxyz123456",
    '<function_calls><invoke name="terminal_exec"><parameter name="command">ls</parameter></invoke></function_calls>',
    "```\nls\n```",
])
def test_what_needs_the_whole_answer_never_shows_even_briefly(second):
    evidence, results = pages()
    early, shown, _ = reader(evidence, results=results)
    write(early, {"answer": f"Sonntag 10-17.\n\n{second}\n\nBis bald.", "outcomes": []}, size=1)
    assert shown == ["Sonntag 10-17."] and early.stopped == "needs the whole answer"


def test_a_form_that_asks_for_a_page_first_shows_nothing():
    evidence, results = pages()
    early, shown, _ = reader(evidence, results=results)
    write(early, {"open_first": ["P1-1"], "answer": "", "outcomes": []})
    assert not shown


@pytest.mark.parametrize("shown_first", [True, False])
def test_a_call_that_breaks_and_is_sent_again_shows_no_second_text(shown_first):
    evidence, results = pages()
    early, shown, _ = reader(evidence, results=results)
    early.start()
    early.feed(FORM, '{"answer": "Sonntag 10-17.' + ("\\n\\nEin" if shown_first else ""))
    write(early, {"answer": "Am Sonntag offen.\n\nBis bald.", "outcomes": []})
    assert shown == (["Sonntag 10-17."] if shown_first else ["Am Sonntag offen.", "Am Sonntag offen.\n\nBis bald."])


def test_a_call_nobody_waits_for_stops_showing():
    evidence, results = pages()
    early, shown, _ = reader(evidence, results=results)
    early.start()
    early.close()
    early.feed(FORM, '{"answer": "Sonntag 10-17.\\n\\nEin')
    assert not shown


@pytest.mark.parametrize("fails", [False, True])
def test_the_chatgpt_connection_reports_the_form_as_it_grows(monkeypatch, fails):
    form = {"answer": "Sonntag offen.\n\nBis bald 👋", "outcomes": []}
    raw = json.dumps(form)
    events = [{"type": "response.output_item.added", "output_index": 1,
               "item": {"type": "function_call", "call_id": "c", "name": FORM, "arguments": ""}},
              *({"type": "response.function_call_arguments.delta", "output_index": 1, "delta": raw[at:at + 5]}
                for at in range(0, len(raw), 5)),
              {"type": "response.output_item.done", "output_index": 1,
               "item": {"type": "function_call", "call_id": "c", "name": FORM, "arguments": raw}},
              {"type": "response.completed", "response": {"status": "completed"}}]

    class Completed(Response):
        def iter_text(self):
            yield from (f"data: {json.dumps(event)}\n\n" for event in events)

    class Reader:
        got, starts = "", 0

        def start(self):
            self.starts += 1

        def feed(self, name, delta):
            assert name == FORM
            self.got += delta
            if fails:
                raise RuntimeError("The display broke.")

    stream_client(monkeypatch, Completed, [])
    follower = Reader()
    with model_clients.follow_tool_arguments(follower):
        result = adapter().create(messages=[{"role": "user", "content": "¿Cuándo?"}], tools=[], timeout=5)
    # A display that fails never costs the answer.
    assert result["content"][0]["input"] == form and follower.starts == 1 and follower.got == raw


@pytest.mark.parametrize("change", [
    {}, {"shown": True}, {"stopped": True}, {"kind": "browser_action"}, {"artifacts": ["/tmp/a.pdf"]}, {"pages": False},
    {"cancelled": True}, {"recovery": True}, {"sections": True}, {"tracking": True}, {"unnamed": "send_note"},
    {"result": ("run_cron", {"result_text": "Fertig."})}, {"result": ("email_read", {"subject": "Termin"})}])
def test_only_an_answer_that_is_the_whole_result_is_shown_early(change):
    from nullion.agent_turn.writer import may_show_early
    from nullion.tools import ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    def tool(name, effect):
        return ToolSpec(name=name, description=name, risk_level=ToolRiskLevel.LOW, side_effect_class=effect, requires_approval=False, timeout_seconds=5)

    open_question = ToolResult("t", "request_tool_scope", "completed", {"tracking_question_deferred": True})
    turn = SimpleNamespace(
        results=[open_question] if change.get("tracking") else [ToolResult("r", change["result"][0], "completed", change["result"][1])]
        if "result" in change else [],
        registry=SimpleNamespace(list_specs=lambda: [tool("send_note", ToolSideEffectClass.WRITE), tool("web_fetch", ToolSideEffectClass.READ)]),
        checkpoint=SimpleNamespace(outcomes={"hours": {"required": True, "kind": change.get("kind", "fact"), "status": "pending"}}),
        budget=SimpleNamespace(answer_shown=change.get("shown", False), reached_call_limit=change.get("stopped", False), reason=None,
                               past_question_limit=lambda: False),
        state={"artifacts": change.get("artifacts"), "is_request_recovery": change.get("recovery"), "tool_results": [],
               "cancellation_checker": lambda: change.get("cancelled", False)})
    writer = SimpleNamespace(prose_pages=change.get("pages", True), sections=change.get("sections"), required_action=None)
    # A change that the plan requires without naming it in a goal counts too. A required page read doesn't.
    scope = {"required_tool_names": [change.get("unnamed", "web_fetch")]}
    assert may_show_early(turn, writer, scope) is (not change)


class Chat:
    """The messages on a Telegram screen, by their number."""

    def __init__(self, unsure=False):
        self.screen, self.history, self.numbers, self.unsure, self.sent = {}, [], count(1), unsure, 0

    async def nothing(self, *args, **kwargs):
        return None

    async def reply_text(self, text, **kwargs):
        from nullion.delivery_acknowledgement import UnconfirmedDelivery

        self.sent += 1
        if self.unsure:
            self.unsure = False
            raise UnconfirmedDelivery()
        number = next(self.numbers)
        self.screen[number] = text
        self.history.append(list(self.screen.values()))

        async def edit_text(text, **kwargs):
            self.screen[number] = text
            self.history.append(list(self.screen.values()))

        async def delete():
            self.screen.pop(number, None)
            self.history.append(list(self.screen.values()))
        return SimpleNamespace(message_id=number, edit_text=edit_text, delete=delete)


async def telegram(tmp_path, monkeypatch, chat, *, final, streaming=True, shown=("**Sonntag** offen.",), pause=.2):
    from nullion import telegram_app
    from nullion.agent_turn.early_answer import ANSWER_PREVIEW_KIND
    from nullion.config import load_settings
    from nullion.runtime import bootstrap_persistent_runtime

    monkeypatch.setenv("NULLION_TELEGRAM_CHAT_STREAMING_ENABLED", "true" if streaming else "false")
    token = "123456:abcdefghijklmnopqrstuvwxyz"
    service = telegram_app.ChatOperatorService(
        runtime=bootstrap_persistent_runtime(tmp_path / "early.db"), bot_token=token, operator_chat_id="123",
        settings=load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": token, "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123",
                                    "NULLION_TELEGRAM_CHAT_ENABLED": "true"}))

    async def no_files(*args, **kwargs):
        return []

    def answer(service, update, *, activity_callback, **kwargs):
        import time

        for text in shown:
            activity_callback({"id": "answer-preview", "label": "Answer", "status_kind": ANSWER_PREVIEW_KIND, "status": "running",
                               "text": text})
            time.sleep(pause)
        return final

    monkeypatch.setattr(telegram_app, "_download_telegram_attachments", no_files)
    monkeypatch.setattr(telegram_app, "_run_typing_keepalive", chat.nothing)
    monkeypatch.setattr(telegram_app, "_call_handle_update_with_activity", answer)
    message = SimpleNamespace(text="¿Cuándo?", caption=None, message_id=42, reply_text=chat.reply_text,
                              from_user=SimpleNamespace(id=123, first_name="Ada", last_name="", username=None),
                              chat=SimpleNamespace(id=123, send_action=chat.nothing))
    await service.on_message(SimpleNamespace(update_id=99, message=message, effective_message=message), SimpleNamespace(bot=None))
    return chat


@pytest.mark.parametrize("streaming", [True, False])
def test_telegram_turns_the_shown_paragraphs_into_the_answer(tmp_path, monkeypatch, streaming):
    final = "**Sonntag** offen.\n\nBis bald."
    chat = asyncio.run(telegram(tmp_path, monkeypatch, Chat(), final=final, streaming=streaming))
    assert list(chat.screen.values()) == ["<b>Sonntag</b> offen.\n\nBis bald."]
    assert (chat.history[0] == ["<b>Sonntag</b> offen."]) is streaming and all(len(shown) == 1 for shown in chat.history)


def test_a_beginning_that_was_not_the_answer_goes_before_the_answer_comes(tmp_path, monkeypatch):
    chat = asyncio.run(telegram(tmp_path, monkeypatch, Chat(), final="Fertig.", shown=("Eins.", "", "Zwei."), pause=1.2))
    assert chat.history == [["Eins."], [], ["Fertig."]]


def test_the_answer_survives_a_beginning_that_is_taken_back_at_the_same_moment(tmp_path, monkeypatch):
    chat = asyncio.run(telegram(tmp_path, monkeypatch, Chat(), final="Fertig.", shown=("Eins.", ""), pause=0))
    assert list(chat.screen.values()) == ["Fertig."]


def test_a_long_answer_is_sent_before_its_shown_beginning_goes(tmp_path, monkeypatch):
    final = "**Sonntag** offen.\n\n" + "\n\n".join(f"Satz {number} über das Haus." for number in range(400))
    chat = asyncio.run(telegram(tmp_path, monkeypatch, Chat(), final=final))
    assert [shown for shown in chat.history if not shown] == [] and "<b>Sonntag</b> offen." not in chat.screen.values()
    assert len(chat.screen) > 1 and "Satz 399" in list(chat.screen.values())[-1]


def test_an_uncertain_preview_does_not_cost_the_answer(tmp_path, monkeypatch):
    chat = asyncio.run(telegram(tmp_path, monkeypatch, Chat(unsure=True), final="**Sonntag** offen.\n\nBis bald."))
    assert list(chat.screen.values()) == ["<b>Sonntag</b> offen.\n\nBis bald."]


def test_a_growing_answer_shows_no_page_card_and_counts_only_what_is_read(tmp_path, monkeypatch):
    cards = []

    class Watching(Chat):
        async def reply_text(self, text, **options):
            cards.append(options.get("disable_web_page_preview"))
            return await super().reply_text(text, **options)

    links = " ".join(f"[Haus {number}](https://haus.test/{'a' * 150}{number})" for number in range(30))
    chat = asyncio.run(telegram(tmp_path, monkeypatch, Watching(), final="Fertig.", shown=(f"Offen. {links}",)))
    assert "Haus 29" in chat.history[0][0] and cards[0] is True and list(chat.screen.values()) == ["Fertig."]


def test_after_an_uncertain_preview_no_other_one_follows(tmp_path, monkeypatch):
    shown = ("Eins.", "Eins.\n\nZwei.", "Eins.\n\nZwei.\n\nDrei.")
    chat = asyncio.run(telegram(tmp_path, monkeypatch, Chat(unsure=True), final=shown[-1], shown=shown, pause=1.2))
    # The uncertain one and the answer. Every further preview could have become a message of its own.
    assert chat.sent == 2 and list(chat.screen.values()) == [shown[-1]]


def test_a_waiting_paragraph_never_follows_an_answer_with_a_file(tmp_path, monkeypatch):
    report = tmp_path / "bericht.txt"
    report.write_text("Bericht", encoding="utf-8")

    async def run():
        chat = await telegram(tmp_path, monkeypatch, Chat(), final=f"Fertig.\nMEDIA:{report}",
                              shown=("Eins.", "Eins.\n\nZwei."), pause=.05)
        await asyncio.sleep(1.3)
        return chat

    chat = asyncio.run(run())
    assert chat.screen and not any("Eins" in text for text in chat.screen.values())


@pytest.mark.parametrize("wait", [0, .3])
def test_a_stop_takes_the_shown_beginning_away(tmp_path, monkeypatch, wait):
    """Also when the stop arrives while Telegram still confirms the message."""
    import threading

    from nullion import telegram_app

    chat, services = Chat(), []
    first, real = asyncio.Event(), chat.reply_text

    async def reply_text(text, **kwargs):
        sent = await real(text, **kwargs)
        if "Sonntag" in text:
            first.set()
            await asyncio.sleep(0)
        return sent

    chat.reply_text = reply_text
    create = telegram_app.ChatOperatorService.on_message

    async def on_message(self, update, context):
        services.append(self)
        await create(self, update, context)

    monkeypatch.setattr(telegram_app.ChatOperatorService, "on_message", on_message)

    async def run():
        running = asyncio.create_task(telegram(tmp_path, monkeypatch, chat, final="**Sonntag** offen.\n\nBis bald.", pause=2))
        await asyncio.wait_for(first.wait(), 20)
        await asyncio.sleep(wait)
        stop = SimpleNamespace(text="/stop", caption=None, message_id=43, reply_text=chat.reply_text,
                               from_user=SimpleNamespace(id=123, first_name="Ada", last_name="", username=None),
                               chat=SimpleNamespace(id=123, send_action=chat.nothing))
        await services[0].on_message(SimpleNamespace(update_id=100, message=stop, effective_message=stop), SimpleNamespace(bot=None))
        await asyncio.wait([running], timeout=10)

    asyncio.run(run())
    assert not any("Sonntag" in text for text in chat.screen.values()), chat.history


LONG = "日本語の段落です。" * 30  # No spaces and no English, like any other language.


def plain(*pieces, clean=lambda text: True):
    shown = []
    follower = EarlyReply(clean=clean, show=lambda text: not shown.append(text))
    follower.start()
    for name, delta in pieces:
        follower.feed(name, delta)
    return follower, shown


def test_plain_words_come_paragraph_by_paragraph():
    follower, shown = plain((None, LONG), (None, "\n"), (None, "\nZwei."), (None, "\n\n## Titel\n\n"), (None, "Drei.\n\nVi"))
    assert shown == [LONG, f"{LONG}\n\nZwei.", f"{LONG}\n\nZwei.\n\n## Titel\n\nDrei."] and follower.shown == shown[-1]


@pytest.mark.parametrize("pieces, clean", [
    ([(None, "Ich sehe nach.\n\n"), ("request_tool_scope", "{}")], True),  # A lead-in to a tool call.
    ([(None, "x" * (SHORT_REPLY_CHARS - 1) + "\n\n")], True),
    ([("request_tool_scope", "{}"), (None, LONG + "\n\n")], True),
    ([(None, LONG + "\n\n")], False),
])
def test_what_may_not_be_the_answer_is_not_shown(pieces, clean):
    assert plain(*pieces, clean=lambda text: clean)[1] == []


def test_words_sent_again_after_a_break_show_no_second_beginning():
    follower, shown = plain((None, LONG + "\n\n"))
    follower.start()
    follower.feed(None, "Anders. " * 60 + "\n\n")
    assert shown == [LONG]


def test_two_readers_of_one_step_do_not_disturb_each_other():
    class Broken:
        closed = True

        def start(self):
            raise RuntimeError("broken")

        def feed(self, name, delta):
            raise RuntimeError("broken")

    follower, shown = plain()
    both = ReadTogether(Broken(), follower)
    both.start()
    both.feed(None, LONG + "\n\n")
    assert shown == [LONG] and not both.closed
    follower.close()
    assert both.closed


@pytest.mark.parametrize("change", [
    {}, {"shown": True}, {"results": [object()]}, {"open_goal": True}, {"production": True}, {"repair": True}, {"artifacts": ["/tmp/a.pdf"]},
    {"recovery": True}, {"cancelled": True}, {"listing": object()}, {"delivery": True}, {"streams": True},
    {"deferred": True}])
def test_only_a_first_step_without_open_work_shows_its_words(change):
    from nullion.agent_turn.writer import may_show_reply_early

    turn = SimpleNamespace(
        results=change.get("results", []), compact_listing=change.get("listing"), verified_delivery=change.get("delivery", False),
        checkpoint=SimpleNamespace(outcomes={"a": {"required": True, "kind": "fact", "status": "pending"}} if change.get("open_goal") else {}),
        state={"artifacts": change.get("artifacts"), "is_request_recovery": change.get("recovery"), "tool_results": [],
               "cancellation_checker": lambda: change.get("cancelled", False)})
    prompt = SimpleNamespace(production=change.get("production"), message_only_repair=change.get("repair"),
                             deferred_observation=change.get("deferred"))
    assert may_show_reply_early(turn, prompt, {"text_delta_callback": print} if change.get("streams") else {},
                                SimpleNamespace(answer_shown=change.get("shown", False))) is (not change)

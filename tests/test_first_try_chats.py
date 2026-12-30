"""Faults found by letting made-up people chat with Nullion once. Each made a clear request fail on the first try."""
import asyncio
from pathlib import Path
from types import SimpleNamespace

from hypothesis import given, settings, strategies as st
import pytest

from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, _build_file_search_handler, _file_name_matcher


def found(root, pattern, **args):
    result = _build_file_search_handler(root, include_principal_workspace=False)(
        ToolInvocation("s", "file_search", "operator", {"pattern": pattern, **args}))
    assert result.status == "completed", result
    return {Path(path).name for path in result.output["matches"]}


@pytest.mark.parametrize("pattern, names", [
    ("*.png", {"telegram-photo.png"}), ("*party*", {"party.csv"}), ("**/*.csv", {"party.csv"}), ("part?.csv", {"party.csv"}),
    ("uploads/*.png", {"telegram-photo.png"}), ("**/party.csv", {"party.csv"}), ("other/*.png", set()),
    ("party", {"party.csv"}), ("PARTY.CSV", {"party.csv"}), ("*", {"telegram-photo.png", "party.csv", "liste [1].txt"}),
    ("*[1].txt", {"liste [1].txt"}), ("*.jpg", set()),
])
def test_a_file_is_found_by_part_of_its_name_or_by_a_wildcard(tmp_path, pattern, names):
    uploads = tmp_path / "uploads"
    uploads.mkdir()
    for name in ("telegram-photo.png", "party.csv", "liste [1].txt"):
        (uploads / name).write_text("x")
    assert found(tmp_path, pattern) == names


def test_a_wildcard_does_not_hide_text_inside_a_file(tmp_path):
    (tmp_path / "a.txt").write_text("Türcode 4471")
    assert found(tmp_path, "*4471*", search_contents=True) == {"a.txt"}
    assert found(tmp_path, "*", search_contents=True) == {"a.txt"}


@settings(max_examples=150, deadline=None)
@given(st.text(alphabet="abÄ青 .-[]()1", min_size=1, max_size=12), st.data())
def test_every_part_of_a_name_finds_it_with_and_without_stars(name, data):
    start = data.draw(st.integers(0, len(name) - 1))
    part = name[start:data.draw(st.integers(start + 1, len(name)))].lower()
    for pattern in (part, f"*{part}*", f"**/*{part}*"):
        assert _file_name_matcher(pattern)(Path("/files"), name), pattern


def history(tmp_path, turns, attachments=(), **args):
    from nullion.conversation_history_tools import with_conversation_history_tool
    from nullion.runtime import bootstrap_persistent_runtime

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    for index, (chat, asked, answered) in enumerate(turns):
        runtime.store.add_conversation_event({
            "conversation_id": chat, "event_type": "conversation.chat_turn", "turn_id": f"t{index}",
            "created_at": f"2026-12-26T12:{index:02d}:00+00:00", "user_message": asked, "assistant_reply": answered})
    for chat, turn_id, path in attachments:
        runtime.store.add_conversation_event({
            "conversation_id": chat, "event_type": "conversation.source_attachments", "turn_id": turn_id,
            "created_at": "2026-12-26T12:00:00+00:00",
            "attachments": [{"name": "photo.png", "path": str(path), "media_type": "image/jpeg"}]})
    registry = with_conversation_history_tool(ToolRegistry(), runtime=runtime, conversation_id="telegram:1")
    return registry.invoke(ToolInvocation("h", "chat_history_search", "operator", args)).output


def test_without_a_word_match_the_newest_turns_and_their_files_are_shown(tmp_path):
    from nullion.conversation_history_tools import compact_history_search_output

    photo = tmp_path / "photo.png"
    photo.write_bytes(b"x")
    turns = [("telegram:1", "can u put this in my calendar", "Dental cleaning, 77 Mill Street, 2nd floor"),
             ("telegram:2", "a different chat", "nobody else's business"), ("telegram:1", "thanks", "")]
    output = history(tmp_path, turns, [("telegram:1", "t0", photo), ("telegram:1", "t2", tmp_path / "gone.png")], query="dentist")
    assert output["matches"] == [] and output["match_count"] == 0
    assert [row["turn_id"] for row in output["latest_turns"]] == ["t0", "t2"]
    first, last = output["latest_turns"]
    assert "2nd floor" in first["assistant_reply"]
    assert first["attachments"][0]["path"] == str(photo) and first["attachments"][0]["availability"] == "available"
    assert last["attachments"][0]["availability"] == "missing"
    assert compact_history_search_output(output)["latest_turns"] == output["latest_turns"]


def test_the_overview_never_leaves_the_chat_that_asks(tmp_path):
    secret = tmp_path / "secret.png"
    secret.write_bytes(b"x")
    # Two people can have the same turn id. Neither text nor files may cross over.
    turns = [("telegram:2", "their question", "their answer"), ("telegram:1", "my question", "my answer")]
    output = history(tmp_path, turns, [("telegram:2", "t0", secret), ("telegram:2", "t1", secret)], query="dentist")
    assert [row["turn_id"] for row in output["latest_turns"]] == ["t1"]
    assert "their" not in str(output["latest_turns"]) and "attachments" not in output["latest_turns"][0]
    others = history(tmp_path / "other", turns[:1], [("telegram:2", "t0", secret)], query="dentist")
    assert "latest_turns" not in others and "secret" not in str(others)


def test_a_found_turn_names_the_photo_that_came_with_it(tmp_path):
    photo = tmp_path / "photo.png"
    photo.write_bytes(b"x")
    turns = [("telegram:1", "Pfannkuchen ohne Eier", "Nimm Joghurt."), ("telegram:1", "danke", "Gern.")]
    output = history(tmp_path, turns, [("telegram:1", "t0", photo)], query="Pfannkuchen")
    assert output["matches"][0]["attachments"][0]["path"] == str(photo)
    assert "latest_turns" not in output
    assert "latest_turns" not in history(tmp_path / "empty", [], query="Pfannkuchen")


def test_the_overview_shrinks_before_it_breaks_the_limit(tmp_path):
    import json
    from nullion.conversation_history_tools import compact_history_search_output

    output = history(tmp_path, [("telegram:1", "青" * 400, "葉" * 900)] * 30, query="dentist")
    assert len(output["latest_turns"]) == 12
    small = compact_history_search_output(output, max_chars=3000)
    assert len(json.dumps(small, ensure_ascii=False)) <= 3000 and small["latest_turns"][-1]["turn_id"] == "t29"


def test_the_answer_stays_when_a_reminder_was_saved_too():
    from nullion import telegram_app

    card = telegram_app.DecisionCard(text="Reminder set", reply_markup=object())
    shown, extra = telegram_app._promote_reminder_card_to_primary(None, card, reply="3 Tassen sind etwa 360 g.")
    assert shown.text == "3 Tassen sind etwa 360 g." and shown.reply_markup is card.reply_markup and extra is None
    for empty in (None, "", "  "):
        assert telegram_app._promote_reminder_card_to_primary(None, card, reply=empty) == (card, None)
    approval = telegram_app.DecisionCard(text="Allow?", reply_markup=None)
    assert telegram_app._promote_reminder_card_to_primary(approval, card, reply="x") == (approval, card)


@pytest.mark.parametrize("action, removed", [("cancel", 1), ("edit_time", 0)])
def test_a_reminder_button_answers_below_and_leaves_the_text(monkeypatch, action, removed):
    from nullion import telegram_app

    sent, edits = [], []

    async def deliver(message, reply, **_):
        sent.append(reply)

    async def edit_reply_markup(reply_markup):
        edits.append(reply_markup)

    monkeypatch.setattr(telegram_app, "_deliver_reply", deliver)
    asyncio.run(telegram_app._deliver_reminder_action_result(
        SimpleNamespace(edit_reply_markup=edit_reply_markup), action, "Reminder cancelled."))
    assert sent == ["Reminder cancelled."] and edits == [None] * removed


def read(identity):
    return ToolResult("r", "terminal_exec", "completed", {"stdout": "x"},
                      response_requirements={"_citable_source_excerpts": {identity: {"pointer": "/stdout"}}})


@pytest.mark.parametrize("mark", ["[E28b6b2fba8b3e5be]", "[[E28b6b2fba8b3e5be]]", "【E28b6b2fba8b3e5be】", "E28b6b2fba8b3e5be"])
def test_marks_for_quoted_passages_never_reach_the_reader(mark):
    from nullion.request_outcomes import without_issued_references

    results = [read("E28b6b2fba8b3e5be")]
    assert without_issued_references(f"4 Personen kommen. {mark}", results) == "4 Personen kommen."
    other = "Seriennummer [E1111111111111111] bleibt."
    assert without_issued_references(other, results) == other
    assert without_issued_references(f"x {mark}", []) == f"x {mark}"
    assert without_issued_references(None, results) is None


@pytest.mark.parametrize("address", ["[[{0}]]", "cite:{0}", "cite:[[{0}]]", "[[{0}]][[{0}]]"])
def test_a_link_with_only_a_mark_as_its_address_never_reaches_the_reader(address):
    """A file or an email has no web address, so nothing is left to open once the mark is gone."""
    from nullion.request_outcomes import without_issued_references

    results = [read("E28b6b2fba8b3e5be")]
    link = lambda label, mark="E28b6b2fba8b3e5be": f"[{label}]({address.format(mark)})"
    rows = f"1. Tour — 22 €. {link('Source')}\n2. Fahrt — 34 €. {link('Source')}\nIn der {link('Notiz')} steht 22 €."
    assert without_issued_references(rows, results) == "1. Tour — 22 €.\n2. Fahrt — 34 €.\nIn der Notiz steht 22 €."
    # Words that say something always stay, also after the full stop of a list number or an abbreviation.
    titles = f"1. {link('Tour')} — 22 €\n2. {link('Fahrt')}\n3. {link('Fahrt')}\nEs gibt eine. {link('Tour')}\nMit Dr. {link('Meyer')} um 9"
    assert without_issued_references(titles, results) == "1. Tour — 22 €\n2. Fahrt\n3. Fahrt\nEs gibt eine. Tour\nMit Dr. Meyer um 9"
    kept = f"[Page](https://a.test/) {link('Other', 'E1111111111111111')}"
    assert without_issued_references(kept, results) == kept


def scope(*required):
    return ToolResult("s", "request_tool_scope", "completed", {"requested_required_tool_names": list(required),
        "required_tool_names": [], "scheduler_action": "mutate", "capabilities": ["scheduler_mutate"]})


LEFT = "No scheduled task or reminder was changed."


def listed(*rows, tool="list_crons", more=False):
    return ToolResult("l", tool, "completed", {tool.removeprefix("list_"): list(rows), "has_more": more})


def test_nothing_saved_to_delete_is_said_and_not_asked():
    from nullion.agent_turn.policy import _missing_scope_action_final_reply as reply

    rows = [scope("delete_cron"), listed()]
    text = reply("scheduler mutation", tool_results=rows, answer="Der Witz war nie gespeichert.")
    assert text == f"Der Witz war nie gespeichert.\n\n{LEFT}"
    assert reply("scheduler mutation", tool_results=rows, answer=text) == text
    assert reply("scheduler mutation", tool_results=rows) == LEFT
    # A new job can miss its schedule. An unfinished list, or the list of the other kind, proves nothing.
    for rows in ([scope("create_cron"), listed()], [scope("delete_cron")], [scope("delete_cron"), listed(more=True)],
                 [scope("delete_cron"), listed(tool="list_reminders")], [scope("delete_cron", "delete_reminder"), listed()]):
        assert "missing schedule" in reply("scheduler mutation", tool_results=rows, answer="Hm.")


@pytest.mark.parametrize("answer", ["Es gibt keine Erinnerungen.", "リマインダーはありません。"])
def test_without_a_reminder_the_reply_says_so_in_the_language_of_the_chat(answer):
    from nullion.agent_turn.policy import _missing_scope_action_final_reply as reply
    from nullion.response_sanitizer import sanitize_user_visible_reply

    rows = [scope("delete_reminder"), listed(tool="list_reminders")]
    shown = sanitize_user_visible_reply(user_message="x", reply=reply("scheduler mutation", tool_results=rows, answer=answer), tool_results=rows)
    assert shown == f"{answer}\n\n{LEFT}"


def test_only_the_missing_changes_decide_whether_nothing_is_saved():
    from nullion.agent_turn.policy import _nothing_saved_to_change as nothing

    rows = [scope("toggle_cron", "delete_reminder", "stop_live_tracker"), listed({"name": "Wort des Tages"}),
            listed(tool="list_reminders"), ToolResult("t", "list_live_trackers", "completed", {"trackers": []})]
    # The saved job hides nothing: it was turned off, and there is no reminder and no running tracker.
    assert not nothing(None, rows)
    for missing in ({"delete_reminder"}, {"stop_live_tracker"}, {"delete_reminder", "stop_live_tracker"}):
        assert nothing(None, rows, missing), missing
    for missing in ({"toggle_cron"}, {"toggle_cron", "delete_reminder"}, {"resume_live_tracker"}, {"create_cron"}, {"file_write"}, set()):
        assert not nothing(None, rows, missing), missing
    ended = {"id": "e", "state": "stopped"}
    for output, none_left in (({"trackers": [ended]}, True), ({"trackers": [ended, {"id": "b", "state": "blocked"}]}, False),
                              ({"trackers": [{"id": "a", "state": "active"}]}, False),
                              ({"trackers": [], "inventory_scope": {"query": "Wind"}}, False),
                              ({"trackers": [ended], "inventory_scope": {"query": "Wind"}}, False)):
        assert nothing(None, [*rows[:3], ToolResult("t", "list_live_trackers", "completed", output)], {"stop_live_tracker"}) is none_left, output


@pytest.mark.parametrize("claim", ["Erledigt, ich habe die Aufgabe gelöscht.", "削除しました。", "Done, I deleted it."])
@pytest.mark.parametrize("tool, reader", [("delete_cron", "list_crons"), ("delete_reminder", "list_reminders")])
def test_a_claimed_deletion_is_not_shown_while_something_is_saved(claim, tool, reader):
    from nullion.agent_turn.policy import _missing_scope_action_final_reply as reply

    rows = [scope(tool), listed({"name": "Witz des Tages"}, tool=reader)]
    assert reply("scheduler mutation", tool_results=rows, answer=claim) == f"{LEFT} These are saved:\n- Witz des Tages"
    # Its question stays, for example which of two it should delete.
    question = "Welche?\n\n1. Witz des Tages\n2. Wort des Tages"
    assert reply("scheduler mutation", tool_results=rows, answer=question, asked=True) == f"{question}\n\n{LEFT}"


@pytest.mark.parametrize("claim", ["Erledigt, ich habe die Aufgabe gelöscht.", "削除しました。"])
@pytest.mark.parametrize("arguments", [{"query": "xyzzy"}, {"target_id": "gone"}, {"creator_filter": "unknown"}, {"offset": 5}])
def test_an_empty_search_does_not_prove_that_nothing_is_saved(tmp_path, monkeypatch, claim, arguments):
    from nullion import crons
    from nullion.agent_turn.policy import _missing_scope_action_final_reply as reply, _nothing_saved_to_change
    from nullion.tools import register_cron_tools

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    registry = ToolRegistry()
    register_cron_tools(registry)

    def listing(**args):
        found = registry.invoke(ToolInvocation("l", "list_crons", "operator", args))
        assert found.status == "completed", found
        return found

    empty = [scope("delete_cron"), listing()]
    assert _nothing_saved_to_change(None, empty)
    crons.add_cron(name="Witz des Tages", schedule="0 8 * * *", task="Ein Witz", workspace_id="workspace_admin",
                   creator_user_id="admin")
    searched = listing(**arguments)
    assert searched.output["crons"] == [] and listing().output["crons"]
    rows = [scope("delete_cron"), searched]
    assert not _nothing_saved_to_change(None, rows)
    text = reply("scheduler mutation", tool_results=rows, answer=claim)
    assert claim not in text and text.startswith(LEFT)
    assert ("Witz des Tages" in text) == ("query" in arguments)


def test_buttons_come_only_with_a_single_new_reminder():
    from datetime import UTC, datetime
    from nullion import telegram_app

    saved = {name: SimpleNamespace(task_id=name, text=name, chat_id="telegram:1", due_at=datetime(2027, 1, 1, tzinfo=UTC))
             for name in ("laundry", "dinner")}
    runtime = SimpleNamespace(store=SimpleNamespace(reminders=saved, get_reminder=saved.get))
    assert telegram_app._check_new_reminder_card(runtime, frozenset(), chat_id="1") is None
    card = telegram_app._check_new_reminder_card(runtime, frozenset({"dinner"}), chat_id="1")
    assert "laundry" in card.text


def test_the_marks_leave_the_text_of_an_unfinished_answer_too():
    from nullion.agent_turn.completion import _complete_agent_turn

    text = "Three files: [E28b6b2fba8b3e5be]"
    done = _complete_agent_turn({"tool_results": [read("E28b6b2fba8b3e5be")], "artifacts": [], "user_message": "x"},
                                final_text=text, response_fulfilled=False, completion_failure_reply=text)["result"]
    assert done.completion_failure_reply == done.final_text == "Three files:"


def test_a_finished_change_is_not_called_unusable():
    from nullion.chat_operator import _unfulfilled_turn_reply

    saved = ToolResult("r", "set_reminder", "completed", {"action_receipt": {"summary": "Reminder scheduled: Zahnarzt."}})
    reply, _ = _unfulfilled_turn_reply(SimpleNamespace(completion_failure_reply="", tool_results=[saved]))
    assert reply.startswith("Reminder scheduled: Zahnarzt.") and "No usable result" not in reply
    assert "No usable result" in _unfulfilled_turn_reply(SimpleNamespace(completion_failure_reply=None, tool_results=[]))[0]


@pytest.mark.parametrize("results", [[], [read("E28b6b2fba8b3e5be")]])
def test_the_rule_for_open_details_stands_beside_the_question_tool_on_every_step(results):
    from nullion.agent_turn.prepare import _offer_user_choices
    from nullion.reasoning_guidance import LIKELY_HOUR_GUIDANCE, OPEN_DETAIL_GUIDANCE

    options = {"tools": [{"name": "request_tool_scope"}], "system": ""}
    prompt = SimpleNamespace(production=False, message_only_repair=False, retained_scope_repair=None)
    _offer_user_choices(SimpleNamespace(state={}, results=results), prompt, options)
    assert options["tools"][-1]["name"] == "PresentUserChoices"
    assert OPEN_DETAIL_GUIDANCE in options["system"] and LIKELY_HOUR_GUIDANCE in options["system"]

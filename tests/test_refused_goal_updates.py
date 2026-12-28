"""A refused goal update says what is wrong, keeps valid proof, and leaves a log entry without content."""
import json

import pytest

from dataclasses import replace

from nullion.request_outcomes import accepted_record, apply_scope, refresh, refusal_record, snapshot
from nullion.source_json_pointer import missing_field_message
from nullion.tools import ToolResult

GOAL = {"required_outcomes": [{"id": "g", "description": "Öffnungszeiten", "kind": "fact"}]}
PAGE = ToolResult("read-1", "browser_read_pages", "completed", {
    "result_kind": "browser_page_collection",
    "pages": [{"url": "https://blocked.test/", "status": "failed"}, {"url": "https://library.test/", "status": "completed"}],
    "documents": [{"url": "https://library.test/", "text": "Geöffnet bis 21 Uhr."}],
})
TEXT = {"invocation_id": "read-1", "json_pointer": "/documents/0/text", "value": "Geöffnet bis 21 Uhr."}
NOT_OPENED = {"invocation_id": "read-1", "json_pointer": "/pages/0/status", "value": "failed"}


def prove(*evidence):
    goals = apply_scope({}, GOAL, [])
    return apply_scope(goals, {"outcome_updates": [{"id": "g", "status": "verified", "evidence": list(evidence)}]}, [PAGE])["g"]


def test_a_page_state_is_refused_with_the_places_that_count():
    with pytest.raises(ValueError, match="under /documents, /items, /details or /verified_pages") as refused:
        prove(TEXT, NOT_OPENED)
    assert "leave this reference out" in str(refused.value)
    assert prove(TEXT)["status"] == "verified"


def test_a_missing_field_names_what_is_there_without_its_values():
    message = missing_field_message(PAGE.output, "/documents/0/title")
    assert "/documents/0 has fields: url, text" in message and "21" not in message
    assert "/documents has entries 0 to 0" in missing_field_message(PAGE.output, "/documents/4/text")
    assert "Its top level has fields" in missing_field_message(PAGE.output, "/items/0")
    with pytest.raises(ValueError, match="has fields: url, text"):
        prove({**TEXT, "json_pointer": "/documents/0/title"})


@pytest.mark.parametrize("row", [
    {"id": "g", "status": "verified", "evidence": [{**TEXT, "json_pointer": "/documents/0/title"}]},
    {"id": "g", "status": "verified", "evidence": [{**TEXT, "json_pointer": "/Privat 21/x"}]},
    {"id": "g", "status": "verified", "evidence": [{**TEXT, "json_pointer": "/anna_miller/0"}]},
    {"id": ["g"], "status": "verified", "evidence": None}, {}, None,
])
def test_the_log_entry_holds_no_content(row):
    goals = apply_scope({}, GOAL, [])
    try:
        apply_scope(goals, {"outcome_updates": [row]}, [PAGE])
    except Exception as error:  # noqa: BLE001 - every refusal is recorded the same way
        entry = refusal_record(error, row, goals, [PAGE])
    assert entry["error"]
    written = json.dumps(entry, ensure_ascii=False)
    assert not any(private in written for private in ("Geöffnet", "Privat", "anna", "Öffnungszeiten", "library.test", "read-1"))


@pytest.mark.parametrize("results, reason", [
    ([], "receipt"), ([replace(PAGE, output={**PAGE.output, "documents": [{"text": "Geschlossen."}]})], None),
    ([replace(PAGE, output={**PAGE.output, "result_kind": "other"})], "changed"),
])
def test_a_proven_goal_never_opens_again_without_its_reason(results, reason):
    goals = {"g": prove(TEXT)}
    refresh(goals, [PAGE])
    assert goals["g"]["status"] == "verified" and "reopened_because" not in goals["g"]
    refresh(goals, results)
    row = snapshot(goals)["outcomes"][0]
    assert (row["status"], row["evidence"]) == ("pending", []) and "no longer holds" in row["reopened_because"]
    assert reason is None or reason in row["reopened_because"]
    # A new proof closes the goal and takes the reason away.
    assert "reopened_because" not in apply_scope(goals, {"outcome_updates": [{"id": "g", "status": "verified", "evidence": [TEXT]}]}, [PAGE])["g"]


@pytest.mark.parametrize("row", [{"id": "g", "status": "verified", "evidence": [TEXT]}, {"id": "g", "status": "pending"}])
def test_an_accepted_update_leaves_its_status_without_content(row):
    goals = apply_scope({}, GOAL, [])
    entry = accepted_record(row, apply_scope(goals, {"outcome_updates": [row]}, [PAGE]), [PAGE])
    assert entry == {"status": row["status"], "goal_kind": "fact", "tools": ["browser_read_pages"] if "evidence" in row else [],
                     "path_starts": ["documents"] if "evidence" in row else []}


_COMMANDS_ONLY, _FILE, _LISTED = ["terminal_exec"], {"changed_files": ["/w/a.txt"]}, {"stdout": "a.txt neu"}


@pytest.mark.parametrize("planned, output, pointer, value, later, proven", [
    (_COMMANDS_ONLY, _FILE, "/changed_files/0", "/w/a.txt", None, True),
    (_COMMANDS_ONLY, _LISTED, "/stdout", "a.txt", None, True),
    (_COMMANDS_ONLY, _LISTED, "/stdout", "a.txt", {"stdout": "ok"}, True),
    # Silent, as opening a draft is. An earlier list does not show it either.
    (_COMMANDS_ONLY, {}, "/exit_code", 0, None, False),
    (_COMMANDS_ONLY, _LISTED, "/exit_code", 0, None, False),
    (_COMMANDS_ONLY, _LISTED, "/stdout", "a.txt", {"stdout": ""}, False),
    (_COMMANDS_ONLY, _FILE, "/changed_files/0", "/w/a.txt", {"stdout": ""}, False),
    (_COMMANDS_ONLY, _FILE, "/changed_files/0", "/w/a.txt", {"stdout": "500", "egress_attempts": [{"host": "shop.test"}]}, False),
    (_COMMANDS_ONLY, _LISTED, "/stdout", "a.txt", {"stdout": "500", "egress_attempts": [{"host": "shop.test"}]}, False),
    # The other side can refuse and the command still ends well.
    (_COMMANDS_ONLY, {**_LISTED, "egress_attempts": [{"host": "shop.test"}]}, "/stdout", "a.txt", None, False),
    (_COMMANDS_ONLY, {**_FILE, "egress_attempts": [{"host": "shop.test"}]}, "/changed_files/0", "/w/a.txt", None, False),
    (_COMMANDS_ONLY, {**_FILE, "exit_code": 1}, "/changed_files/0", "/w/a.txt", None, False),
    (["terminal_exec", "send_mail"], _LISTED, "/stdout", "a.txt", None, False),
    ([], _LISTED, "/stdout", "a.txt", None, False),
])
def test_a_command_proves_an_action_only_by_what_it_shows(planned, output, pointer, value, later, proven):
    def ran(name, output):
        return ToolResult(name, "terminal_exec", "completed", {"exit_code": 0, "stdout": "", "stderr": "", **output})

    results = [ToolResult("s", "request_tool_scope", "completed", {"required_tool_names": planned}), ran("c", output)]
    results += [ran("d", later)] if later else []
    goals = apply_scope({}, {"required_outcomes": [{"id": key, "description": key, "kind": "action"} for key in ("g", "h")]}, [])

    def cite(goal):
        return {"outcome_updates": [{"id": goal, "status": "verified", "evidence": [
            {"invocation_id": "c", "json_pointer": pointer, "value": value}]}]}
    if not proven:
        with pytest.raises(ValueError):
            apply_scope(goals, cite("g"), results)
        return
    done = apply_scope(goals, cite("g"), results)
    assert done["g"]["status"] == "verified"
    # One passage proves one action, and what is proven stays so when a silent command follows.
    with pytest.raises(ValueError):
        apply_scope(done, cite("h"), results)
    refresh(done, [*results, ran("e", {})])
    assert done["g"]["status"] == "verified"


WALL = "source_authentication_required"


def _read(status, *pages, tool="browser_read_pages"):
    return ToolResult(f"r-{tool}-{status}-{pages}", tool, status, {
        "pages": [{"requested_url": url, "failure_reason": reason} for url, reason in pages]})


def _scope(own_account, *apps):
    return ToolResult(f"s-{apps}", "request_tool_scope", "completed", {
        "connector_source_user_requested": own_account, "connector_app_ids": list(apps)})


APP, HOME, OTHER = (("https://app.tasks-example.com/list", WALL), ("https://www.tasks-example.com/", WALL), ("https://social-example.com/shop", WALL))


@pytest.mark.parametrize("results, stopped", [
    ([_read("failed", APP)] * 2, {"browser_read_pages"}),
    ([_read("failed", APP), _read("failed", HOME)], {"browser_read_pages"}),
    ([_read("failed", OTHER), _read("failed", APP), _read("failed", OTHER, HOME)], {"browser_read_pages"}),
    ([_read("failed", APP)], set()),
    ([_read("failed", APP), _read("failed", OTHER)], set()),
    ([_read("failed", APP), _read("failed", APP, OTHER)], set()),
    ([_read("failed", APP), _read("completed", ("https://open-example.com/", None)), _read("failed", APP)], set()),
    ([_read("failed", APP), _read("completed", tool="web_search"), _read("failed", APP)], set()),
    ([_read("failed", APP), _read("failed", APP, ("https://open-example.com/", "source_error"))], set()),
    ([_read("failed", (None, WALL))] * 2, set()),
    ([_read("failed")] * 2, set()),
])
def test_only_the_same_site_asking_again_for_a_sign_in_ends_the_tries(results, stopped):
    from nullion.tool_repair_contract import readers_stopped_by_sign_in

    assert readers_stopped_by_sign_in(results) == stopped


@pytest.mark.parametrize("scope, open_goals, stops", [
    (_scope(True, "tasks"), 1, True), (_scope(True), 1, True),
    # The weather, or a second account, can still be read.
    (_scope(True, "tasks"), 2, False), (_scope(True), 2, False), (_scope(True, "tasks", "boards"), 1, False),
    (_scope(False), 1, False), (_scope(True, "tasks"), None, False),
])
def test_one_sign_in_page_is_enough_when_only_that_account_has_the_answer(scope, open_goals, stops):
    from nullion.tool_repair_contract import readers_stopped_by_sign_in

    assert bool(readers_stopped_by_sign_in([scope, _read("failed", APP)], open_goals=open_goals)) is stops
    mixed = _read("failed", APP, ("https://open-example.com/", "source_error"))
    assert not readers_stopped_by_sign_in([scope, mixed], open_goals=open_goals)


@pytest.mark.parametrize("kind, goes_on", [("fact", False), ("action", True)])
def test_a_sign_in_page_ends_only_the_reading_and_the_goal_stays_open(kind, goes_on):
    from nullion.request_outcomes import continuation_update
    from nullion.tools import ToolRegistry
    from nullion.workflow_recovery import WorkflowCheckpoint

    goals = apply_scope({}, {"required_outcomes": [GOAL["required_outcomes"][0], {"id": "h", "description": "x", "kind": kind}]}, [])
    checkpoint = WorkflowCheckpoint("w", "c", "d", outcomes=goals)
    results = [_read("failed", APP)] * 2
    state = {"workflow_checkpoint": checkpoint, "tool_results": results, "tool_registry": ToolRegistry()}
    assert (continuation_update(state, "Sign in first.", []) is not None) is goes_on
    checkpoint.finish(results, verified=True)
    assert checkpoint.phase == "blocked" and goals["g"]["status"] == "pending"


@pytest.mark.parametrize("second, note", [(APP, False), (OTHER, True)])
def test_an_answer_after_the_same_sign_in_page_gets_no_fixed_sentence(second, note):
    from nullion.response_fulfillment_contract import evaluate_response_fulfillment
    from nullion.runtime_store import RuntimeStore

    answer = "Asanaに接続されていません。"
    decision = evaluate_response_fulfillment(
        store=RuntimeStore(), conversation_id="c", user_message="タスクを見せて", reply=answer, preserve_authored_reply=True,
        tool_results=[ToolResult("s", "chat_history_search", "completed", {"results": []}), _read("failed", APP), _read("failed", second)],
        required_tool_names=("browser_read_pages",))
    assert not decision.satisfied and decision.missing_requirements
    assert (decision.reply != answer) is note and decision.reply.startswith(answer)


def test_without_any_other_result_the_fixed_sentence_still_replaces_the_answer():
    """Known limit: such an answer has nothing behind it, so it doesn't go out as it is."""
    from nullion.response_fulfillment_contract import evaluate_response_fulfillment
    from nullion.runtime_store import RuntimeStore

    decision = evaluate_response_fulfillment(
        store=RuntimeStore(), conversation_id="c", user_message="タスクを見せて", reply="Asanaに接続されていません。", preserve_authored_reply=True,
        tool_results=[_read("failed", APP)] * 2, required_tool_names=("browser_read_pages",))
    assert not decision.satisfied and decision.reply.startswith("I couldn't finish")


@pytest.mark.parametrize("question,printed", [("Gibt es die Datei?", "{path}"), ("ファイルはありますか", "{path} はありません")])
def test_a_note_about_found_files_leaves_the_proof_of_a_command_alone(tmp_path, question, printed):
    """At the end of a run, files that it only found are noted on its last lookup. That is not a new result."""
    from nullion.artifacts import FOUND_FILES_KEY, hold_back_found_files

    path = str(tmp_path / "state.json")
    command = ToolResult("t", "terminal_exec", "completed", {"exit_code": 0, "stdout": printed.format(path=path), "stderr": ""})
    goals = apply_scope(apply_scope({}, GOAL, []), {"outcome_updates": [{"id": "g", "status": "verified", "evidence": [
        {"invocation_id": "t", "json_pointer": "/stdout", "value": command.output["stdout"]}]}]}, [command])
    hold_back_found_files(f"MEDIA:{path}", [path], user_message=question, tool_results=[command])
    assert command.output[FOUND_FILES_KEY]
    refresh(goals, [command])
    assert goals["g"]["status"] == "verified" and "reopened_because" not in goals["g"]
    # A result that really changed still opens the goal again.
    command.output["exit_code"] = 1
    refresh(goals, [command])
    assert goals["g"]["status"] == "pending"

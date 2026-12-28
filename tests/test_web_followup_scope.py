"""Which follow-ups need a separate scope decision before the main model starts."""
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply
from nullion.chat_attachments import ChatAttachment
from nullion import chat_operator
from nullion.conversation_runtime import ConversationTurnDisposition as Disposition
from nullion.turn_context_policy import TurnToolEvidence


def main_model_decides(*arguments, **options):
    return chat_operator._web_followup_scope_belongs_to_main_model(*arguments, **options)  # Gone, see set_aside_tests.json.


def photo_first(*arguments, **options):
    return chat_operator._photo_belongs_to_main_model(*arguments, **options)  # Gone, see set_aside_tests.json.


FOLLOW_UP = TurnToolEvidence(context_linked=True, retained_read_available=True, prior_tool_scopes=("web",))


@pytest.mark.parametrize("disposition, expected", [
    (Disposition.REVISE, True), (Disposition.BACKGROUND_FOLLOW_UP, True), (Disposition.CONTINUE, False),
    (Disposition.INTERRUPT, False), (Disposition.INDEPENDENT, False),
])
def test_refined_web_goal_goes_straight_to_the_main_model(disposition, expected):
    assert main_model_decides(FOLLOW_UP, disposition) is expected


@pytest.mark.parametrize("disposition", [Disposition.REVISE, Disposition.BACKGROUND_FOLLOW_UP])
@pytest.mark.parametrize("new_research_reply", [False, True])
def test_an_answer_to_our_own_question_is_no_new_goal_for_the_pages(disposition, new_research_reply):
    assert main_model_decides(FOLLOW_UP, disposition, new_research_reply=new_research_reply)
    assert not main_model_decides(FOLLOW_UP, disposition, new_research_reply=new_research_reply,
                                  answers_our_question=True)


@pytest.mark.parametrize("change", [
    {"has_url_target": True}, {"has_attachments": True}, {"requested_extensions": ("pdf",)},
    {"numbered_option_selected": True}, {"retained_read_available": False},
    {"prior_tool_scopes": ("web", "connector")}, {"prior_tool_scopes": ("connector",)}, {"prior_tool_scopes": ()},
])
@pytest.mark.parametrize("disposition", [Disposition.REVISE, Disposition.BACKGROUND_FOLLOW_UP])
def test_other_input_keeps_the_separate_decision(change, disposition):
    assert main_model_decides(replace(FOLLOW_UP, **change), disposition) is False


PHOTO = ChatAttachment("/tmp/foto.png", "foto.png", "image/png")
SENT = TurnToolEvidence(has_attachments=True)


@pytest.mark.parametrize("evidence", [SENT, replace(FOLLOW_UP, has_attachments=True)])
def test_a_sent_photo_goes_straight_to_the_main_model(evidence):
    assert photo_first(evidence, [PHOTO])
    assert photo_first(evidence, [PHOTO, PHOTO])


@pytest.mark.parametrize("change", [
    {"has_url_target": True}, {"has_email_address_target": True}, {"requested_extensions": ("pdf",)},
    {"existing_named_artifact_extensions": ("xlsx",)}, {"numbered_option_selected": True},
    {"prior_tool_scopes": ("web", "connector")},
])
def test_a_photo_with_other_input_keeps_the_separate_decision(change):
    assert not photo_first(replace(SENT, **change), [PHOTO])


def test_other_files_and_our_own_question_keep_the_separate_decision():
    table = ChatAttachment("/tmp/tabelle.xlsx", "tabelle.xlsx", "application/vnd.ms-excel")
    assert not photo_first(SENT, [PHOTO, table])
    assert not photo_first(SENT, [])
    assert not photo_first(SENT, [PHOTO], answers_our_question=True)


def test_reply_to_open_research_needs_no_earlier_web_scope():
    evidence = replace(FOLLOW_UP, prior_tool_scopes=("connector",))
    assert main_model_decides(evidence, Disposition.CONTINUE, new_research_reply=True) is True


@pytest.mark.parametrize("fulfilled", [True, False], ids=["finished", "unfinished"])
def test_unfinished_first_question_keeps_the_decision_and_its_pages(tmp_path, monkeypatch, fulfilled):
    """Restoring an unfinished question's tools must not drop the pages it already read.

    The main model makes the decision itself, so no separate model call comes before it.
    """
    from nullion import chat_operator
    from nullion.config import load_settings
    from nullion.connections import workspace_id_for_principal
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy

    monkeypatch.setenv("NULLION_CHECKPOINT_PATH", str(tmp_path / "runtime.db"))  # Scope decisions are saved there.
    conversation, page = "telegram:100001", "https://museum.test/show"
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    settings = load_settings(env={"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "100001", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    registry = ToolRegistry()
    for name in ("web_search", "browser_read_pages"):
        registry.register(ToolSpec(name, "Public read fixture", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
                                   capability_tags=("web",), input_schema={"type": "object"}),
                          lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {}))
    runtime.active_tool_registry = registry

    class Model:
        scope_calls = 0

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            answer = "{}"
            if is_tool_scope_request(kwargs):
                self.scope_calls += 1
                answer = ('{"evidence_policy":"mixed","web_action":"live_research",'
                          '"requested_tool_names":["web_search","browser_read_pages"],"confidence":1}')
            return {"content": [{"type": "text", "text": answer}]}

    class Orchestrator:
        model_client = Model()
        registry = None

        def run_turn(self, **kwargs):
            self.registry = kwargs["tool_registry"]
            return SimpleNamespace(suspended_for_approval=False, approval_id=None, tool_results=[], final_text="Listo.",
                                   artifacts=[], thinking_text="", reached_iteration_limit=False)

    parent = runtime.process_conversation_message(
        conversation_id=conversation, chat_id="100001", user_message="この展示はいつまで？", turn_id="parent").turn
    runtime.store.add_conversation_event({
        "event_type": "conversation.chat_turn", "conversation_id": conversation, "turn_id": parent.turn_id,
        "workspace_id": workspace_id_for_principal(conversation), "created_at": datetime.now(UTC).isoformat(),
        "user_message": parent.user_message, "assistant_reply": "31日までです。", "response_fulfilled": fulfilled,
        "tool_results": [{"invocation_id": "parent-read", "tool_name": "browser_read_pages", "status": "completed",
            "output": {"result_kind": "browser_page_collection",
                       "pages": [{"status": "completed", "read_kind": "text", "page_url": page}],
                       "documents": [{"url": page, "text": "The show closes on the 31st."}]}}],
    })
    orchestrator = Orchestrator()
    chat_operator._render_chat_turn(
        runtime, message="/chat ¿Y la otra sala?", chat_id="100001", settings=settings,
        model_client=orchestrator.model_client, agent_orchestrator=orchestrator, append_activity_trace=False,
        turn_dispatch_decision=TurnDispatchDecision(TurnDispatchPolicy.WAIT_FOR_ACTIVE, (parent.turn_id,),
                                                    Disposition.REVISE, "model_structured_revision"))

    evidence = getattr(orchestrator.registry, "turn_continuation_evidence", None)
    assert orchestrator.model_client.scope_calls == 0
    assert evidence is not None and evidence.retained_read_context["evidence_policy"] == "undecided"
    offered = {tool["name"] for tool in orchestrator.registry.list_tool_definitions()}
    assert "request_tool_scope" in offered and ("browser_read_pages" in offered) is not fulfilled
    assert [row.output["documents"][0]["url"] for row in evidence.tool_results] == [page]


@pytest.mark.parametrize("name, inner, public", [
    ("browser_read_pages", None, True),
    ("inspect_retained_evidence", None, False),  # It may show a saved mail again.
    ("code_mode", None, False),  # The saved row no longer names the tools inside.
    ("code_mode", ["browser_read_pages"], True),
    ("code_mode", ["browser_read_pages", "email_search"], False),
])
def test_only_reads_known_to_be_public_pages_count_as_public(name, inner, public):
    from nullion.chat_operator import _is_public_web_read
    from nullion.tools import ToolResult

    receipt = {"version": 1, "invocation_id": "r", "parent_tool": name, "read_only": True, "tool_names": inner}
    result = ToolResult("r", name, "completed", {},
                        response_requirements={"_native_completed_reads": receipt} if inner else None)

    assert _is_public_web_read(result) is public


@pytest.mark.parametrize("arguments, policy", [
    ({"capabilities": ["browser"], "tool_names": ["browser_read_pages"],
      "initial_public_pages": ["https://example.test/new"]}, "fresh"),
    # Only the capability is required, so a plan can name its pages without a tool.
    ({"capabilities": ["browser"], "initial_public_pages": ["https://example.test/new"]}, "fresh"),
    ({"capabilities": ["browser"]}, "mixed"),
    # Something other than reading may need the earlier facts, and so may a plan that says so.
    ({"capabilities": ["browser"], "tool_names": ["browser_click"]}, "mixed"),
    ({"capabilities": ["scheduler_mutate"], "tool_names": ["create_cron"]}, "mixed"),
    ({"capabilities": ["browser"], "tool_names": ["browser_read_pages"], "evidence_policy": "mixed"}, "mixed"),
])
def test_a_plan_for_new_pages_replaces_the_earlier_ones_also_in_a_retry(arguments, policy):
    from nullion.chat_operator import _scoped_registry_from_completed_scope_results
    from nullion.tools import ToolInvocation, ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_context_policy import earlier_web_answer_registry

    registry = ToolRegistry()
    for name, tag, effect in (("browser_read_pages", "web", ToolSideEffectClass.READ),
                              ("browser_click", "web", ToolSideEffectClass.WRITE),
                              ("create_cron", "scheduler_mutate", ToolSideEffectClass.WRITE)):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 3, capability_tags=(tag,),
                                   input_schema={"type": "object"}), lambda _: None)
    started = earlier_web_answer_registry(registry, FOLLOW_UP)
    assert started.turn_tool_scope_decision.evidence_policy == "mixed"
    result, planned = started.apply_scope_request(ToolInvocation("plan", "request_tool_scope", "web:a", arguments))
    assert result.status == "completed", result
    assert planned.turn_tool_scope_decision.evidence_policy == policy
    retried = _scoped_registry_from_completed_scope_results(planned, evidence=FOLLOW_UP, tool_results=[result])
    assert retried.turn_tool_scope_decision.evidence_policy == policy


def _asked(turn, status, *, fulfilled, identity="hours", required=True):
    return {"turn_id": turn, "response_fulfilled": fulfilled, "tool_results": [{"tool_name": "request_tool_scope",
        "status": "completed", "output": {"request_outcomes": {"version": 1, "outcomes": [
            {"id": identity, "kind": "fact", "description": "Öffnungszeiten", "required": required, "status": status}]}}}]}


@pytest.mark.parametrize("later, left", [
    ([], ["hours"]),
    # Another question was answered in between. The plan only took the open part along.
    ([_asked("b", "pending", fulfilled=True, required=False)], ["hours"]),
    ([_asked("b", "verified", fulfilled=True, identity="price")], ["hours"]),
    ([_asked("b", "verified", fulfilled=True)], []),
])
def test_an_open_part_is_remembered_until_a_later_answer_proves_it(later, left):
    from nullion.request_lineage import _earlier_open_parts

    events = [_asked("a", "pending", fulfilled=False), *later]
    assert [row["id"] for row in _earlier_open_parts(events, known=set())] == left
    # It is not listed twice when the direct parent already hands it over as required.
    assert _earlier_open_parts(events, known={"hours"}) == []


def _finished_scope(parts, quote_chars=20):
    from types import SimpleNamespace as Row

    from nullion.tools import ToolResult

    outcomes = {f"part-{index}": {"kind": "fact", "description": f"Teil {index} " + "ü" * 60, "required": True,
        "status": "pending" if index == parts - 1 else "verified",
        "itemized": {"minimum": 1, "fields": [{"id": f"f{n}", "label": "Preis"} for n in range(6)]},
        "evidence": [{"receipt": "r", "json_pointer": "/content/0", "value": "privat " + "x" * quote_chars}]}
        for index in range(parts)}
    scope = ToolResult("scope", "request_tool_scope", "completed", {"capabilities": ["web"], "request_outcomes": {
        "version": 1, "satisfied": False, "outcomes": [{"id": key, **row, "status": "pending"} for key, row in outcomes.items()]}})
    return [scope], Row(outcomes=outcomes)


def test_the_final_state_changes_no_earlier_binding_and_repeats_no_evidence():
    from nullion.request_outcomes import model_scope_view, project_inline_terminal_scope
    from nullion.workflow_reasoning import outcome_binding

    results, checkpoint = _finished_scope(3)
    saved = project_inline_terminal_scope(results, checkpoint)
    assert outcome_binding("a", {}, "b", results, ()) == outcome_binding("a", {}, "b", saved, ())
    state = saved[0].output["terminal_request_outcomes"]
    assert [row["status"] for row in state["outcomes"]] == ["verified", "verified", "pending"]
    assert "privat" not in str(state)
    assert "terminal_request_outcomes" not in model_scope_view(saved[0].output)


@pytest.mark.parametrize("parts, quote", [(4, 6000), (32, 900)])
def test_a_long_plan_still_hands_its_open_part_on(parts, quote):
    from nullion.chat_operator import _compact_tool_output_for_context
    from nullion.request_lineage import _earlier_open_parts
    from nullion.request_outcomes import project_inline_terminal_scope, unfinished_event_outcomes

    results, checkpoint = _finished_scope(parts, quote)
    output = project_inline_terminal_scope(results, checkpoint)[0].output
    stored = _compact_tool_output_for_context("request_tool_scope", output)
    assert "request_outcomes" not in stored and "privat" not in str(stored)
    event = {"turn_id": "a", "response_fulfilled": False,
             "tool_results": [{"tool_name": "request_tool_scope", "status": "completed", "output": stored}]}
    last = f"part-{parts - 1}"
    assert [row["id"] for row in unfinished_event_outcomes(event)] == [last]
    assert [row["id"] for row in _earlier_open_parts([event], known=set())] == [last]


LINKED = {"web": FOLLOW_UP, "account": replace(FOLLOW_UP, prior_tool_scopes=("connector",)),
          "both": replace(FOLLOW_UP, prior_tool_scopes=("web", "connector")), "first": TurnToolEvidence()}


class CountingModel:
    calls = 0

    def create(self, **kwargs):
        self.calls += 1
        return {"content": [{"type": "text", "text": "{}"}]}


def _start(evidence, message="これはどう？"):
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_context_policy import turn_tool_registry_for_evidence

    registry, model = ToolRegistry(), CountingModel()
    for name, tags, effect in (
            ("browser_read_pages", ("web",), ToolSideEffectClass.READ),
            ("email_search", ("connector", "account_read"), ToolSideEffectClass.READ),
            ("email_send", ("connector", "account_write"), ToolSideEffectClass.ACCOUNT_WRITE)):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, effect is not ToolSideEffectClass.READ, 3,
                                   capability_tags=tags, input_schema={"type": "object"}), lambda _: None)
    return model, turn_tool_registry_for_evidence(registry, evidence=evidence, model_client=model,
                                                  user_message=message, skip_tool_scope_decision=False)


@pytest.mark.parametrize("change", [
    {}, {"has_url_target": True}, {"has_attachments": True}, {"numbered_option_selected": True},
    {"requested_extensions": ("pdf",)}, {"has_email_address_target": True},
    {"existing_named_artifact_extensions": ("xlsx",)},
])
@pytest.mark.parametrize("kind", LINKED)
def test_the_main_model_starts_without_a_separate_scope_call(kind, change):
    model, scoped = _start(replace(LINKED[kind], **change))
    assert model.calls == 0
    assert scoped.can_invoke_tool("request_tool_scope")
    assert scoped.turn_tool_scope_decision.valid is False


@pytest.mark.parametrize("change", [{"requested_extensions": ("csv", "pdf")},
    {"requested_extensions": ("pdf",), "has_attachments": True}, {"requested_extensions": ("pdf",), "has_url_target": True}])
def test_formats_named_beside_a_source_are_still_settled_first(tmp_path, monkeypatch, change):
    monkeypatch.setenv("NULLION_CHECKPOINT_PATH", str(tmp_path / "runtime.db"))  # Scope decisions are saved there.
    assert _start(TurnToolEvidence(**change))[0].calls >= 1


@pytest.mark.parametrize("message", ["What did ana@example.test ask?", "¿Quién es ana@example.test?", "ana@example.test は誰？"])
def test_an_address_alone_plans_no_mail(message):
    _, scoped = _start(TurnToolEvidence(has_email_address_target=True, current_user_message=message), message)
    assert not scoped.can_invoke_tool("email_send") and not scoped.can_invoke_tool("email_search")
    assert scoped.turn_tool_scope_decision.required_tool_names == ()

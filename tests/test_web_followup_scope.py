"""Which follow-ups need a separate scope decision before the main model starts."""
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply
from nullion.chat_operator import _web_followup_scope_belongs_to_main_model as main_model_decides
from nullion.conversation_runtime import ConversationTurnDisposition as Disposition
from nullion.turn_context_policy import TurnToolEvidence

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


def test_reply_to_open_research_needs_no_earlier_web_scope():
    evidence = replace(FOLLOW_UP, prior_tool_scopes=("connector",))
    assert main_model_decides(evidence, Disposition.CONTINUE, new_research_reply=True) is True


@pytest.mark.parametrize("fulfilled, scope_calls, policy", [(True, 0, "undecided"), (False, 1, "mixed")],
                         ids=["finished", "unfinished"])
def test_unfinished_first_question_keeps_the_decision_and_its_pages(tmp_path, monkeypatch, fulfilled, scope_calls, policy):
    """Restoring an unfinished question's tools must not drop the pages it already read."""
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
    assert orchestrator.model_client.scope_calls == scope_calls
    assert evidence is not None and evidence.retained_read_context["evidence_policy"] == policy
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

"""The main model selects its tools itself. No separate model call guesses them before it starts."""
from datetime import UTC, datetime
from types import SimpleNamespace

from hypothesis import given, settings, strategies as st
import pytest

from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply
from nullion.conversation_runtime import ConversationTurnDisposition as Disposition

CONVERSATION = "telegram:100001"
MAIL = {"invocation_id": "parent-mail", "tool_name": "email_search", "status": "completed",
        "output": {"messages": [{"id": "m1", "subject": "Termin", "from": "a@example.test"}]}}
REMINDERS = {"invocation_id": "parent-list", "tool_name": "list_reminders", "status": "completed",
             "output": {"reminders": [{"id": "r1", "text": "green"}, {"id": "r2", "text": "blue"}]}}
QUESTION = "Which one should go?\n1. the blue one\n2. the green one\n3. none"


@pytest.fixture
def chat(tmp_path, monkeypatch):
    from nullion import chat_operator
    from nullion.config import load_settings
    from nullion.connections import workspace_id_for_principal
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy

    monkeypatch.setenv("NULLION_CHECKPOINT_PATH", str(tmp_path / "runtime.db"))
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    settings = load_settings(env={"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "100001", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    ran, registry = [], ToolRegistry()
    read, write = ToolSideEffectClass.READ, ToolSideEffectClass.WRITE
    for name, tags, effect in (
            ("web_search", ("web",), read), ("browser_read_pages", ("web",), read),
            ("email_search", ("connector", "account_read"), read), ("list_reminders", ("scheduler", "scheduler_read"), read),
            ("delete_reminder", ("scheduler", "scheduler_mutate"), write),
            ("加工", ("web",), write), ("一覧", ("web",), read)):
        def handler(invocation):
            ran.append(invocation.tool_name)
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {})
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 3, capability_tags=tags,
                                   input_schema={"type": "object"}), handler)
    runtime.active_tool_registry = registry

    class Model:
        scope_calls = calls = 0

        def create(self, **kwargs):
            self.calls += 1
            if is_tool_scope_request(kwargs):
                self.scope_calls += 1
            return workflow_provider_reply(kwargs, completion=True) or {"content": [{"type": "text", "text": "{}"}]}

    class Orchestrator:
        model_client = Model()
        turn = None

        def review_turn_result(self, *, result, **_):
            return result

        def run_turn(self, **kwargs):
            self.turn = kwargs
            return SimpleNamespace(suspended_for_approval=False, approval_id=None, tool_results=[], final_text="OK.",
                                   artifacts=[], thinking_text="", reached_iteration_limit=False)

    def send(message, *, parent=None, disposition=Disposition.CONTINUE, attachments=None, **options):
        decision = None
        if parent is not None:
            earlier = runtime.process_conversation_message(
                conversation_id=CONVERSATION, chat_id="100001", user_message="Aufgabe", turn_id="parent").turn
            runtime.store.add_conversation_event({
                "event_type": "conversation.chat_turn", "conversation_id": CONVERSATION, "turn_id": earlier.turn_id,
                "workspace_id": workspace_id_for_principal(CONVERSATION), "created_at": datetime.now(UTC).isoformat(),
                "user_message": earlier.user_message, "response_fulfilled": True, "assistant_reply": "OK.", **parent})
            decision = TurnDispatchDecision(TurnDispatchPolicy.WAIT_FOR_ACTIVE, (earlier.turn_id,), disposition, "model")
        orchestrator = Orchestrator()
        orchestrator.model_client = Model()
        chat_operator._render_chat_turn(
            runtime, message=f"/chat {message}", chat_id="100001", settings=settings, attachments=attachments,
            model_client=orchestrator.model_client, agent_orchestrator=orchestrator, append_activity_trace=False,
            turn_dispatch_decision=decision, **options)
        return SimpleNamespace(scope_calls=orchestrator.model_client.scope_calls,
                               model_calls=orchestrator.model_client.calls, ran=ran, turn=orchestrator.turn,
                               registry=orchestrator.turn["tool_registry"],
                               context=str(orchestrator.turn["conversation_history"]))
    return send


def _pending(tools=("delete_reminder",)):
    return {"assistant_reply": QUESTION, "response_fulfilled": False, "tool_results": [REMINDERS],
            "pending_request": {"original_request": "Lösche die Erinnerung", "tool_names": list(tools)}}


def _policy(result):
    evidence = getattr(result.registry, "turn_continuation_evidence", None)
    return evidence and evidence.retained_read_context.get("evidence_policy")


@pytest.mark.parametrize("answer", ["The green one.", "La verde.", "緑のほう。", "2",
                                    "Neither.", "Ninguna, déjalo.", "いいえ、やめて。", "3"])
def test_an_answer_to_our_question_goes_straight_to_the_main_model(chat, answer):
    result = chat(answer, parent=_pending())
    assert result.scope_calls == 0
    # It sees the waiting request and can still ask for its tool. Code runs and opens nothing by itself.
    assert "Selected pending request" in result.context and "delete_reminder" in result.context
    assert result.ran == []
    assert result.registry.can_invoke_tool("request_tool_scope")
    assert not result.registry.can_invoke_tool("delete_reminder")
    assert _policy(result) == "undecided"


@pytest.mark.parametrize("answer", ["Neither.", "No, déjalo.", "いいえ、やめて。"])
def test_a_typed_answer_opens_only_waiting_tools_that_read(chat, answer):
    result = chat(answer, parent=_pending(("一覧", "加工")))
    assert result.registry.can_invoke_tool("一覧") and not result.registry.can_invoke_tool("加工")


@pytest.mark.parametrize("message", ["And who wrote that?", "¿Y quién lo escribió?", "誰が書いたの？"])
@pytest.mark.parametrize("disposition", [Disposition.CONTINUE, Disposition.REVISE, Disposition.BACKGROUND_FOLLOW_UP])
def test_a_follow_up_to_account_results_keeps_them_for_the_main_model(chat, message, disposition):
    result = chat(message, parent={"tool_results": [MAIL]}, disposition=disposition)
    assert result.scope_calls == 0
    assert _policy(result) == "undecided"
    assert result.turn["tool_flow_context"]["related_observation_scope_deferred"] is True


@pytest.mark.parametrize("message", ["Summarize https://example.test/a", "Resume https://example.test/a",
                                     "https://example.test/a を要約して"])
def test_a_link_goes_straight_to_the_main_model(chat, message):
    result = chat(message)
    assert result.scope_calls == 0
    assert result.registry.can_invoke_tool("browser_read_pages")


@pytest.mark.parametrize("name, kind", [("foto.png", "image/png"), ("tabelle.csv", "text/csv")])
def test_a_photo_or_file_goes_straight_to_the_main_model(chat, tmp_path, name, kind):
    path = tmp_path / name
    path.write_bytes(b"\x89PNG\r\n\x1a\n" if name.endswith("png") else b"a,b\n1,2\n")
    result = chat("¿Qué es esto?", attachments=[{"path": str(path), "name": name, "media_type": kind}])
    assert result.scope_calls == 0


def test_a_link_beside_earlier_results_keeps_both_available(chat):
    result = chat("¿Coincide con https://example.test/b?", parent={"tool_results": [MAIL]})
    assert result.scope_calls == 0
    assert _policy(result) == "undecided"


def test_a_quoted_job_report_goes_straight_to_the_main_model(chat, monkeypatch):
    from nullion import chat_operator

    monkeypatch.setattr(chat_operator, "_scheduled_task_name_from_reply_context", lambda _: "Morgenbericht")
    result = chat("¿Qué significa esto?", reply_context={"reply_to_text": "Morgenbericht: 3 neue", "reply_to_from_bot": True})
    assert result.scope_calls == 0
    assert "Morgenbericht" in str(result.turn)
    assert result.ran == []


@pytest.mark.parametrize("message", ["Any news in {}?", "¿Hay novedades en {}?", "{} を送って", "Send me {}"])
def test_a_named_existing_file_goes_straight_to_the_main_model(chat, tmp_path, monkeypatch, message):
    from nullion import chat_operator

    (tmp_path / "zahlen-2026.html").write_text("<p>12</p>", encoding="utf-8")
    monkeypatch.setattr(chat_operator, "_artifact_roots_for_delivery", lambda *_: (tmp_path,))
    result = chat(message.format("zahlen-2026.html"))
    # Finding the file decides nothing: no small model call sorts the request before the answer.
    assert result.model_calls == 0 and result.ran == []
    assert result.turn is not None


@settings(max_examples=40, deadline=None)
@given(asked=st.booleans(), extension=st.sampled_from([".pdf", ".xlsx", ".html"]), known=st.booleans(), made=st.booleans())
def test_only_an_existing_file_the_main_model_selected_is_mailed_without_a_new_one(asked, extension, known, made):
    from nullion.agent_turn.artifacts import _email_attachment_artifact_guard_for_paths
    from nullion.tools import ToolInvocation
    from nullion.turn_context_policy import TurnToolEvidence, TurnToolScopeDecision

    path = f"/tmp/made-up/report{extension}"
    decision = TurnToolScopeDecision(valid=True, source_artifact_delivery_requested=asked,
        # A format that a selected tool makes in this turn is not a source format.
        source_artifact_extensions=(".csv",) if made else (".csv", extension))
    registry = SimpleNamespace(turn_tool_scope_decision=decision, _evidence=TurnToolEvidence(
        existing_named_artifact_paths=(path,) if known else ()))
    refused = _email_attachment_artifact_guard_for_paths(
        {"tool_registry": registry, "tool_results": [],
         "completion_requirement_contract_cache": {"requested_artifact_extensions": [extension]}},
        invocation=ToolInvocation("send", "email_send", "p", {}), attachment_paths=[path], artifacts=[])
    assert (refused is None) == (asked and known and not made)

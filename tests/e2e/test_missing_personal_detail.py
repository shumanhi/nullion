"""A missing detail of the user's own life is looked up before it is asked for. One rule, no topic known to the code."""
from datetime import UTC, datetime
import json

import pytest

from nullion.turn_context_policy import TurnToolEvidence, turn_tool_registry_for_evidence
from tests.e2e.test_memory_and_document_recall_contract import ScriptedProvider, pytestmark, response, setup, tool  # noqa: F401
from tests.workflow_provider_protocol import workflow_provider_reply

OLD = "The kayak course is in Bergen on December 29"
QUESTIONS = ["What's the weather at my kayak course?", "¿Cuándo llega mi batidora?", "Wann ist mein Zahnarzttermin?",
             "退款到了吗？", "What is Ana's address?", "متى يتجدد اشتراكي؟"]


@pytest.fixture
def ask(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.conversation_history_tools import with_conversation_history_tool
    from nullion.memory import UserMemoryEntry, UserMemoryKind

    runtime, registry = setup(tmp_path, monkeypatch)
    saved = datetime(2026, 12, 1, 10, tzinfo=UTC)
    runtime.store.add_user_memory_entry(UserMemoryEntry(
        entry_id="kayak", owner="workspace:workspace_admin", kind=UserMemoryKind.FACT, key="kayak_course", value=OLD,
        source="app_edit", created_at=saved, updated_at=saved))

    def scoped_registry(question, private=True, workspace="workspace_admin", tools=()):
        from nullion.tools import ToolRegistry

        base = registry if not tools else ToolRegistry()
        for spec, handler in tools:
            base.register(spec, handler)
        return turn_tool_registry_for_evidence(
            with_conversation_history_tool(base, runtime=runtime, conversation_id="web:now", personal_data_allowed=private,
                                           workspace_id=workspace),
            evidence=TurnToolEvidence(saved_history_available=True, current_user_message=question),
            model_client=None, user_message=question,
            skip_tool_scope_decision=True)

    def run(question, model, private=True, **chat):
        scoped = scoped_registry(question, private, **chat)
        return AgentOrchestrator(model_client=model).run_turn(
            conversation_id="web:now", principal_id="operator", user_message=question, conversation_history=[],
            tool_registry=scoped, policy_store=runtime.store, approval_store=runtime.store)

    run.registry, run.store = scoped_registry, runtime.store
    return run


class Asker(ScriptedProvider):
    """Asks at once. When sent back it searches memory if told to, then answers or asks again."""

    def __init__(self, asks_for, query=None):
        self.asks_for, self.query, self.requests = asks_for, query, []

    def create(self, **kwargs):
        reply = workflow_provider_reply(kwargs, completion=True)
        if reply is not None:
            return reply
        if auxiliary := self.auxiliary(kwargs):
            return auxiliary
        self.requests.append(kwargs)
        seen, names = json.dumps(kwargs["messages"], ensure_ascii=False, default=str), {row["name"] for row in kwargs["tools"]}
        menu = tool("PresentUserChoices", {"question": "日付は？", "options": ["今日", "明日"]} | (
            {"asks_for": self.asks_for} if self.asks_for else {}))
        if "was not shown yet" not in seen or self.query is None:
            return menu
        if OLD in seen:
            return response("It is in Bergen. I found it in your memory.")
        if "memory_search" not in names:
            return tool("request_tool_scope", {"tool_names": ["memory_search"], "required_tool_names": ["memory_search"]})
        if len(self.requests) > 4:
            return menu
        return tool("memory_search", {"query": self.query})


@pytest.mark.parametrize("question", QUESTIONS)
def test_a_missing_personal_detail_is_looked_up_first(ask, question):
    model = Asker("personal_detail", "kayak course")
    result = ask(question, model)
    assert "Bergen" in result.final_text
    assert [row.tool_name for row in result.tool_results if row.status == "completed"][-1] == "memory_search"


@pytest.mark.parametrize("query", [None, "zzqx"])
def test_the_question_is_asked_when_the_detail_is_nowhere(ask, query):
    model = Asker("personal_detail", query)
    result = ask(QUESTIONS[0], model)
    assert "日付は？" in result.final_text and "1. 今日" in result.final_text
    assert sum("was not shown yet" in json.dumps(row["messages"][-1], default=str) for row in model.requests) == 1


SHARED, MEMBER = {"private": False}, {"workspace": "workspace_guest"}


@pytest.mark.parametrize("asks_for,chat", [
    ("choice", {}), ("permission", {}), (None, {}), ("personal_detail", SHARED), ("personal_detail", MEMBER)])
def test_other_questions_and_other_peoples_chats_are_never_sent_to_look(ask, asks_for, chat):
    model = Asker(asks_for, "kayak course")
    assert "日付は？" in ask(QUESTIONS[0], model, **chat).final_text
    assert len(model.requests) == 1


GUIDE = "For a fact of the user's own life"


@pytest.mark.parametrize("chat,guided", [({}, True), (SHARED, False), (MEMBER, False)])
def test_only_the_owners_private_chat_is_told_where_facts_are_kept(ask, chat, guided):
    model = Asker("choice")
    ask(QUESTIONS[0], model, **chat)
    first = model.requests[0]
    scope = next(tool for tool in first["tools"] if tool["name"] == "request_tool_scope")
    assert (GUIDE in scope["description"]) is guided and GUIDE not in str(first.get("system"))
    assert (GUIDE in ask.registry(QUESTIONS[0], **chat).get_spec("request_tool_scope").description) is guided


@pytest.mark.parametrize("chat,told", [({}, True), (SHARED, False), (MEMBER, False)])
def test_the_rules_for_the_answer_come_only_with_a_picked_source(ask, chat, told):
    from nullion.personal_sources import source_guide
    from nullion.tools import ToolInvocation

    def message(name):
        scope = {"capabilities": [], "tool_names": [name], "required_tool_names": []}
        return ask.registry(QUESTIONS[0], **chat).apply_scope_request(
            ToolInvocation("s", "request_tool_scope", "operator", scope))[0].output["message"]

    assert ("answer for each instead of asking which" in message("memory_search")) is told
    assert "answer for each" not in message("file_read")
    # Every request of the owner pays for this line.
    assert len(source_guide(("memory_search", "calendar_list", "email_search", "own_page_read"))) < 300
    assert "source_user_requested" in source_guide(("memory_search", "email_search"))
    assert "source_user_requested" not in source_guide(("memory_search",))


def _mail(status):
    from nullion.tools import ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    spec = ToolSpec(name="email_search", description="Search mail", risk_level=ToolRiskLevel.LOW,
                    side_effect_class=ToolSideEffectClass.READ, requires_approval=False, timeout_seconds=5,
                    input_schema={"type": "object", "properties": {"query": {"type": "string"}}},
                    capability_tags=("connector", "account_read"))
    return spec, lambda call: ToolResult(call.invocation_id, call.tool_name, status, {"results": []}, None if status == "completed" else "Not connected")


def test_only_unread_sources_of_this_chat_are_named(ask):
    from types import SimpleNamespace
    from nullion.personal_sources import look_first_message

    registry = ask.registry(QUESTIONS[0], tools=(_mail("completed"),))
    question = {"asks_for": "personal_detail"}
    text = look_first_message(question, [], registry)["content"][0]["text"]
    assert "- email_search:" in text and "- memory_search:" in text and "- calendar_list:" not in text
    read = [SimpleNamespace(tool_name=name, status="failed", output={}) for name in ("email_search", "memory_search")]
    assert "chat_history_search" not in text
    assert look_first_message(question, read, registry) is None


def test_an_answer_after_empty_places_is_sent_back_once_to_the_unread_ones(ask):
    class GivesUp(Asker):
        def create(self, **kwargs):
            reply = workflow_provider_reply(kwargs, completion=True) or self.auxiliary(kwargs)
            if reply is not None:
                return reply
            self.requests.append(kwargs)
            names = {row["name"] for row in kwargs["tools"]}
            if len(self.requests) == 1:
                return tool("request_tool_scope", {"tool_names": ["memory_search"], "required_tool_names": []})
            if len(self.requests) == 2:
                assert "memory_search" in names
                return tool("memory_search", {"query": "zzqx"})
            return response("I could not find it.")

    model = GivesUp("choice")
    result = ask(QUESTIONS[4], model, tools=(_mail("completed"),))
    assert result.final_text == "I could not find it." and len(model.requests) == 4
    text = str(model.requests[3]["messages"][-1])
    assert "- email_search:" in text and "- memory_search:" not in text


@pytest.mark.parametrize("status,sent_back", [("completed", False), ("failed", True)])
def test_an_answer_from_another_tool_is_not_sent_back(ask, status, sent_back):
    from types import SimpleNamespace
    from nullion.personal_sources import look_first_message

    rows = [SimpleNamespace(tool_name="request_tool_scope", status="completed", output={}),
            SimpleNamespace(tool_name="memory_search", status="completed", output={"matches": []}),
            SimpleNamespace(tool_name="weather_forecast", status=status, output={})]
    assert (look_first_message(None, rows, ask.registry("ボストンでは何を着る？", tools=(_mail("completed"),))) is not None) is sent_back


def test_an_unrelated_saved_fact_does_not_end_the_search(ask):
    from types import SimpleNamespace
    from nullion.personal_sources import look_first_message

    registry = ask.registry(QUESTIONS[4], tools=(_mail("completed"),))
    memory = SimpleNamespace(tool_name="memory_search", status="completed", output={"matches": [{"value": "別の予定"}]})
    days = SimpleNamespace(tool_name="calendar_list", status="completed", output={"results": []})
    text = look_first_message(None, [memory, days], registry)["content"][0]["text"]
    assert "- email_search:" in text and text.index("send your reply again") < text.index("- email_search:")
    assert look_first_message(None, [days, memory], registry) is None
    # A search of old chats that the model started itself counts only if it found something.
    for matches, sent_back in (([], True), ([{"text": "別の話"}], False)):
        old = SimpleNamespace(tool_name="chat_history_search", status="completed", output={"matches": matches})
        assert (look_first_message(None, [days, old], registry) is not None) is sent_back


@pytest.mark.parametrize("asks_for", ["choice", "permission", None])
def test_a_question_after_an_empty_source_goes_to_the_unread_ones_whatever_kind_it_is(ask, asks_for):
    from types import SimpleNamespace
    from nullion.personal_sources import look_first_message

    registry = ask.registry(QUESTIONS[4], tools=(_mail("completed"),))
    empty = SimpleNamespace(tool_name="memory_search", status="completed", output={"matches": []})
    forecast = SimpleNamespace(tool_name="weather_forecast", status="completed", output={"days": [1]})
    assert "- email_search:" in look_first_message({"asks_for": asks_for}, [empty], registry)["content"][0]["text"]
    assert look_first_message({"asks_for": asks_for}, [], registry) is None
    assert look_first_message({"asks_for": asks_for}, [empty, forecast], registry) is None


def test_a_scheduled_job_is_not_told_where_facts_are_kept(ask):
    from types import SimpleNamespace
    from nullion.personal_sources import look_first_message, owner_private_chat

    chat = ask.registry(QUESTIONS[0])
    job = SimpleNamespace(scheduled_task_execution_registry=True, _delegate=chat)
    assert owner_private_chat(chat) and not owner_private_chat(job)
    assert look_first_message({"asks_for": "personal_detail"}, [], job) is None
    inner = chat
    while getattr(inner, "_delegate", None) is not None:
        inner = inner._delegate
    inner.scheduled_task_execution_registry = True
    assert GUIDE not in chat.get_spec("request_tool_scope").description


def test_a_failed_mailbox_does_not_spoil_an_answer_from_an_old_chat(ask, monkeypatch):
    from datetime import UTC, datetime
    from nullion import connections
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, PolicyMode

    ask.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id="mail", principal_id="global:operator", kind=BoundaryKind.ACCOUNT_ACCESS, mode=PolicyMode.ALLOW,
        selector="email:*", created_by="operator", created_at=datetime.now(UTC)))
    monkeypatch.setattr(connections, "load_connection_registry", lambda **_: connections.ConnectionRegistry(connections=[
        connections.ProviderConnection(connection_id="c1", workspace_id="workspace_admin", display_name="Mail",
                                       provider_id="custom_connector_provider")]))

    class Finder(Asker):
        def create(self, **kwargs):
            reply = workflow_provider_reply(kwargs, completion=True) or self.auxiliary(kwargs)
            if reply is not None:
                return reply
            self.requests.append(kwargs)
            step = len(self.requests)
            if step == 1:
                return tool("request_tool_scope", {
                    "capabilities": ["connector", "conversation_history"], "tool_names": ["email_search", "chat_history_search"],
                    "required_tool_names": [], "source_user_requested": True, "source_evidence": QUESTIONS[0]})
            if step == 2:
                return tool("email_search", {"query": "kayak"})
            if step == 3:
                return tool("chat_history_search", {"query": "kayak course"})
            return response("It is in Bergen. I found it in an earlier chat.")

    result = ask(QUESTIONS[0], Finder("choice"), tools=(_mail("failed"),))
    assert "email_search" in result.tool_results[0].output["available_tools"]
    assert [(row.tool_name, row.status) for row in result.tool_results][1:3] == [
        ("email_search", "failed"), ("chat_history_search", "completed")]
    assert result.final_text == "It is in Bergen. I found it in an earlier chat."




def test_an_answer_goes_back_when_nothing_was_done_with_what_the_sources_returned(ask):
    from types import SimpleNamespace
    from nullion.personal_sources import look_first_message

    registry = ask.registry("天気は？", tools=(_mail("completed"),))
    row = lambda name, **output: SimpleNamespace(tool_name=name, status="completed", output=output)
    plan = row("request_tool_scope", selected_tool_names=["memory_search", "weather_forecast"])
    other = row("memory_search", matches=[{"value": "about something else"}])
    text = look_first_message(None, [plan, other], registry)["content"][0]["text"]
    assert "- email_search:" in text and "- memory_search:" not in text
    assert look_first_message(None, [plan, other, row("weather_forecast")], registry) is None
    failed = SimpleNamespace(tool_name="weather_forecast", status="failed", output={})
    assert look_first_message(None, [plan, other, failed], registry) is None
    # The detail itself was the question, so its row can be the answer.
    assert look_first_message(None, [row("request_tool_scope", selected_tool_names=["memory_search"]), other], registry) is None
    assert look_first_message(None, [plan], registry) is None


@pytest.mark.parametrize("tools,private,told", [
    (["email_search"], True, True), (["email_search"], False, False), (["email_send"], True, False)])
def test_a_missing_quote_is_explained_only_for_reading_in_the_owners_private_chat(ask, tools, private, told, tmp_path, monkeypatch):
    from nullion import connections
    from nullion.tools import ToolInvocation, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    # Without a connected account the mail tools are not offered at all.
    monkeypatch.setattr(connections, "_CONNECTIONS_PATH", tmp_path / "connections.json")
    connections.save_connection_registry(connections.ConnectionRegistry(connections=[connections.ProviderConnection(
        connection_id="mail", workspace_id="workspace_admin", provider_id="fixture_connector_provider", display_name="Mail",
        provider_profile="https://mail.example.test", permission_mode="read")]))
    send = ToolSpec(name="email_send", description="Send mail", risk_level=ToolRiskLevel.HIGH,
                    side_effect_class=ToolSideEffectClass.WRITE, requires_approval=True, timeout_seconds=5,
                    capability_tags=("connector",))
    registry = ask.registry("結婚式の天気は？", private, tools=(
        _mail("completed"), (send, lambda call: ToolResult(call.invocation_id, call.tool_name, "completed", {}))))
    result, _ = registry.apply_scope_request(ToolInvocation("s", "request_tool_scope", "operator", {
        "capabilities": ["connector"], "tool_names": tools, "required_tool_names": tools}))
    assert result.output["connector_source_evidence_required"] is True
    assert ("send the same request again with source_user_requested=true" in result.output["message"]) is told
    assert "email_search" not in result.output["selected_tool_names"]
    if told:
        # With the field and the quote, as the line where tools are picked says, the source stays in the plan.
        result, _ = registry.apply_scope_request(ToolInvocation("t", "request_tool_scope", "operator", {
            "capabilities": ["connector"], "tool_names": tools, "required_tool_names": [],
            "source_user_requested": True, "source_evidence": "結婚式の天気は？"}))
        assert "email_search" in result.output["selected_tool_names"]

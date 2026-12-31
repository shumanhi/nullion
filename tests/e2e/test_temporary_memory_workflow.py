"""Temporary workspace context at the shared messaging and Web chat boundaries."""
from datetime import UTC, datetime, timedelta
import json

from fastapi.testclient import TestClient
import pytest

from tests.e2e.test_memory_and_document_recall_contract import ScriptedProvider, pytestmark, response, setup, tool
from tests.workflow_provider_protocol import workflow_provider_reply


@pytest.mark.parametrize(("kind", "statement", "query", "days"), [
    ("fact", "採用する資料は青い原稿です。今週はこの資料を使います。", "青い原稿", 7),
    ("environment_fact", "El proyecto de las próximas semanas se llama Lumbre.", "proyecto Lumbre", 30),
])
def test_messaging_captures_temporary_context_web_reuses_it(tmp_path, monkeypatch, kind, statement, query, days):
    from nullion import chat_operator, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import NullionSettings, TelegramSettings
    from nullion.memory import memory_entries_for_owner
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion import builder_background

    runtime, registry = setup(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "1")
    monkeypatch.setenv("NULLION_MEMORY_NO_TOOL_CAPTURE_ENABLED", "1")
    monkeypatch.setenv("NULLION_MEMORY_NO_TOOL_MIN_USER_CHARS", "16")
    pending = []
    monkeypatch.setattr(builder_background, "schedule_builder_background_task",
                        lambda label, worker, **_kwargs: not pending.append(worker))

    class Provider(ScriptedProvider):
        def create(self, **kwargs):
            messages = kwargs["messages"]
            if any("You extract reusable memory" in str(item.get("content")) for item in messages):
                return response(json.dumps({"entries": [{
                    "key": "work_context", "kind": kind, "content_type": "temporary_memory",
                    "applies_to": "later_requests",
                    "value": statement, "source_quote": statement, "confidence": 0.99,
                }]}))
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol:
                return protocol
            auxiliary = self.auxiliary(kwargs)
            if auxiliary:
                return auxiliary
            if statement in str(messages) and "Known user memory" in str(messages):
                return response(statement)
            return response("Understood.")

    settings = NullionSettings(telegram=TelegramSettings(
        bot_token="123456:abcdefghijklmnopqrstuv", operator_chat_id="2222", chat_enabled=True,
    ))
    model = Provider()
    reply = chat_operator.handle_chat_operator_message(
        runtime, statement, chat_id="2222", settings=settings, request_id="remember-temporary",
        model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model),
        append_activity_trace=False, allow_mini_agents=False,
    )
    assert "Understood." in reply
    for worker in pending[:]:
        worker()
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    owner = "workspace:workspace_admin"
    entries = memory_entries_for_owner(restarted.store, owner)
    assert len(entries) == 1 and entries[0].value == statement and entries[0].kind.value == kind
    assert entries[0].expires_at - entries[0].updated_at == timedelta(days=days)
    monkeypatch.setenv("NULLION_MEMORY_NO_TOOL_CAPTURE_ENABLED", "0")
    app = web_app.create_app(restarted, AgentOrchestrator(model_client=model), registry)
    with TestClient(app) as client:
        recalled = client.post("/api/chat", json={"text": query, "conversation_id": "web:temporary-context"})
        assert recalled.status_code == 200 and statement in recalled.json()["text"], recalled.text
        unrelated = client.post("/api/chat", json={"text": "bonjour", "conversation_id": "web:unrelated"})
        assert unrelated.status_code == 200 and statement not in unrelated.json()["text"], unrelated.text
        entry = memory_entries_for_owner(restarted.store, owner)[0]
        entry.expires_at = datetime.now(UTC) - timedelta(seconds=1)
        restarted.store.add_user_memory_entry(entry)
        restarted.checkpoint(force=True)
        after_expiry = client.post("/api/chat", json={"text": query, "conversation_id": "web:expired"})
        assert after_expiry.status_code == 200 and statement not in after_expiry.json()["text"], after_expiry.text


@pytest.mark.parametrize("relative", [False, True])
def test_a_calendar_question_leaves_nothing_in_memory(tmp_path, monkeypatch, relative):
    from nullion import tools, turn_context_policy, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approvals import create_permission_grant
    from nullion.connections import ConnectionRegistry, ProviderConnection, save_connection_registry
    from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL, BoundaryKind, BoundaryPolicyRule, PolicyMode
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_checkpoints import wait_runtime_checkpoints

    monkeypatch.setenv("HOME", str(tmp_path))
    runtime, registry = setup(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "1")
    monkeypatch.setenv("NULLION_MEMORY_NO_TOOL_CAPTURE_ENABLED", "0")
    monkeypatch.setenv("NULLION_FIXTURE_CALENDAR_TOKEN", "synthetic-token")
    connection = ProviderConnection("fixture", "workspace_admin", "example", "Example Calendar",
                                    credential_ref="NULLION_FIXTURE_CALENDAR_TOKEN")
    monkeypatch.setattr("nullion.connections._CONNECTIONS_PATH", tmp_path / "connections.json")
    save_connection_registry(ConnectionRegistry([connection]))
    tools.register_connector_plugin(registry)
    monkeypatch.setattr(turn_context_policy, "_active_connector_provider_context", lambda: [{
        "provider_id": "example", "display_name": "Example Calendar", "active_app_ids": ["google-calendar"],
        "structured_tools": ["calendar_list"],
    }])
    monkeypatch.setattr(tools, "_calendar_events_endpoint_for_provider", lambda *args, **kwargs: "https://fixture.invalid/events")
    starts = datetime.now(UTC).replace(microsecond=0) + timedelta(days=1)
    ends = starts + timedelta(hours=1)
    title = "Projektbesprechung Lumen"
    secret = "internal booking reference / private body"
    reads = []

    def network(invocation, **kwargs):
        reads.append(kwargs)
        return {"items": [{
            "id": "event-1", "summary": title, "status": "confirmed",
            "start": {"dateTime": starts.isoformat()}, "end": {"dateTime": ends.isoformat()},
            "description": secret, "location": "Raum Blau",
        }]}

    monkeypatch.setattr(tools, "_connector_json_request", network)
    runtime.store.add_permission_grant(create_permission_grant(
        approval_id="fixture", principal_id=OPERATOR_PERMISSION_PRINCIPAL, permission="tool:calendar_list",
        granted_by="fixture", granted_at=datetime.now(UTC)))
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        "fixture", OPERATOR_PERMISSION_PRINCIPAL, BoundaryKind.ACCOUNT_ACCESS, PolicyMode.ALLOW,
        "*", "fixture", datetime.now(UTC)))
    runtime.checkpoint()
    monkeypatch.setattr("nullion.preferences.time_presentation_context", lambda *a: {
        "timezone": "UTC", "time_format": "24h", "date_format": "YYYY-MM-DD"})
    original = "Lies bitte meinen Kalender für morgen."
    followup = "Wann ist die Projektbesprechung Lumen?"
    followups = []
    friday, source_checks = "Und am Freitag?", []

    class Provider(ScriptedProvider):
        def create(self, **kwargs):
            if {item["name"] for item in kwargs.get("tools", [])} == {"resolve_account_source_choice"}:
                source_checks.append(json.loads(kwargs["messages"][0]["content"][0]["text"]))
                return tool("resolve_account_source_choice", {"selected_read_tools": ["calendar_list"]})
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol:
                return protocol
            auxiliary = self.auxiliary(kwargs)
            if auxiliary:
                return auxiliary
            names = {item["name"] for item in kwargs.get("tools", [])}
            messages = str(kwargs["messages"])
            # A follow-up in another chat may show the first request as an earlier message. It is not asked again.
            if friday in messages:
                # A weaker model quotes the request of the other chat instead of the current message.
                if "calendar_list" not in names:
                    return tool("request_tool_scope", {
                        "capabilities": ["connector"], "source_user_requested": True, "source_evidence": original,
                        "tool_names": ["calendar_list"], "required_tool_names": ["calendar_list"],
                    })
                if len(reads) == 1:
                    return tool("calendar_list", {
                        "provider_id": "example", "start": (starts + timedelta(days=2)).isoformat(),
                        "end": (ends + timedelta(days=2)).isoformat(),
                    })
                return response(f"{title} in Raum Blau.")
            if followup in messages:
                followups.append(messages)
            elif original in messages:
                if "calendar_list" not in names:
                    return tool("request_tool_scope", {
                        "capabilities": ["connector"], "source_user_requested": True, "source_evidence": original,
                        "tool_names": ["calendar_list"], "required_tool_names": ["calendar_list"],
                    })
                if not reads:
                    if relative:
                        return tool("calendar_list", {"provider_id": "example", "window": "tomorrow"})
                    return tool("calendar_list", {
                        "provider_id": "example", "start": (starts - timedelta(hours=1)).isoformat(),
                        "end": (ends + timedelta(hours=1)).isoformat(),
                    })
                if relative:
                    assert starts.strftime("%A, %B %d, %Y (%Y-%m-%d)") in messages
                    assert "results[0]:" in messages
                return response(f"{title} in Raum Blau.")
            assert secret not in messages
            return response("Welche Besprechung meinst du?")

    model = Provider()
    with TestClient(web_app.create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        found = client.post("/api/chat", json={"text": original, "conversation_id": "web:calendar-read"})
        assert found.status_code == 200 and title in found.json()["text"], found.text
    if relative:
        midnight = starts.replace(hour=0, minute=0, second=0)
        assert reads[0]["params"]["timeMin"] == midnight.isoformat()
        assert reads[0]["params"]["timeMax"] == (midnight + timedelta(days=1)).isoformat()
    wait_runtime_checkpoints(runtime)
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert restarted.store.list_user_memory_entries() == []
    with TestClient(web_app.create_app(restarted, AgentOrchestrator(model_client=model), registry)) as client:
        later = client.post("/api/chat", json={
            "text": followup, "conversation_id": "web:calendar-followup", "started_anew": True})
        assert later.status_code == 200 and "Welche Besprechung" in later.json()["text"], later.text
        # A chat opened with New chat starts empty, so anything known here would come from memory.
        assert followups and not any("Raum Blau" in seen or original in seen for seen in followups)
        followups.clear()
        beside = client.post("/api/chat", json={"text": followup, "conversation_id": "web:calendar-beside"})
        assert beside.status_code == 200 and "Welche Besprechung" in beside.json()["text"], beside.text
        # Any other chat of the same person gets the last exchange as said there, not the private body of the entry.
        assert any("Raum Blau" in seen for seen in followups) and not any(secret in seen for seen in followups)
        assert len(reads) == 1 and not source_checks
        again = client.post("/api/chat", json={"text": friday, "conversation_id": "web:calendar-friday"})
        assert again.status_code == 200 and title in again.json()["text"], again.text
        assert client.get("/api/status").json()["memory"] == []
        listed = client.post("/api/chat", json={"text": "/memory all", "conversation_id": "web:memory-list"})
        assert title not in listed.json()["text"]
    assert len(reads) == 2
    assert [(row["current_request"], row["earlier_request_in_another_chat"]) for row in source_checks] == [(friday, original)]

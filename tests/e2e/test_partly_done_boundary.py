"""A request that was partly done ends quickly and says what was done, in a real Web turn."""
import os

import pytest

from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")
ANSWER = "Une tâche est activée. L’autre reste arrêtée, car elle est introuvable."


@pytest.mark.parametrize("message,proof", [
    ("Réactive mes deux tâches", "wrong"), ("二つのジョブを再開して", "wrong"), ("Réactive mes deux tâches", "left_out")])
def test_a_partly_done_request_keeps_its_own_answer(tmp_path, monkeypatch, message, proof):
    from fastapi.testclient import TestClient

    from nullion import crons, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import create_core_tool_registry, register_cron_tools
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text

    runtime = isolate(tmp_path, monkeypatch)
    job = crons.add_cron("Météo", "0 0 1 1 *", "Return ready.", workspace_id="workspace_admin", enabled=False)
    registry = create_core_tool_registry()
    register_cron_tools(registry)

    class Model:
        calls = 0
        toggles = 0
        proofs = 0
        reads = 0

        def create(self, **request):
            protocol = workflow_provider_reply(request, completion=True)
            if protocol is not None:
                return protocol
            self.calls += 1
            names = {tool["name"] for tool in request.get("tools") or ()}
            if self.calls == 1:
                return call("request_tool_scope", {
                    "capabilities": ["scheduler_mutate"], "scheduler_action": "mutate", "tool_names": ["toggle_cron", "list_crons"],
                    "required_tool_names": ["toggle_cron"], "scheduler_toggle_enabled": True,
                    "required_outcomes": [{"id": "g", "kind": "action", "description": message}]})
            if "toggle_cron" in names and not self.toggles:
                self.toggles += 1
                reply = call("toggle_cron", {"ids": [job.id, "deadbeef"], "enabled": True})
                reply["content"][0]["id"] = "toggle"
                return reply
            if proof == "left_out" and "request_tool_scope" in names and not self.proofs:
                self.proofs += 1
                reply = call("request_tool_scope", {"capabilities": [], "outcome_updates": [{
                    "id": "g", "status": "blocked", "evidence": [
                        {"invocation_id": "toggle", "json_pointer": "/not_done/0/id", "value": "deadbeef"}]}]})
                reply["content"][0]["id"] = "scope-left-out"
                return reply
            if proof == "wrong" and "list_crons" in names and self.toggles and self.reads <= self.proofs:
                self.reads += 1
                reply = call("list_crons", {"limit": self.reads})
                reply["content"][0]["id"] = f"read-{self.calls}"
                return reply
            if proof == "wrong" and "request_tool_scope" in names:
                # The proof is wrong in a new way each time.
                self.proofs += 1
                reply = call("request_tool_scope", {"capabilities": [], "outcome_updates": [{
                    "id": "g", "status": "verified", "evidence": [
                        {"invocation_id": "missing", "json_pointer": "/updated_count", "value": self.calls}]}]})
                reply["content"][0]["id"] = f"scope-{self.calls}"
                return reply
            return text(ANSWER)

    model = Model()
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=registry)
    with TestClient(app) as client:
        reply = client.post("/api/chat", json={"text": message, "conversation_id": "web:partly"}).json()
    print("E2E", model.calls, model.toggles, model.proofs, model.reads, reply.get("text"))
    assert crons.get_cron(job.id).enabled and model.toggles == 1
    assert ANSWER in reply["text"]
    assert model.proofs == (2 if proof == "wrong" else 1) and model.calls <= 8

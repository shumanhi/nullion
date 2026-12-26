"""One message can create several jobs, never the same one twice, and a job that is missing is named."""
from dataclasses import dataclass
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("program", [False, True])
@pytest.mark.parametrize("planned,names,created", [
    (2, ("小石の一覧", "Liste der Lagunen"), ["Liste der Lagunen", "小石の一覧"]),
    (1, ("小石の一覧", "Liste der Lagunen"), ["小石の一覧"]),
    (2, ("小石の一覧", "小石の一覧"), ["小石の一覧"]),
])
def test_every_planned_job_is_created_once_or_named(tmp_path, monkeypatch, planned, names, created, program):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.crons import list_crons
    from nullion.tools import ToolRegistry, register_cron_tools
    from nullion.web_app import create_app

    monkeypatch.setenv("NULLION_CODE_MODE", "on" if program else "off")
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    runtime, registry = isolate(tmp_path, monkeypatch), ToolRegistry()
    register_cron_tools(registry)

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"
        step: int = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            if not options.get("tools"):
                return text("[]")
            self.step += 1
            if self.step == 1:
                return call("request_tool_scope", {
                    "capabilities": ["scheduler_mutate"], "tool_names": ["create_cron"], "scheduler_action": "mutate",
                    "required_tool_names": ["create_cron"], "required_outcomes": [
                        {"id": f"job{at}", "kind": "action", "description": f"Create {names[at]}", "required": True}
                        for at in range(planned)]})
            if self.step == 2 and program:
                jobs = [{"name": name, "schedule": "0 3 3 11 *", "task": "Make a list.", "enabled": False}
                        for name in names]
                return call("code_mode", {"tool_names": ["create_cron"], "code": f"""
for job in {jobs!r}:
    try:
        call_tool('create_cron', job)
    except Exception:
        pass
"""})
            if self.step == 2:
                # Both in one step, as a program or a model with parallel calls sends them.
                reply = None
                for at, name in enumerate(names):
                    one = call("create_cron", {"name": name, "schedule": "0 3 3 11 *",
                                               "task": "Make a list.", "enabled": False})
                    one["content"][0]["id"] = f"create-{at}"
                    reply = one if reply is None else {**reply, "content": [*reply["content"], *one["content"]]}
                return reply
            return text(f"Created {names[0]}.")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:two", "text": "Create both"}).json()["text"]
    assert sorted(job.name for job in list_crons()) == created
    assert (f"Not created: {names[1]}." in reply) == (planned == 1), reply


@pytest.mark.parametrize("tries,created", [(1, ["小石の一覧"]), (2, ["Liste der Lagunen", "小石の一覧"])])
def test_one_step_for_two_jobs_never_hides_the_missing_one(tmp_path, monkeypatch, tries, created):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.crons import list_crons
    from nullion.tools import ToolRegistry, register_cron_tools
    from nullion.web_app import create_app

    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    runtime, registry = isolate(tmp_path, monkeypatch), ToolRegistry()
    register_cron_tools(registry)
    names = ("小石の一覧", "Liste der Lagunen")
    first = {"name": names[0], "schedule": "0 3 3 11 *", "task": "Make a list."}

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"
        step: int = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            if not options.get("tools"):
                return text("[]")
            self.step += 1
            if self.step == 1:
                return call("request_tool_scope", {
                    "capabilities": ["scheduler_mutate"], "tool_names": ["create_cron"], "scheduler_action": "mutate",
                    "required_tool_names": ["create_cron"], "required_outcomes": [
                        {"id": "jobs", "kind": "action", "description": "Create both", "required": True,
                         "new_jobs": 2, "cron_write": {"fields": first}}]})
            if self.step <= 1 + tries:
                reply = call("create_cron", {**first, "name": names[self.step - 2], "enabled": False})
                reply["content"][0]["id"] = f"create-{self.step}"
                return reply
            return text("Beide Aufgaben sind angelegt.")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:one", "text": "Create both"}).json()["text"]
    assert sorted(job.name for job in list_crons()) == created
    assert ("Created 1 of the 2 requested jobs" in reply) == (tries == 1), reply

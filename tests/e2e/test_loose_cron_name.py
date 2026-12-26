"""A job is started from a loose name, also when the model asks although only one job fits."""
from dataclasses import dataclass
import json
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")
OPTIONS = ("Run the matching cron now", "Use a different cron name or ID", "Cancel")


@pytest.fixture
def app(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_cron_tools
    from nullion.web_app import create_app

    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    runtime = isolate(tmp_path, monkeypatch)
    ran, registry = [], ToolRegistry()

    def runner(job):
        ran.append(job.name)
        return {"cron_delivery_status": "deferred"}

    register_cron_tools(registry, cron_runner=runner)

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"
        query: str = ""
        menu: bool = True
        asked: int = 0
        jobs: tuple = ()
        picked: str = ""

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            names = {tool["name"] for tool in options.get("tools") or ()}
            if not names:
                return text("[]")
            seen = json.dumps(options["messages"], ensure_ascii=False)
            if "request_tool_scope-id" not in seen or "run_cron" not in names:
                return call("request_tool_scope", {"capabilities": ["scheduler_run"], "tool_names": ["list_crons", "run_cron"],
                            "scheduler_action": "run", "required_tool_names": ["run_cron"]})
            if "list_crons-id" not in seen and self.menu != "from the chat":
                return call("list_crons", {"query": self.query})
            if "run_cron-id" in seen:
                return text("OK")
            if "Your question was not shown" in seen:
                return call("run_cron", {"id": json.loads("{" + seen.replace('\\"', '"').split(
                    "by its closest name: {")[1].split("}")[0] + "}")["id"]})
            if picked := next((name for name in self.jobs if f"selection 2:\\n{name}" in seen
                               or f"option 2:\\n{name}" in seen), None):
                self.picked = picked
                return call("run_cron", {"name": picked})
            self.asked += 1
            if self.jobs:
                question = "Done, I started it. どちらを実行しますか?"
                return (call("PresentUserChoices", {"question": question, "options": list(self.jobs)}) if self.menu in (True, "from the chat")
                        else text("Done, I started it." if self.menu is None else
                                  f"{question}\n\n1. {self.jobs[0]}\n2. {self.jobs[1]}"))
            if self.menu:
                return call("PresentUserChoices", {"question": "実行しますか?", "options": list(OPTIONS)})
            return text("実行しますか?\n\n1. はい\n2. いいえ")

    model = Model()
    return runtime, model, ran, create_app(runtime, AgentOrchestrator(model_client=model), registry)


def add(name, **kwargs):
    from nullion.crons import add_cron

    return add_cron(name, "0 9 * * *", "Report the numbers.", **kwargs)


def ask(web, words):
    from fastapi.testclient import TestClient

    with TestClient(web) as client:
        return client.post("/api/chat", json={"conversation_id": "web:operator:jobs", "text": words}).json()["text"]


@pytest.mark.parametrize("menu", [True, False])
@pytest.mark.parametrize("name,query,enabled", [
    ("Acme social + GitHub traffic monitor   no empty graphs", "acme social tracker", True),
    ("Отчёт по продажам", "отчет продажам cron", False),
])
def test_the_only_job_that_fits_starts_without_a_question(app, name, query, enabled, menu):
    _, model, ran, web = app
    model.query, model.menu = query, menu
    add(name, enabled=enabled)
    add("天気", enabled=True)
    reply = ask(web, f"Trigger {query}")
    assert ran == [name], reply
    assert " ".join(name.split()) in " ".join(reply.split()) and "Reply with one option" not in reply
    assert model.asked == 1


def test_two_jobs_that_fit_start_nothing(app):
    _, model, ran, web = app
    model.query = "market stock cron"
    add("Pre-Market Stock Research")
    add("Post-Market Stock Report")
    ask(web, "Trigger market stock cron")
    assert ran == []


def test_the_search_marks_loose_matches_and_only_suggests_the_rest(app):
    from nullion.tools import ToolInvocation, _build_list_crons_handler

    job = add("Acme social + GitHub traffic monitor", enabled=False)
    search = lambda words: _build_list_crons_handler()(
        ToolInvocation("find", "list_crons", "web:operator", {"query": words})).output
    exact, loose, none = search("acme social"), search("acme social tracker"), search("天気")
    assert [row["id"] for row in exact["crons"]] == [job.id] and "search_match" not in exact
    assert [row["id"] for row in loose["crons"]] == [job.id] and loose["search_match"]["kind"] == "closest"
    assert "turn one on or off, edit or delete it: name the task found and ask first" in loose["search_match"]["note"]
    assert none["crons"] == [] and none["matched_count"] == 0 and none["search_match"]["closest_names"] == [job.name]


@pytest.mark.parametrize("menu", [True, "from the chat", False, None])
def test_the_question_that_is_shown_is_the_one_a_number_answers(app, menu):
    """None: the model claims it was done. Then Nullion lists the jobs it found."""
    from fastapi.testclient import TestClient

    runtime, model, ran, web = app
    model.query, model.menu = "market stock cron", menu
    model.jobs = (add("Pre-Market Stock Research").name, add("Post-Market Stock Report").name)
    with TestClient(web) as client:
        send = lambda words: client.post(
            "/api/chat", json={"conversation_id": "web:operator:jobs", "text": words}).json()["text"]
        shown = send("Trigger market stock cron")
        assert f"1. {model.jobs[0]}\n2. {model.jobs[1]}" in shown and "Reply with one option" not in shown, shown
        assert ("どちら" in shown) == (menu is not None) and "Done" not in shown.split("どちら")[-1]
        assert menu is None or shown.endswith("No scheduled task was started."), shown
        saved = [event for event in runtime.store.list_conversation_events("web:operator:jobs")
                 if event.get("event_type") == "conversation.chat_turn"][-1]
        assert saved["assistant_reply"] == shown
        assert saved.get("numbered_choices") == (list(model.jobs) if menu else None)
        assert ran == []
        answer = send("2")
        assert ran == [model.jobs[1]], answer

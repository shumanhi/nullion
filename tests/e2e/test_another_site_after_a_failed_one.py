"""A site that fails leads to another one, through the real browser worker, chat route and store."""
import json
import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.parse import urlsplit

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker browser boundary")

ERROR = "問題が発生しました"
FORM = '<main><form action="/results"><input aria-label="日付" name="d"><button>検索</button></form></main>'


@pytest.mark.parametrize("kind", ["next_site_works", "every_site_fails", "another_question_is_open", "may_be_submitted",
                                  "may_be_submitted_with_a_price", "may_be_submitted_with_items_asked", "answers_in_plain_text"])
def test_a_failed_site_is_followed_by_another_one(tmp_path, monkeypatch, kind):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_use_adapter, register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.preferences import save_preferences
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    submitted, priced = kind.startswith("may_be_submitted"), kind.startswith("may_be_submitted_with")
    two_questions = kind in {"another_question_is_open", "answers_in_plain_text"}
    failing = 1 if submitted or kind == "next_site_works" else 3
    visited = 2 if kind == "next_site_works" else failing
    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({"outbound_request_mode": "allow_all"})
    for key, value in {"NULLION_CODE_MODE": "on", "NULLION_BROWSER_BACKEND": "playwright",
                       "NULLION_BROWSER_HEADLESS": "true", "NULLION_BROWSER_BLOCK_PRIVATE": "false"}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: None)
    menus, systems, script_errors, answers, transcripts = [], [], [], [], []

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            body = FORM.replace("<form ", '<form method="post" ') if submitted else FORM
            if self.path.startswith("/results"):
                broken = hosts.index(self.headers["Host"].split(":")[0]) < failing
                body = f"<main><p>{ERROR}</p><p>{'$210' if priced else ''}</p><button>再読み込み</button></main>" if broken else "<main><p>便 218 18:40 発</p></main>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(("<!doctype html><title>便</title>" + body).encode())

        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            self.do_GET()

        def log_message(self, *_):
            pass

    class Worker:
        model = "failing-sites-fixture"

        def create(self, *, messages, **_):
            context = messages[-1]["content"]
            page = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])[0]["page"]
            shown = "\n".join(row["text"] for row in page["text_lines"])
            if "18:40" in shown:
                return call("record_browser_evidence", {"goal_status": "answered", "next_action": "report",
                    "observations": [{"label": "便", "value": "218 18:40", "quote": "218 18:40"}]})
            if ERROR in shown:
                price = [{"label": "価格", "value": "$210", "quote": "$210"}] if priced else []
                return call("record_browser_evidence", {"goal_status": "partial" if priced else "blocked",
                    "next_action": "report", "blocker": ERROR, "source_failed": "site_error",
                    "observations": [{"label": "状態", "value": ERROR, "quote": ERROR}, *price]})
            offered = {}
            for message in messages[1:-1]:
                if message["content"].startswith(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START):
                    offered = {row["name"]: row["target"] for row in json.loads(
                        message["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                        .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))}
            return call("browser_control_action", {"target": offered["日付"], "method": "fill",
                "arguments": ["2027-01-16"], "then": [{"target": offered["検索"], "method": "click"}]})

    class Model:
        visits = 0

        def create(self, **kwargs):
            try:
                return self.reply(**kwargs)
            except Exception as error:
                script_errors.append(repr(error)[:500])
                raise

        def reply(self, **kwargs):
            if (protocol := workflow_provider_reply(kwargs, completion=True)) is not None:
                return protocol
            if not kwargs.get("tools"):
                return text("便は見つかりませんでした。" if answers else "{}")
            menus.append({tool["name"] for tool in kwargs["tools"]})
            systems.append(str(kwargs["system"]))
            if len(menus) == 1:
                outcomes = [{"id": "flight", "description": "2027-01-16 の便", "kind": "fact", "required": True}]
                if kind == "may_be_submitted_with_items_asked":
                    outcomes[0]["itemized"] = {"fields": [
                        {"id": "price", "kind": "price", "label": "価格", "required": True}]}
                if two_questions:
                    outcomes.append({"id": "luggage", "description": "手荷物の規則", "kind": "fact", "required": True})
                return call("request_tool_scope", {"capabilities": ["web"], "required_outcomes": outcomes,
                    "tool_names": ["browser_read_pages", "browser_run_task"], "required_tool_names": ["browser_run_task"]})
            if self.visits < visited:
                # The next visit is a direct choice, the same as the first one was.
                assert "browser_run_task" in menus[-1], menus
                self.visits += 1
                return call("browser_run_task", {"task": "2027-01-16 の便", "max_steps": 8,
                    "url": f"http://{hosts[self.visits - 1]}:{site.server_port}/",
                    "execution_kind": "adaptive_interaction", "interaction_reason": "日付を設定"})
            answers.append(menus[-1])
            if kind == "next_site_works":
                return text("便 218 18:40 です。")
            if kind == "answers_in_plain_text":
                transcripts.append(json.dumps(kwargs["messages"], ensure_ascii=False))
                return text("便は見つかりませんでした。127.0.0.1、127.0.0.2、127.0.0.3 は error でした。")
            if kind == "may_be_submitted_with_items_asked":
                return call("present_research_answer", {"items": []})
            # An answer whose proof does not hold, as in the run this test comes from.
            return call("present_research_answer", {"answer": "便は見つかりませんでした。", "findings": [
                {"text": "状態", "evidence": [{"evidence_ref": "E0000000000000000"}]}]})

    hosts = ["127.0.0.1", "127.0.0.2", "127.0.0.3"]
    site = ThreadingHTTPServer(("0.0.0.0", 0), Site)
    Thread(target=site.serve_forever, daemon=True).start()
    model, registry = Model(), ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: Worker())
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            response = client.post("/api/chat", json={"text": "2027-01-16 の便を探して", "conversation_id": "web:sites"})
        assert not script_errors, script_errors
        assert response.status_code == 200, response.text
        reply = response.json()["text"]
        turn = runtime.store.list_recent_conversation_events("web:sites", event_type="conversation.chat_turn")[-1]
        runs = [row["output"] for row in turn["tool_results"] if row["tool_name"] == "browser_run_task"]
        assert [run["report_status"] for run in runs] == ["partial" if priced else "blocked"] * failing + ["completed"] * (visited - failing), runs
        if kind == "next_site_works":
            # The site that failed is named for the next decision.
            assert "failed for this request: 127.0.0.1." in systems[2]
            assert "18:40" in reply, reply
        else:
            assert "browser_run_task" not in answers[0], answers
            # What else was asked keeps its tools. Otherwise nothing is left to do but answer.
            assert submitted or ("code_mode" in answers[0]) == two_questions, answers
            # Nobody asks for another site once that is over.
            assert not any("different safe source" in row for row in transcripts)
            assert all(host in reply for host in hosts[:failing]) and "error" in reply, reply
            assert ("before you try again" in reply) == submitted, reply
            assert priced or "状態" not in reply and "再読み込み" not in reply, reply
    finally:
        registry.run_cleanup_hooks()
        site.shutdown()
        site.server_close()


@pytest.mark.parametrize("start,leads_to,signs_in", [
    ("/", "127.0.0.2", False), ("/", "127.0.0.1", False), ("/search?q=218", "127.0.0.2", False), ("/", "127.0.0.2", True),
], ids=["another_site", "the_same_site", "from_search_results", "a_sign_in_page"])
def test_a_site_that_leads_to_another_one_is_read_there(tmp_path, monkeypatch, start, leads_to, signs_in):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import adaptive_browser, browser_use_adapter, register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    moved = leads_to != "127.0.0.1" and start == "/"
    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({"outbound_request_mode": "allow_all"})
    for key, value in {"NULLION_CODE_MODE": "on", "NULLION_BROWSER_BACKEND": "playwright",
                       "NULLION_BROWSER_HEADLESS": "true", "NULLION_BROWSER_BLOCK_PRIVATE": "false"}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: None)
    # Search engines need HTTPS, so the local one is named here.
    monkeypatch.setattr(adaptive_browser, "is_results_page", lambda url: urlsplit(url).path == "/search")
    notes, menus, results = [], [], []

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            results_page = self.path.startswith("/results")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            # The partner shows the result only after its own filter was used.
            body = (("<main><h1>ログイン</h1><p>ログインしてください</p></main>" if signs_in else
                     "<main><h1>便 218</h1><p id='out'>すべての便</p><button onclick=\"out.textContent='18:40 発'\">直行便</button></main>")
                    if results_page else
                    f'<main><a href="http://{leads_to}:{self.server.server_port}/results">検索</a></main>')
            self.wfile.write(("<!doctype html><title>便</title>" + body).encode())

        def log_message(self, *_):
            pass

    class Worker:
        model = "partner-site-fixture"

        def create(self, *, messages, **_):
            context = messages[-1]["content"]
            state = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])[0]
            notes.append(state.get("now_on_another_site"))
            if "18:40" in json.dumps(state["page"]["text_lines"]):
                return call("record_browser_evidence", {"goal_status": "answered", "next_action": "report",
                    "observations": [{"label": "出発", "value": "18:40", "quote": "18:40 発"}]})
            shown = json.dumps(state["page"]["text_lines"], ensure_ascii=False)
            if "ログイン" in shown:
                return call("record_browser_evidence", {"goal_status": "blocked", "next_action": "report", "blocker": "ログインが必要です",
                    "observations": [{"label": "状態", "value": "ログインしてください", "quote": "ログインしてください"}]})
            wanted = "直行便" if "すべての便" in shown else "検索"
            offered = next(json.loads(re.search(r"\[\{.*\}\]", message["content"], re.S)[0]) for message in reversed(messages[1:-1])
                           if '"target"' in message["content"])
            return call("browser_control_action", {"target": next(row["target"] for row in offered if row["name"] == wanted), "method": "click"})

    class Model:
        def create(self, **kwargs):
            if (protocol := workflow_provider_reply(kwargs, completion=True)) is not None:
                return protocol
            if not kwargs.get("tools"):
                return text("{}")
            menus.append(1)
            if len(menus) == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_run_task"],
                    "required_tool_names": ["browser_run_task"],
                    "required_outcomes": [{"id": "flight", "description": "2027-01-16 の便", "kind": "fact", "required": True}]})
            if len(menus) == 2:
                return call("browser_run_task", {"task": "2027-01-16 の便", "max_steps": 6, "url": f"http://127.0.0.1:{site.server_port}{start}",
                    "execution_kind": "adaptive_interaction", "interaction_reason": "検索を開く"})
            results.append(json.dumps(kwargs["messages"], ensure_ascii=False))
            return text(f"18:40 発です（{leads_to}）。")

    site = ThreadingHTTPServer(("0.0.0.0", 0), Site)
    Thread(target=site.serve_forever, daemon=True).start()
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: Worker())
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
            reply = client.post("/api/chat", json={"text": "2027-01-16 の便を探して", "conversation_id": "web:partner"}).json()["text"]
        turn = runtime.store.list_recent_conversation_events("web:partner", event_type="conversation.chat_turn")[-1]
        run, = [row["output"] for row in turn["tool_results"] if row["tool_name"] == "browser_run_task"]
        if signs_in:
            assert run["report_status"] == "blocked" and "read_on_another_site" not in run, run
            return
        assert run["report_status"] == "completed" and "18:40" in reply, (run, reply)
        # The worker learns where it is only after it was led away.
        assert notes[0] is None and (notes[-1] and notes[-1]["site"]) == (leads_to if moved else None), notes
        # Whoever writes the answer reads both names, and nothing when the site stayed the same.
        assert ("read_on_another_site" in run) is moved and ("127.0.0.1 led to this other site" in results[0]) is moved, run
        if moved:
            assert (run["read_on_another_site"]["started_on"], run["read_on_another_site"]["read_on"]) == ("127.0.0.1", [leads_to])
    finally:
        registry.run_cleanup_hooks()
        site.shutdown()
        site.server_close()


def test_an_answer_that_quotes_words_the_page_shows_twice_still_arrives(tmp_path, monkeypatch):
    """A list shows its best price again beside the filters. The visit before it found nothing."""
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_use_adapter, register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({"outbound_request_mode": "allow_all"})
    for key, value in {"NULLION_CODE_MODE": "off", "NULLION_BROWSER_BACKEND": "playwright",
                       "NULLION_BROWSER_HEADLESS": "true", "NULLION_BROWSER_BLOCK_PRIVATE": "false"}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: None)
    menus, quoted = [], []

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            body = ("<main><p>直行便 90 ユーロ</p><h1>便 218</h1><p>18:40 発</p><p>直行便 90 ユーロ</p></main>"
                    if self.path == "/results" else FORM)
            self.wfile.write(("<!doctype html><title>便</title>" + body).encode())

        def log_message(self, *_):
            pass

    class Worker:
        model = "nothing-found-fixture"

        def create(self, *, messages, **_):
            context = messages[-1]["content"]
            state = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])[0]
            return call("record_browser_evidence", {"goal_status": "blocked", "next_action": "alternative_source",
                "blocker": "結果がありません", "observations": [{"label": "状態", "value": "検索", "quote": "検索"}],
                "pending_controls": [{"source_id": state["page"]["source_id"], "control_index": 0}]})

    class Model:
        def create(self, **kwargs):
            if (protocol := workflow_provider_reply(kwargs, completion=True)) is not None:
                return protocol
            if not kwargs.get("tools"):
                return text("{}")
            menus.append({tool["name"] for tool in kwargs["tools"]})
            if len(menus) == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_run_task", "browser_read_pages"],
                    "required_tool_names": ["browser_run_task"],
                    "required_outcomes": [{"id": "flight", "description": "2027-01-16 の便", "kind": "fact", "required": True}]})
            if len(menus) == 2:
                return call("browser_run_task", {"task": "2027-01-16 の便", "max_steps": 6, "url": f"http://127.0.0.1:{site.server_port}/",
                    "execution_kind": "adaptive_interaction", "interaction_reason": "日付を設定"})
            shown = json.dumps(kwargs["messages"], ensure_ascii=False)
            if "18:40" not in shown:
                return call("browser_read_pages", {"pages": [{"url": f"http://127.0.0.1:{site.server_port}/results", "read_kind": "text"}]})
            refs = re.findall(r'complete_text_evidence_ref\W+(E[0-9a-f]{16})', shown)
            quoted.append((refs, sorted(menus[-1])))
            proof = [{"evidence_ref": refs[-1], "quote": "直行便 90 ユーロ"}]
            return call("present_research_answer", {"answer": "便 218 をおすすめします。18:40 発、直行便、90 ユーロです。",
                "outcome_updates": [{"id": "flight", "status": "verified", "evidence": proof}]})

    site = ThreadingHTTPServer(("0.0.0.0", 0), Site)
    Thread(target=site.serve_forever, daemon=True).start()
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: Worker())
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
            reply = client.post("/api/chat", json={"text": "2027-01-16 の便を探して", "conversation_id": "web:twice"}).json()["text"]
        rejected = runtime.store.list_recent_conversation_events("web:twice", event_type="conversation.research_citation_rejected")
        turn = runtime.store.list_recent_conversation_events("web:twice", event_type="conversation.chat_turn")[-1]
        assert len(quoted) == 1 and not rejected, (quoted, menus, rejected, reply)
        assert "便 218 をおすすめします。" in reply and turn["response_fulfilled"], reply
    finally:
        registry.run_cleanup_hooks()
        site.shutdown()
        site.server_close()

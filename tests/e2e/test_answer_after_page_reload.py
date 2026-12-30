"""An answer that finished while no page was watching still reaches the chat, once."""
import threading

import pytest

FIXED_CHAT = """localStorage.setItem('nullion_conv_id', 'web:lesen');
localStorage.removeItem('nullion_chat_restore_suppressed');"""


@pytest.mark.parametrize("case", ["reload while writing", "opened after it was done", "two pages", "connection dropped", "saved after the page gave up", "failed", "connection dropped, then failed", "stopped", "stopped by the next page"])
def test_the_answer_is_there_after_a_reload(tmp_path, monkeypatch, case):
    import httpx
    from playwright.sync_api import expect
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.chat_store import get_chat_store
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    asked, go_on, returned = threading.Event(), threading.Event(), threading.Event()

    class Model:
        def create(self, **kw):
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            asked.set()
            go_on.wait(20)
            returned.set()
            if case.endswith("failed"):
                raise RuntimeError("the provider broke")
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Der Garten ist frei."}]}

    def saved():
        return [e for e in runtime.store.list_conversation_events() if e.get("event_type") == "conversation.chat_turn"]

    def open_questions(server):
        return httpx.get(server.base_url + "/api/chat/history/web:lesen", timeout=10).json()["unanswered_turn_ids"]

    # A question that was lost long ago. Nothing works on it, so no page may ask for it.
    get_chat_store().save_message("web:lesen", "user", "Alte Frage", metadata={"runtime_turn_id": "turn:alt"})
    app = create_app(runtime, AgentOrchestrator(model_client=Model()), ToolRegistry())
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(
            server.base_url, configure_page=lambda page: page.add_init_script(FIXED_CHAT))
        try:
            answer = page.locator("#messages .msg.bot .bubble").filter(has_text="Garten ist frei")
            question = page.locator("#messages .msg.user .bubble").filter(has_text="Kostet der Garten etwas?")
            page.locator("#user-input").fill("Kostet der Garten etwas?")
            page.locator("#send-btn").click()
            assert asked.wait(20)
            fetched = []
            page.on("request", lambda request: fetched.append(request.url) if "turn_ids=" in request.url else None)
            from nullion.turn_dispatch_graph import running_requests
            if case.startswith("stopped"):
                if case == "stopped by the next page":
                    page.reload(wait_until="domcontentloaded")
                    expect(question).to_have_count(1, timeout=10000)
                    page.wait_for_timeout(1000)
                    assert running_requests() == 1  # An update waits for it too.
                    fetched.clear()
                page.locator("#user-input").fill("/stop")
                page.locator("#send-btn").click()
                expect(page.locator("#messages .msg.bot .bubble").filter(has_text="Stopped 1 active task")).to_have_count(1, timeout=10000)
            elif case == "opened after it was done":
                page.goto("about:blank")
            bubbles = page.locator("#messages .msg.bot .bubble")
            if case.endswith("failed"):
                message = bubbles.filter(has_text="stopped before I could finish")
                if case == "failed":  # Its message was shown and saved by the page that is open.
                    go_on.set()
                    expect(message).to_have_count(1, timeout=20000)
                else:
                    page.evaluate("ws.close()")
                    expect(bubbles.filter(has_text="connection dropped")).to_have_count(1, timeout=10000)
                    page.wait_for_timeout(500)
                    go_on.set()
                    for _ in range(80):
                        if saved():
                            break
                        page.wait_for_timeout(250)
                page.wait_for_timeout(1000)
                for _ in range(2):
                    fetched.clear()
                    page.reload(wait_until="domcontentloaded")
                    expect(message).to_have_count(1, timeout=10000)
                    page.wait_for_timeout(4000)
                    expect(message).to_have_count(1)
                    expect(bubbles).to_have_count(1)  # Nothing beside it, also not the page's own error.
                assert not open_questions(server) and not fetched, fetched
                return
            if case in {"opened after it was done", "stopped", "stopped by the next page"}:
                go_on.set()
                assert returned.wait(20)
            if case == "opened after it was done":
                for _ in range(80):
                    if saved():
                        break
                    page.wait_for_timeout(250)
                assert saved()
            if case == "connection dropped":
                page.evaluate("ws.close()")
                dropped = page.locator("#messages .msg.bot .bubble").filter(has_text="connection dropped")
                expect(dropped).to_have_count(1, timeout=10000)
                page.wait_for_timeout(500)
            other = page
            if case == "two pages":  # The one that asked stays open. Both show the answer and both save it.
                other = page.context.new_page()
                other.add_init_script(FIXED_CHAT)
                other.goto(server.base_url, wait_until="domcontentloaded")
                expect(other.locator("#messages .msg.user .bubble").filter(has_text="Kostet der Garten")).to_have_count(1, timeout=10000)
            else:
                page.goto(server.base_url, wait_until="domcontentloaded")
            expect(question).to_have_count(1, timeout=10000)
            if case.startswith("stopped"):
                fetched.clear()
                page.wait_for_timeout(5000)
                expect(answer).to_have_count(0)
                assert not open_questions(server) and not fetched, fetched
                return
            if case == "saved after the page gave up":
                page.evaluate("clearPendingTerminalReply()")
                go_on.set()
                for _ in range(80):
                    if saved():
                        break
                    page.wait_for_timeout(250)
                expect(answer).to_have_count(0)
                page.reload(wait_until="domcontentloaded")
            go_on.set()
            expect(answer).to_have_count(1, timeout=20000)
            expect(other.locator("#messages .msg.bot .bubble").filter(has_text="Garten ist frei")).to_have_count(1, timeout=20000)
            if case == "connection dropped":
                expect(bubbles).to_have_count(1)  # In place of the page's error, not below it.
            # From now on it is part of the history, and it stands there once.
            page.wait_for_timeout(1000)
            page.reload(wait_until="domcontentloaded")
            expect(answer).to_have_count(1, timeout=10000)
            page.wait_for_timeout(3000)
            expect(answer).to_have_count(1)
            expect(question).to_have_count(1)
            assert page.evaluate("_pendingTerminalReplyRecoveries.size") == 0
            assert not open_questions(server)
            assert running_requests() == 0
        finally:
            go_on.set()
            browser.close()
            playwright.stop()


def test_a_file_comes_back_with_its_answer(tmp_path, monkeypatch):
    from playwright.sync_api import expect
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_file_write_handler
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page
    from tests.workflow_provider_protocol import workflow_provider_reply

    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    runtime = isolate(tmp_path, monkeypatch)
    target = artifact_root_for_principal("web:lesen") / "preise.csv"
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("file_write", "Write requested file", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 3,
                               capability_tags=("local_files",), produced_artifact_extensions=(".csv",)),
                      _build_file_write_handler(tmp_path, allowed_roots=[tmp_path]))
    asked, go_on = threading.Event(), threading.Event()

    class Model:
        def create(self, **kw):
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            def call(name, arguments):
                return {"stop_reason": "tool_use", "content": [
                    {"type": "tool_use", "id": name + "-1", "name": name, "input": arguments}]}
            if target.exists():
                asked.set()
                go_on.wait(20)
                return {"stop_reason": "end_turn", "content": [{"type": "text", "text": f"Die Liste ist da.\nMEDIA:{target}"}]}
            if "file_write" in {tool["name"] for tool in kw.get("tools") or ()}:
                return call("file_write", {"path": str(target), "content": "Haus,5\n"})
            return call("request_tool_scope", {"capabilities": ["local_files"], "tool_names": ["file_write"],
                "required_tool_names": ["file_write"], "artifact_deliverables": [{"role": "file", "extension": ".csv"}]})

    app = create_app(runtime, AgentOrchestrator(model_client=Model()), registry)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(
            server.base_url, configure_page=lambda page: page.add_init_script(FIXED_CHAT))
        try:
            answer = page.locator("#messages .msg.bot .bubble").filter(has_text="Die Liste ist da")
            page.locator("#user-input").fill("Schreib die Preise in eine CSV-Datei.")
            page.locator("#send-btn").click()
            assert asked.wait(20)
            page.reload(wait_until="domcontentloaded")
            go_on.set()
            for _ in range(2):  # Fetched the first time, part of the history after that.
                expect(answer).to_have_count(1, timeout=20000)
                expect(page.locator("#messages a", has_text="Download preise.csv")).to_have_count(1, timeout=10000)
                page.wait_for_timeout(1000)
                page.reload(wait_until="domcontentloaded")
        finally:
            go_on.set()
            browser.close()
            playwright.stop()


def test_a_second_message_survives_the_reload(tmp_path, monkeypatch):
    """It still waits for its turn when the page goes away. It must not be lost."""
    from playwright.sync_api import expect
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry
    from nullion.turn_dispatch_graph import running_requests
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page
    from tests.workflow_provider_protocol import turn_relationship_reply, workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    asked, deciding, go_on = threading.Event(), threading.Event(), threading.Event()

    class Model:
        def create(self, **kw):
            if (reply := turn_relationship_reply(kw, "separate")) is not None:
                deciding.set()
                go_on.wait(20)
                return reply
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            second = "Turm" in str(kw.get("messages", [])[-1:])
            if not second:
                asked.set()
                go_on.wait(20)
            text = "Der Turm ist zu." if second else "Der Garten ist frei."
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": text}]}

    app = create_app(runtime, AgentOrchestrator(model_client=Model()), ToolRegistry())
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(
            server.base_url, configure_page=lambda page: page.add_init_script(FIXED_CHAT))
        try:
            for words, seen in (("Kostet der Garten etwas?", asked), ("Hat der Turm offen?", deciding)):
                page.locator("#user-input").fill(words)
                page.locator("#send-btn").click()
                assert seen.wait(20)
            page.reload(wait_until="domcontentloaded")
            page.wait_for_timeout(500)
            go_on.set()
            page.wait_for_timeout(1000)
            for _ in range(80):
                if not running_requests():
                    break
                page.wait_for_timeout(250)
            # The new page could not know a request that was still being sorted. The next one does.
            page.reload(wait_until="domcontentloaded")
            for words in ("Garten ist frei", "Turm ist zu"):
                expect(page.locator("#messages .msg.bot .bubble").filter(has_text=words)).to_have_count(1, timeout=20000)
            page.wait_for_timeout(500)
            assert running_requests() == 0
        finally:
            go_on.set()
            browser.close()
            playwright.stop()


def test_a_question_before_a_delete_shows_after_the_reload(tmp_path, monkeypatch):
    """The request reaches its approval while no page is open: it waits as usual, and no longer counts as running."""
    from playwright.sync_api import expect
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.turn_dispatch_graph import running_requests
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call
    from tests.e2e.test_terminal_redirection_approval_contract import allow_selected_file, terminal_runtime
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page
    from tests.workflow_provider_protocol import scope_request_if_hidden, workflow_provider_reply

    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    runtime, registry, workspace = terminal_runtime(tmp_path, monkeypatch)
    selected = workspace / "alt.txt"
    selected.write_text("alt")
    allow_selected_file(runtime, selected)
    asked, go_on = threading.Event(), threading.Event()

    class Model:
        def create(self, **kw):
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            if (reply := scope_request_if_hidden(kw, "terminal", "terminal_exec")) is not None:
                return reply
            asked.set()
            go_on.wait(20)
            return call("terminal_exec", {"command": f"rm -f -- '{selected}'"})

    app = create_app(runtime, AgentOrchestrator(model_client=Model()), registry)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(
            server.base_url, configure_page=lambda page: page.add_init_script(FIXED_CHAT))
        try:
            page.locator("#user-input").fill("Lösche alt.txt.")
            page.locator("#send-btn").click()
            assert asked.wait(20)
            page.goto("about:blank")
            assert running_requests() == 1
            go_on.set()
            for _ in range(80):
                if not running_requests():
                    break
                page.wait_for_timeout(250)
            assert running_requests() == 0 and selected.exists()
            page.goto(server.base_url, wait_until="domcontentloaded")
            # The card in the chat belongs to the live request. A page opened later has it under "Needs you".
            page.locator("#sidebar [data-view='attention']").click()
            expect(page.locator("#attention-body")).to_contain_text("alt.txt", timeout=20000)
        finally:
            go_on.set()
            browser.close()
            playwright.stop()

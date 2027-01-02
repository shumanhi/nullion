"""A made-up scheduled job reports to Telegram, and the web chat gets the same text and file."""
import os
import sqlite3
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.fixture
def telegram_server(monkeypatch):
    """Telegram's side: what arrives there, and whether it can be reached."""
    from nullion import telegram_entrypoint, telegram_transport

    server = {"online": True, "messages": [], "edited": []}

    async def send(token, chat_id, text, *, exact_artifact_paths=None, receipt_callback=None, **options):
        if not server["online"]:
            return False
        server["messages"].append((chat_id, text, tuple(exact_artifact_paths or ())))
        if receipt_callback:
            from types import SimpleNamespace
            receipt_callback(SimpleNamespace(message_id="501"))
        return True

    async def close(token, chat_id, message_id, text):
        server["edited"].append((chat_id, message_id, text))
        return True

    monkeypatch.setattr(telegram_entrypoint, "_send_operator_telegram_delivery", send)
    monkeypatch.setattr(telegram_transport, "close_telegram_card", close)
    return server


@pytest.fixture
def nullion_app(tmp_path, monkeypatch):
    from nullion import chat_store, crons

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_TELEGRAM_BOT_TOKEN", "made-up")
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", "4242")
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    chat_store._store = None
    from tests.e2e.test_web_surface_contracts import _web_app

    return _web_app(tmp_path)


def eventually(check, seconds=15):
    end = time.monotonic() + seconds
    while not (found := check()) and time.monotonic() < end:
        time.sleep(0.1)
    return found


def share(runtime, ident, path=None):
    from types import SimpleNamespace
    from nullion.app_deliveries import app_deliveries_for, share_cron_result

    job = SimpleNamespace(id="made-up", name="Prices", workspace_id="workspace_admin")
    return share_cron_result(app_deliveries_for(runtime), job, ident, "SCHEDULED TASK: Prices\n\nTwo prices fell.",
                             conversation_id="telegram:4242", outcome="delivered", files=(str(path),) if path else ())


def send_in_slack(sent):
    async def send(*, channel, text, **_):
        sent.append((channel, text))
        return True
    return send


def test_the_open_page_shows_the_report_with_its_file_and_a_notice_for_another_chat(tmp_path, telegram_server, nullion_app):
    from playwright.sync_api import expect
    from nullion.artifacts import artifact_root_for_principal
    from nullion.chat_store import get_chat_store
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page

    app, runtime, _ = nullion_app
    get_chat_store().save_message("web:used", "user", "Hello")
    root = artifact_root_for_principal("telegram:4242")
    root.mkdir(parents=True, exist_ok=True)
    (root / "prices.csv").write_text("item,price\nlamp,20\n")
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.wait_for_timeout(1000)
            assert share(runtime, "run-1", root / "prices.csv")
            note = page.locator("#arrived-note")
            expect(note).to_be_visible(timeout=10000)
            note.get_by_role("button", name="Open").click()
            expect(page.locator("#messages")).to_contain_text("Two prices fell.", timeout=10000)
            expect(page.locator("#messages")).to_contain_text("prices.csv")
            expect(note).to_be_hidden()
            assert share(runtime, "run-2")
            expect(page.locator("#messages .msg.bot .bubble", has_text="Two prices fell.")).to_have_count(2, timeout=10000)
            expect(note).to_be_hidden()
            history = page.request.get(server.base_url + "/api/chat/history/web:used").json()["messages"]
            [link] = [a["url"] for message in history for a in (message.get("metadata") or {}).get("artifacts", [])]
            assert page.request.get(server.base_url + link).text() == "item,price\nlamp,20\n"
            arrived = page.request.get(server.base_url + "/api/deliveries/arrived?after=0").json()
            assert [item["id"] for item in arrived["arrived"]] == ["run-1", "run-2"]
            assert not errors
        finally:
            browser.close()
            playwright.stop()
    assert not telegram_server["messages"], "Telegram already had it"


def test_a_job_with_telegram_offline_is_in_the_web_chat_and_telegram_catches_up(tmp_path, telegram_server, nullion_app):
    from nullion.app_deliveries import SharedResult, app_deliveries_for
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port
    from nullion.chat_store import get_chat_store

    app, runtime, _ = nullion_app
    deliveries = app_deliveries_for(runtime)
    telegram_server["online"] = False
    with _UvicornThread(app, _free_port()):
        assert deliveries.share(SharedResult(id="tracker:1", workspace_id="workspace_admin", text="Tickets are on sale", kind="tracker"),
                                came_from="telegram:4242", state="open")
        assert eventually(lambda: [m for m in get_chat_store().load_messages("web:operator") if "on sale" in m["text"]])
        telegram_server["online"] = True
        with sqlite3.connect(deliveries.path) as db:
            db.execute("UPDATE app_states SET retry_at=0")
        assert eventually(lambda: telegram_server["messages"])
        time.sleep(3)
    assert [text for _, text, _ in telegram_server["messages"]] == ["Tickets are on sale"]


def test_a_card_answered_on_the_web_closes_in_telegram(tmp_path, telegram_server, nullion_app):
    from nullion.approvals import create_approval_request
    from nullion.config import load_settings
    from nullion.workspace_notifications import broadcast_approval_request
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port

    app, runtime, _ = nullion_app
    approval = create_approval_request("web:used", "allow_boundary", "https://example.com", request_kind="boundary_policy")
    runtime.store.add_approval_request(approval)
    runtime.checkpoint()
    with _UvicornThread(app, _free_port()):
        assert broadcast_approval_request(runtime, approval, settings=load_settings())
        time.sleep(6)
        assert not telegram_server["edited"], "It is still open"
        runtime.deny_approval_request(approval.approval_id)
        assert eventually(lambda: telegram_server["edited"])
    [(chat, message, text)] = telegram_server["edited"]
    assert (chat, message) == ("4242", "501") and text.endswith("Denied.")


@pytest.mark.parametrize("started_in, channel", [("web", "telegram"), ("telegram", "telegram"), ("phone", "telegram"), ("telegram", "web"),
                                                 ("slack", "telegram"), ("discord", "telegram")])
def test_a_job_started_by_hand_in_one_app_reports_to_all(tmp_path, monkeypatch, telegram_server, nullion_app, started_in, channel):
    from dataclasses import replace

    from nullion import cron_delivery, crons, messaging_runtime, slack_app
    from nullion.artifacts import artifact_root_for_principal
    from nullion.chat_store import get_chat_store
    from nullion.config import load_settings
    from nullion.messaging_adapters import principal_id_for_messaging_identity
    from nullion.phone_store import PhoneStore
    from nullion.tools import ToolInvocation
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port

    monkeypatch.setenv("NULLION_PHONE_ENABLED", "true")
    in_slack = []
    if started_in in {"slack", "discord"}:
        for name, value in {"ENABLED": "true", "BOT_TOKEN": "made-up", "APP_TOKEN": "made-up", "OPERATOR_USER_ID": "77"}.items():
            monkeypatch.setenv(f"NULLION_{started_in.upper()}_{name}", value)
        monkeypatch.setattr(slack_app, "send_slack_platform_delivery", send_in_slack(in_slack))
    app, runtime, registry = nullion_app
    phone = PhoneStore()
    assert phone.pair(phone.pairing_address("https://phone.example", "admin").rsplit(".", 1)[1], "made-up-key", "iPhone")
    get_chat_store().save_message("web:used", "user", "Hello")
    root = artifact_root_for_principal("telegram:4242")
    root.mkdir(parents=True, exist_ok=True)
    (root / "prices.csv").write_text("item,price\nlamp,20\n")
    crons.save_crons([crons.CronJob(id="job-1", name="Preise", schedule="0 9 * * *", task="Preise prüfen",
                                    workspace_id="workspace_admin", delivery_channel=channel,
                                    delivery_target="4242" if channel == "telegram" else "web:used")])
    started = []
    monkeypatch.setattr(cron_delivery, "start_manual_cron_background_delivery",
                        lambda job, **options: started.append((job, options)) or {"cron_delivery_status": "deferred"})
    conversation = {"web": "web:used", "telegram": "telegram:4242", "phone": phone.current_chat("admin"),
                    "slack": "slack:77", "discord": "discord:77"}[started_in]
    if started_in == "web":
        principal = conversation
    else:
        # Both chat programs build their own service. Only the web app saves in web chats.
        service = messaging_runtime.build_messaging_runtime_service_from_settings(checkpoint_path=tmp_path / "runtime.db")
        registry = service.runtime.active_tool_registry
        principal = principal_id_for_messaging_identity(started_in, {"phone": "admin", "telegram": "4242"}.get(started_in, "77"), load_settings())
    with _UvicornThread(app, _free_port()):
        assert eventually(lambda: app_is_running(runtime))
        outcome = registry.invoke(ToolInvocation(
            "made-up", "run_cron", principal, {"id": "job-1"}, flow_context={"conversation_id": conversation}))
        [(job, options)] = started or pytest.fail(str(outcome))
        assert options["callbacks"].effective_channel(job) == (
            "telegram" if started_in == "discord" else started_in), "The app it was started in comes first, if it can be"
        answer = {"text": "Two prices fell.", "final_text": "Two prices fell.", "tool_results": [],
                  "artifacts": [str(root / "prices.csv")], "cron_finalized_attachment_paths": [str(root / "prices.csv")]}
        result = cron_delivery.run_cron_delivery_workflow(
            job, label=options["label"], callbacks=replace(options["callbacks"], run_agent_turn=lambda *_, **__: dict(answer)))
        assert not result.get("cron_delivery_failed"), result

        def saved(chat):
            return [m for m in get_chat_store().load_messages(chat) if "Two prices fell." in m["text"]]

        assert eventually(lambda: saved("web:used") and saved(phone.current_chat("admin")) and telegram_server["messages"])
        time.sleep(3)
    [web], [mobile], [(chat, text, files)] = saved("web:used"), saved(phone.current_chat("admin")), telegram_server["messages"]
    assert chat == "4242" and "Two prices fell." in text and [os.path.basename(file) for file in files] == ["prices.csv"]
    assert [file["name"] for file in web["metadata"]["artifacts"]] == ["prices.csv"]
    [file] = mobile["metadata"]["phone_files"]
    assert phone.file("admin", file["id"]).read_text() == "item,price\nlamp,20\n"
    assert [target for target, text in in_slack if "Two prices fell." in text] == ["77"] * (started_in == "slack")


def app_is_running(runtime):
    from nullion.app_deliveries import AppDeliveries
    from types import SimpleNamespace

    other = AppDeliveries(SimpleNamespace(checkpoint_path=runtime.checkpoint_path), load_settings=lambda: None)
    return other.web_is_there()


def model_that_starts_a_job(in_the_job=lambda: None):
    from tests.workflow_provider_protocol import workflow_provider_reply

    class Model:
        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True, action=True):
                return reply
            said = str(kwargs.get("messages"))
            if "Preise prüfen" in said and "Starte" not in said:
                in_the_job()
                return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Two prices fell."}]}
            step, name, given = ("t1", "request_tool_scope", {"capabilities": ["scheduler_run"], "scheduler_action": "run",
                                                              "tool_names": ["run_cron"]})
            if "'t2'" in said:
                return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "It runs."}]}
            if "'t1'" in said:
                step, name, given = "t2", "run_cron", {"id": "job-1"}
            return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": step, "name": name, "input": given}]}

    return Model


@pytest.mark.parametrize("the_answer_takes, the_job_takes", [(0, 0), (1.5, 0), (0, 1.5)])
def test_the_phone_that_starts_a_job_shows_first_that_it_runs_and_then_the_result(the_answer_takes, the_job_takes, tmp_path, monkeypatch, telegram_server, nullion_app):
    import asyncio

    from nullion import crons, messaging_runtime, phone_chat
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.chat_store import get_chat_store
    from nullion.config import load_settings
    from nullion.phone_store import PhoneStore
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port

    Model = model_that_starts_a_job(lambda: time.sleep(the_job_takes))
    monkeypatch.setenv("NULLION_PHONE_ENABLED", "true")
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "false")
    app, _, _ = nullion_app
    phone = PhoneStore()
    assert phone.pair(phone.pairing_address("https://phone.example", "admin").rsplit(".", 1)[1], "made-up-key", "iPhone")
    phone.use_chat("admin", "phone:admin:chat:made-up")
    crons.save_crons([crons.CronJob(id="job-1", name="Preise", schedule="0 9 * * *", task="Preise prüfen",
                                    workspace_id="workspace_admin", delivery_channel="telegram", delivery_target="4242")])
    service = messaging_runtime.build_messaging_runtime_service_from_settings(checkpoint_path=tmp_path / "runtime.db")
    service.model_client, service.agent_orchestrator = Model(), AgentOrchestrator(model_client=Model())
    seen = []

    def in_the_chat():
        return [m["text"] for m in get_chat_store().load_messages("phone:admin:chat:made-up") if m["role"] != "user"]

    send = phone_chat.execute_platform_reply_delivery

    async def send_slowly(*args, **options):
        if options.get("request_id") == "phone:made-up":
            await asyncio.sleep(the_answer_takes)
        return await send(*args, **options)

    monkeypatch.setattr(phone_chat, "execute_platform_reply_delivery", send_slowly)
    with _UvicornThread(app, _free_port()):
        asyncio.run(phone_chat.handle_phone_message(
            service, load_settings(), phone, user_id="admin", request="phone:made-up", text="Starte den Job job-1",
            accepted=lambda: None, show=seen.append))
        assert eventually(lambda: telegram_server["messages"] and len(in_the_chat()) == 2, seconds=40), (in_the_chat(), seen)
        time.sleep(3)
    started, result = in_the_chat()
    assert "Preise" in started and "Two prices fell." not in started and "Two prices fell." in result
    [(chat, text, _)] = telegram_server["messages"]
    assert chat == "4242" and "Two prices fell." in text, "Telegram gets only the result"


def test_a_job_started_in_telegram_runs_on_the_open_page_until_its_result_is_there(tmp_path, telegram_server, nullion_app):
    from playwright.sync_api import expect
    from nullion.app_deliveries import app_deliveries_for
    from nullion.chat_store import get_chat_store
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page

    app, runtime, _ = nullion_app
    get_chat_store().save_message("web:used", "user", "Hello")
    deliveries = app_deliveries_for(runtime)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.wait_for_timeout(1000)
            assert share(runtime, "first")
            page.locator("#arrived-note").get_by_role("button", name="Open").click(timeout=10000)
            shown = page.locator(".task-status-bubble", has_text="Running: Preise")
            deliveries.run_goes_on("run-9", workspace_id="workspace_admin", came_from="telegram:4242", text="Running: Preise")
            expect(shown).to_have_count(1, timeout=10000)
            page.wait_for_timeout(5000)
            expect(shown).to_have_count(1)
            assert share(runtime, "run-9")
            deliveries.run_ended("run-9")
            expect(page.locator("#messages .msg.bot .bubble", has_text="Two prices fell.")).to_have_count(2, timeout=10000)
            expect(shown).to_have_count(0, timeout=10000)
            page.evaluate("""() => {
                updateTaskStatusCard({group_id: 'g', turn_id: 't', status_kind: 'task_summary', text: 'Running: Preise'});
                finalizeBotMsg('The written answer.', false, 't');
                removeTaskStatusCard('g');
            }""")
            expect(page.locator("#messages .msg.bot .bubble", has_text="The written answer.")).to_have_count(1)
            assert not errors
        finally:
            browser.close()
            playwright.stop()


@pytest.mark.parametrize("way", ["http", "websocket"])
def test_the_web_chat_gets_the_result_only_after_its_own_answer(way, tmp_path, monkeypatch, telegram_server):
    import asyncio

    from starlette.testclient import TestClient

    from nullion import chat_store, crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker
    from nullion.web_app import create_app

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "false")
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    chat_store._store = None
    chat, early = "web:operator", []

    def results():
        return [m["text"] for m in chat_store.get_chat_store().load_messages(chat) if "Two prices fell." in m["text"]]

    finish = AsyncTurnDispatchTracker.finish

    async def finish_slowly(tracker, *request):
        await asyncio.sleep(1.5)
        early.append(results())
        await finish(tracker, *request)

    monkeypatch.setattr(AsyncTurnDispatchTracker, "finish", finish_slowly)

    crons.save_crons([crons.CronJob(id="job-1", name="Preise", schedule="0 9 * * *", task="Preise prüfen",
                                    workspace_id="workspace_admin", delivery_channel="web", delivery_target=chat)])
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    model = model_that_starts_a_job()()
    app = create_app(runtime, AgentOrchestrator(model_client=model), ToolRegistry(filesystem_allowed_roots=[tmp_path]))
    question = {"conversation_id": chat, "text": "Starte den Job job-1", "turn_id": "turn-made-up"}
    with TestClient(app) as client:
        if way == "http":
            assert client.post("/api/chat", json=question).status_code == 200
        else:
            with client.websocket_connect("/ws/chat") as socket:
                socket.send_json(question)
                while socket.receive_json().get("type") != "done":
                    pass
        assert eventually(results, seconds=30)
    assert early and not any(early), "The result was there before the answer"


def test_a_busy_database_after_saving_leaves_no_waiting_card_and_sends_nothing_twice(tmp_path, monkeypatch, telegram_server):
    import sqlite3
    import threading

    from starlette.testclient import TestClient

    from nullion import chat_store, crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from nullion.web_cron_publication import _path

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "false")
    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "task")
    monkeypatch.setenv("NULLION_TELEGRAM_BOT_TOKEN", "made-up")
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", "4242")
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    chat_store._store = None
    chat, held = "web:operator", []
    save = chat_store.ChatStore.save_background_publication

    def save_while_a_checkpoint_begins(store, *args, **facts):
        receipt = save(store, *args, **facts)
        if not held:
            writer = sqlite3.connect(tmp_path / "runtime.db", check_same_thread=False, timeout=10)
            writer.execute("BEGIN IMMEDIATE")
            held.append(writer)
            threading.Timer(3, lambda: (writer.rollback(), writer.close())).start()
        return receipt

    monkeypatch.setattr(chat_store.ChatStore, "save_background_publication", save_while_a_checkpoint_begins)
    crons.save_crons([crons.CronJob(id="job-1", name="Preise", schedule="0 9 * * *", task="Preise prüfen",
                                    workspace_id="workspace_admin", delivery_channel="web", delivery_target=chat)])
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    app = create_app(runtime, AgentOrchestrator(model_client=model_that_starts_a_job()()),
                     ToolRegistry(filesystem_allowed_roots=[tmp_path]))

    def records():
        with sqlite3.connect(_path(tmp_path / "runtime.db")) as db:
            return [status for (status,) in db.execute("SELECT json_extract(payload,'$.status') FROM delivery_outbox")]

    events = []
    with TestClient(app) as client:
        with client.websocket_connect("/ws/chat") as socket:
            socket.send_json({"conversation_id": chat, "text": "Starte den Job job-1", "turn_id": "turn-made-up"})
            while not (events and events[-1].get("type") == "task_status" and events[-1].get("terminal")):
                events.append(socket.receive_json())
        assert held and eventually(lambda: records() == ["published"], seconds=20), records()
        assert eventually(lambda: telegram_server["messages"], seconds=20)
        time.sleep(3)
    assert "Two prices fell." in str([event for event in events if event.get("type") == "background_message"])
    assert events[-1]["text"] == "", events[-1]
    results = [m for m in chat_store.get_chat_store().load_messages(chat) if "Two prices fell." in m["text"]]
    assert len(results) == 1
    assert sum("Two prices fell." in text for _, text, _ in telegram_server["messages"]) == 1
    assert crons.get_cron("job-1").last_result in {"ok", "partial_success"}

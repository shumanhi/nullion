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

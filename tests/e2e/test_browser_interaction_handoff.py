"""Exercise the Telegram follow-up and native Chromium tool boundary."""

import asyncio
import json
import os
import sys
import threading
import time
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply


pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


def test_telegram_showtimes_followup_opens_controls_and_reads_seats(tmp_path, monkeypatch, record_property):
    from telegram import Bot, Message, Update

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import load_settings
    from nullion.plugins.browser_plugin import browser_use_adapter, browser_use_worker, register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.preferences import save_preferences
    from nullion.telegram_app import ChatOperatorService
    from nullion.tools import ToolRegistry

    token = "123456:abcdefghijklmnopqrstuvwxyz"
    for name, value in {
        "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "202",
        "NULLION_TELEGRAM_CHAT_ENABLED": "true",
        "NULLION_TELEGRAM_BOT_TOKEN": token,
        "NULLION_TELEGRAM_STREAMING_ENABLED": "false",
        "NULLION_MEMORY_ENABLED": "false",
        "NULLION_TASK_PLANNER_FEED_MODE": "off",
        "NULLION_CODE_MODE": "on",
        "NULLION_BROWSER_BACKEND": "playwright",
        "NULLION_BROWSER_HEADLESS": "true",
        "NULLION_BROWSER_BLOCK_PRIVATE": "false",
        "NULLION_ENV_FILE": str(tmp_path / ".env"),
    }.items():
        monkeypatch.setenv(name, value)
    runtime = setup_runtime(tmp_path, monkeypatch)
    save_preferences({"outbound_request_mode": "allow_all"})
    monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: sys.executable)
    worker_calls = []

    def slow_worker(task, **kwargs):
        worker_calls.append(task.url)
        time.sleep(2)
        pytest.fail("Native controls should handle this page")

    monkeypatch.setattr(browser_use_worker, "run_isolated_browser_task", slow_worker)
    visits = []
    selections = []
    theaters = {"a": ("18:30", "D14"), "b": ("19:40", "F21")}

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            visits.append(self.path)
            if self.path == "/showtimes":
                body = '<main><a href="/a">Sala A 18:30</a><a href="/b">Sala B 19:40</a></main>'
            elif self.path.startswith("/inventory/"):
                name = self.path.rsplit("/", 1)[-1]
                selections.append(name)
                body = theaters[name][1]
            elif self.path in {"/a", "/b"}:
                name = self.path[1:]
                showtime, _ = theaters[name]
                body = f"""<main><p id="loading">Cargando…</p></main>
                    <script>
                    setTimeout(() => {{
                        document.querySelector("main").innerHTML =
                            '<button type="button">{showtime}</button><p id="seats" hidden></p>';
                        document.querySelector("button").onclick = async () => {{
                            const response = await fetch('/inventory/{name}');
                            const seats = document.querySelector('#seats');
                            seats.textContent = 'Butaca libre: ' + await response.text();
                            seats.hidden = false;
                        }};
                    }}, 600);
                    </script>"""
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(body.encode())

        def log_message(self, *_):
            pass

    source = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    threading.Thread(target=source.serve_forever, daemon=True).start()
    base = f"http://localhost:{source.server_port}"

    def code(names, program, step):
        reply = tool_response("code_mode", {"tool_names": names, "code": program})
        reply["content"][0]["id"] = step
        return reply

    class Model:
        phase = 0
        interactive = False
        error = None
        missing_inventory = None

        def create(self, **kwargs):
            try:
                return self.respond(**kwargs)
            except Exception as error:
                self.error = error
                raise

        def respond(self, **kwargs):
            protocol = workflow_provider_reply(kwargs)
            if protocol is not None:
                return protocol
            if not kwargs.get("tools"):
                return text_response("{}")
            self.phase += 1
            names = (["browser_run_task", "browser_snapshot", "browser_click_id", "browser_extract_text"]
                     if self.interactive else ["browser_read_pages"])
            if self.phase == 1:
                return tool_response("request_tool_scope", {"capabilities": ["web"], "tool_names": names,
                    "required_tool_names": names})
            if self.phase == 2:
                if self.interactive:
                    program = "\n".join([*(f"call_tool('browser_run_task', {{'task': 'Butacas', 'url': {base + '/' + name!r}}})"
                                        for name in theaters), "True"])
                else:
                    program = f"call_tool('browser_read_pages', {{'pages': [{{'url': {base + '/showtimes'!r}}}]}})"
                return code([names[0]], program, "read-pages")
            payload = json.dumps(kwargs["messages"], ensure_ascii=False)
            if self.interactive and self.phase == 3:
                results = (part["text"] for message in reversed(kwargs["messages"])
                    if isinstance(message.get("content"), list)
                    for block in message["content"] if block.get("type") == "tool_result"
                    and block.get("tool_use_id") == "read-pages"
                    for part in block["content"] if part.get("type") == "text"
                )
                latest = next(results, None)
                assert latest is not None, payload[-12000:]
                report, _ = json.JSONDecoder().raw_decode(latest)
                observed = [row for row in report["output"]["operations"] if row["tool_name"] == "browser_run_task"]
                assert len(observed) == 2 and report["output"]["value"] is True
                program = ["results = []"]
                for result, (name, (showtime, _)) in zip(observed, theaters.items(), strict=True):
                    step = result["native_step"]
                    assert step["arguments"]["url"] == base + "/" + name
                    arguments = {**step["arguments"], "ready_text": showtime}
                    program.extend([
                        f"page = call_tool({step['tool_name']!r}, {arguments!r})",
                        "assert page['status'] == 'completed' and page['output']['observation_readiness']['verified']",
                        f"control = [row for row in page['output']['snapshot']['elements'] if row['tag'] == 'button' and "
                        f"{showtime!r} in row['text']][0]",
                        "click = call_tool('browser_click_id', {'element_id': control['element_id']})",
                        "assert click['status'] == 'completed'",
                        "seats = call_tool('browser_extract_text', {'selector': '#seats', 'ready_selector': '#seats'})",
                        "assert seats['status'] == 'completed'",
                        "results.append(seats['output']['text'])",
                    ])
                return code(names[1:], "\n".join([*program, "results"]), "open-showtimes")
            if self.interactive:
                if self.phase != 4 or "D14" not in payload or "F21" not in payload:
                    self.missing_inventory = [
                        (message["role"], [(part.get("type"), part.get("tool_use_id"), part.get("id"))
                                          for part in message["content"]])
                        for message in kwargs["messages"][-12:] if isinstance(message.get("content"), list)
                    ]
                    return text_response("No hay resultados confirmados.")
                return text_response("Sala A: D14. Sala B: F21.")
            assert self.phase == 3 and "18:30" in payload and "19:40" in payload, payload[-5000:]
            return text_response("1. Sala A 18:30\n2. Sala B 19:40")

    model = Model()
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: model)
    runtime.active_tool_registry = registry
    runtime.model_client = model
    service = ChatOperatorService(runtime=runtime, settings=load_settings(), bot_token=token,
        operator_chat_id="202", model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model),
        chat_channels=("telegram",))
    replies = []

    async def reply(message, text, **kwargs):
        replies.append(text)
        return SimpleNamespace(message_id=900 + len(replies))

    async def typing(*args, **kwargs):
        return True

    monkeypatch.setattr(Message, "reply_text", reply)
    monkeypatch.setattr(Bot, "send_chat_action", typing)
    bot = Bot(token)

    async def send(number, text, *, reply_to=None):
        message = {"message_id": number, "date": int(datetime.now(UTC).timestamp()), "text": text,
                   "chat": {"id": 202, "type": "private"},
                   "from": {"id": 202, "is_bot": False, "first_name": "Fixture"}}
        if reply_to is not None:
            message["reply_to_message"] = reply_to
        update = Update.de_json({"update_id": number, "message": message}, bot)
        start = time.monotonic()
        await service.on_message(update, SimpleNamespace(bot=None))
        return time.monotonic() - start

    async def run():
        elapsed_reads = []
        for index, prompt in enumerate(("¿A qué horas dan la película?", "上映時刻は？", "متى تبدأ العروض؟"), 1):
            model.phase = 0
            if index > 1:
                await send(index * 2 - 2, "/new")
            before = len(replies)
            elapsed_reads.append(await send(index * 2 - 1, prompt))
            assert any("18:30" in text and "19:40" in text for text in replies[before:]), replies
        assert visits == ["/showtimes"] * 3 and not selections

        model.interactive = True
        model.phase = 0
        numbered_reply = {"message_id": 900 + len(replies), "date": int(datetime.now(UTC).timestamp()),
                          "text": replies[-1], "chat": {"id": 202, "type": "private"},
                          "from": {"id": 123456, "is_bot": True, "first_name": "Nullion"}}
        elapsed_interaction = await send(6, "1 y 2, las dos.", reply_to=numbered_reply)
        if model.error is not None:
            raise model.error
        turns = runtime.store.list_recent_conversation_events("telegram:202", event_type="conversation.chat_turn")
        assert any("D14" in text and "F21" in text for text in replies), {
            "replies": replies, "visits": visits, "selections": selections, "messages": model.missing_inventory,
            "tools": [(item["tool_name"], item["status"], {key: item["output"][key] for key in
                ("reason", "failures", "operations", "execution_error") if key in item["output"]})
                for item in turns[-1]["tool_results"]],
        }
        assert selections == ["a", "b"]
        actions = [item for item in turns[-1]["tool_results"] if item["tool_name"].startswith("browser_")]
        assert [item["tool_name"] for item in actions] == [
            "browser_run_task", "browser_run_task",
            "browser_snapshot", "browser_click_id", "browser_extract_text",
            "browser_snapshot", "browser_click_id", "browser_extract_text",
        ]
        assert all(item["status"] == "completed" for item in actions)
        assert all("Cargando" in item["output"]["documents"][0]["text"] for item in actions[:2])
        assert not worker_calls
        assert sum(elapsed_reads) / len(elapsed_reads) < 4 and max(elapsed_reads) < 6, elapsed_reads
        assert elapsed_interaction < 10, elapsed_interaction
        record_property("telegram_showtimes_mean_seconds", sum(elapsed_reads) / len(elapsed_reads))
        record_property("telegram_interaction_seconds", elapsed_interaction)

    try:
        asyncio.run(run())
    finally:
        registry.run_cleanup_hooks()
        source.shutdown()
        source.server_close()

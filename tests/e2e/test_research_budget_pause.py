"""The public chat boundary pauses research and continues the same receipts."""
import asyncio
from contextlib import ExitStack
from datetime import UTC, datetime
from types import SimpleNamespace
import json
import os
from urllib.parse import urlsplit

import pytest

from nullion.research_budget import current_budget
from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import displayed_documents, quoted_item, shown_pages, workflow_provider_reply


@pytest.fixture(autouse=True)
def _one_allowance(monkeypatch):
    """These cases are about what happens at the end. Going on before it has its own file, test_going_on_at_a_limit.py."""
    monkeypatch.setattr("nullion.research_budget.MOST_ALLOWANCE", 1)
    # The question only comes when nothing usable came out. How it works then is what these cases show.
    monkeypatch.setattr("nullion.agent_turn.completion._TurnCompletion._reply_at_a_limit", lambda self: None)


pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("prompt,title,remaining,malformed", [
    ("金曜日の上映と購入先を確認", "金曜日の上映時刻は12:50です。", "購入ページを確認", None),
    ("Confirma la hora y el acceso del jardín", "El jardín abre a las 08:30.", "Confirmar la página de reservas", "schema"),
    ("Confirma la hora y el acceso del jardín", "El jardín abre a las 08:30.", "Confirmar la página de reservas", "link"),
    ("قارن مواعيد الحديقة", "الحديقة تفتح الساعة 08:30.", "تحقق من صفحة الحجز", "contended"),
    ("Confirmez l’heure et le lien de réservation", "Le jardin ouvre à 08 h 30.", "Vérifier la page de réservation", "timeout"),
])
def test_one_research_answer_saves_grounded_outcomes_and_resumes_after_restart(
        tmp_path, monkeypatch, prompt, title, remaining, malformed, record_property):
    import time
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    attempts = []
    contended = malformed == "contended"
    if contended:
        import threading
        from nullion import runtime_persistence

        commit = runtime_persistence.checkpoint_pending_approvals

        def contend(store, path, approval_ids, *, timeout_seconds=10, pause_records_by_approval=None):
            if not pause_records_by_approval:
                return commit(store, path, approval_ids, timeout_seconds=timeout_seconds)
            attempts.extend(approval_ids)
            if len(attempts) > 1:
                return commit(store, path, approval_ids, timeout_seconds=timeout_seconds,
                              pause_records_by_approval=pause_records_by_approval)
            ready, release = threading.Event(), threading.Event()

            def competing_writer():
                with runtime_persistence.runtime_store_file_lock(path):
                    ready.set()
                    release.wait(3)

            thread = threading.Thread(target=competing_writer)
            thread.start()
            try:
                assert ready.wait(3)
                return commit(store, path, approval_ids, timeout_seconds=0,
                              pause_records_by_approval=pause_records_by_approval)
            finally:
                release.set()
                thread.join(timeout=3)

        monkeypatch.setattr(runtime_persistence, "checkpoint_pending_approvals", contend)

    timed_out = malformed == "timeout"
    monkeypatch.setenv("NULLION_RESEARCH_MODEL_CALLS", "3")
    monkeypatch.setenv("NULLION_DOCTOR_ENABLED", "true")
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    source = "https://source.example.test/listing"
    destination = "https://source.example.test/reserve"
    invented = "https://source.example.test/invented"
    unsupported_finding = "Réservation disponible sans restriction."
    reads = {}
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])

    def network(invocation):
        url = invocation.arguments["url"]
        assert url not in reads
        reads[url] = invocation.invocation_id
        if url == source:
            runtime.process_conversation_message(conversation_id=cid, chat_id=cid,
                user_message="別の依頼", turn_id="parallel-web-turn", checkpoint=False)
        document = {"url": url, "text": title if url == source else "open"}
        if url == source:
            document["links"] = [{"url": destination, "text": "Reserve"}]
        output = {"result_kind": "browser_page_collection", "documents": [document], "pages": [
            {"requested_url": url, "page_url": url, "status": "completed", "read_kind": "text"}]}
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", output)

    registry.register(ToolSpec("browser_read_pages", "Read matching listings", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",),
        input_schema={"type": "object", "properties": {"url": {"type": "string"}}, "required": ["url"]}), network)
    runtime.active_tool_registry = registry

    def ref(url, field, value):
        if url != source:
            return {"invocation_id": reads[url], "json_pointer": f"/documents/0/{field}", "value": value}
        if field == "text":
            block = (document.get("text_windows") or document["evidence_blocks"])[0]
            return {"evidence_ref": block["evidence_ref"], "quote": value}
        return {"evidence_ref": next((link["evidence_ref"] for link in document["links"]
                                     if link["url"] == value), "E0000000000000000")}

    document = {}

    class Model:
        phases = 0
        error = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            try:
                return self.advance(kwargs)
            except TimeoutError:
                raise
            except Exception as error:
                if self.error is None:
                    self.error = error
                raise

        def advance(self, kwargs):
            self.phases += 1
            def tool(name, args):
                response = call(name, args)
                response["content"][0]["id"] += f"-{self.phases}"
                return response
            if self.phases == 1:
                return tool("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "required_outcomes": [
                        {"id": "time", "description": title}, {"id": "booking", "description": remaining}]})
            if self.phases == 2:
                assert "browser_read_pages" in {row["name"] for row in kwargs["tools"]}, kwargs["system"][-1200:]
                return tool("browser_read_pages", {"url": source})
            if self.phases == 3:
                document.update(displayed_documents(kwargs, reads[source])[0])
                if timed_out:
                    raise TimeoutError("Simulated provider timeout on publication")
            if timed_out:
                # The second try gets the numbered pages. The writer itself names what stays open.
                page, = [key for key, shown in shown_pages(kwargs).items() if title in shown]
                return tool("present_research_answer", {
                    "answer": f"{title} [{page}]\n\n[Reserva]({page}-1) [Directo]({invented})\n\n{remaining}",
                    "outcomes": [
                        {"id": "time", "complete": True, "evidence": [{"page": page, "quote": title}]},
                        {"id": "booking", "complete": False, "evidence": [{"page": page, "quote": unsupported_finding}]}]})
            phase = self.phases
            if phase == 3:
                assert "present_research_answer" in {row["name"] for row in kwargs["tools"]}
                unsupported = ref(source, "links/0/url", invented)
                if malformed == "schema":
                    unsupported = {"invalid": True}
                form = next(row for row in kwargs["tools"] if row["name"] == "present_research_answer")["input_schema"]["properties"]
                return tool("present_research_answer", {
                    # The form for whole pages. The writer names the open part there and not in its answer.
                    **({"outcomes": [{"id": "booking", "complete": False, "still_open": remaining, "evidence": []}]} if "outcomes" in form else {}),
                    "answer": f"{title}\n\n- [Reserva]({destination})" + (
                        f"\n- [Directo]({invented})" if malformed == "link" else ""),
                    "findings": [{"text": f"{title} [Reserva]({destination})", "evidence": [
                        ref(source, "text", title), ref(source, "links/0/url", destination)]},
                        {"text": unsupported_finding, "evidence": [unsupported]}],
                    "outcome_updates": [{"id": "time", "status": "verified", "evidence": [ref(source, "text", title)]},
                        {"id": "booking", "status": "pending"}]})
            if phase == 4:
                assert reads[source] in json.dumps(kwargs["messages"])
                return tool("browser_read_pages", {"url": destination})
            if phase == 5:
                return tool("request_tool_scope", {"capabilities": [], "outcome_updates": [
                    {"id": "booking", "status": "verified", "evidence": [ref(destination, "text", "open")]}]})
            assert phase == 6
            return text(f"{title}\n[Reservas]({destination})")

    model = Model()
    orchestrator = AgentOrchestrator(model_client=model)
    cid = "web:research-reopened"
    with TestClient(create_app(runtime, orchestrator, registry)) as client:
        start = time.monotonic()
        response = client.post("/api/chat", json={"text": prompt, "conversation_id": cid})
        if model.error:
            raise model.error
        elapsed = time.monotonic() - start
        data = response.json()
        if timed_out:
            # A recovered final attempt already delivered the supported answer.
            # It must not be replaced by a budget approval or repeat the read.
            assert data["type"] == "message" and not data.get("approval_id"), data
            assert title in data["text"] and remaining in data["text"]
            assert invented not in data["text"] and unsupported_finding not in data["text"]
            assert "1." not in data["text"], "What a limit left is delivered without a question"
            assert list(reads) == [source] and model.phases == 4
            failures = runtime.store.list_conversation_events(cid, event_types=("conversation.model_failure",))
            assert [row["error_type"] for row in failures] == ["TimeoutError"]
            return
        assert data["type"] == "approval_required", data
        assert destination in data["tool_detail"] and "(not opened)" in data["tool_detail"], data
        assert invented not in data["tool_detail"] and title in data["tool_detail"]
        assert unsupported_finding not in data["tool_detail"]
        assert model.phases == 3 and list(reads) == [source]
        approval_id = data["approval_id"]
        if contended:
            assert attempts == [approval_id, approval_id]
        assert elapsed < 4, elapsed
        record_property("research_pause_seconds", elapsed)

    reopened = bootstrap_persistent_runtime(runtime.checkpoint_path)
    approval = reopened.store.get_approval_request(approval_id)
    assert approval.context["research_budget"]["remaining"] == [remaining]
    saved = reopened.store.get_suspended_turn(approval_id)
    checkpoint = saved.resume_token["research_execution"]
    assert checkpoint["pause"]["findings"] == approval.context["research_budget"]["findings"]
    assert title in checkpoint["pause"]["findings"][0]
    assert checkpoint["pause"]["findings"] == [
        f"{title} [{urlsplit(destination).hostname}]({destination}) (not opened)"]
    outcomes = checkpoint["result"]["workflow_checkpoint"]["outcomes"]
    assert outcomes["time"]["status"] == "verified"
    assert outcomes["time"]["evidence"][0]["invocation_id"] == reads[source]
    assert outcomes["booking"]["status"] == "pending" and not outcomes["booking"]["evidence"]
    source_turn = next(row["turn_id"] for row in reopened.store.list_conversation_events(cid,
        event_types=("conversation.chat_turn",)) if row.get("user_message") == prompt)
    assert source_turn != "parallel-web-turn"
    assert checkpoint["conversation_turn_id"] == source_turn
    with TestClient(create_app(reopened, orchestrator, registry)) as client:
        started = time.monotonic()
        result = client.post(f"/api/approve/{approval_id}", json={"mode": "limit_2x"})
        elapsed = time.monotonic() - started
        assert elapsed < 4, elapsed
        record_property("research_resume_seconds", elapsed)
        if model.error:
            raise model.error
        delivered = result.json()["resume"]
        assert delivered["type"] == "message" and title in delivered["text"] and destination in delivered["text"], delivered
        assert delivered["turn_id"] == source_turn
    assert list(reads) == [source, destination] and model.phases == 6


@pytest.mark.parametrize(("choice", "code_mode", "surface", "normal_approval", "table_mode"), [
    (0, False, "api", False, None), (2, False, "api", False, None), (5, True, "api", False, None),
    (10, False, "api", False, None), (0, True, "web", False, None), (2, True, "web", False, None),
    (2, True, "telegram", False, None),
    pytest.param(2, True, "telegram", False, "button", id="telegram-table-choice-after-button"),
    pytest.param(2, True, "telegram", False, "reply", id="telegram-table-choice-after-number"),
    pytest.param(2, True, "telegram", False, "inline", id="telegram-keeps-explicit-inline-table"),
    pytest.param(2, True, "telegram", False, "edit-fails", id="telegram-table-after-card-edit-fails"),
    pytest.param(2, True, "telegram", False, "superseded", id="telegram-table-after-offer-source-changes"),
    pytest.param(2, False, "api", True, None, id="ordinary-read-approval-keeps-doctor-grant"),
])
def test_research_cap_offers_doctor_budget_and_keeps_source_results(tmp_path, monkeypatch, choice, code_mode, surface,
                                                                  normal_approval, table_mode):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_RESEARCH_MODEL_CALLS", "3")
    monkeypatch.setenv("NULLION_DOCTOR_ENABLED", "true")
    monkeypatch.setenv("NULLION_CODE_MODE", "on" if code_mode else "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    runtime.active_tool_registry = registry
    reads = {}
    execution_principals = set()
    tool_name = "browser_read_pages"
    approval_tool = "read_protected_receipt"
    unrelated_tool = "write_unrelated_fixture"
    approved_reads = []
    prompt = "両方の資料の料金を確認してください。"
    partial = "資料Aは37円です。"
    preview = partial + "\n\n1. 後で調べる\n2. ここで止める"
    choices = ["Continue", "Stop"]
    numbered_choices = [f"{number}. {label}" for number, label in enumerate(choices, 1)]
    final = "資料Aは37円、資料Bは47円です。"
    rows = [[f"資料 {index}", "37" if index % 2 == 0 else "47"] for index in range(24)]
    if table_mode:
        prompt = "資料の料金の一覧表をお願いします。"
        final = "| 資料 | 料金 |\n| --- | --- |\n" + "\n".join(f"| {name} | {price} |" for name, price in rows)

    def fetch(invocation):
        execution_principals.add(invocation.principal_id)
        url = invocation.arguments["url"]
        key = url.rsplit("/", 1)[-1]
        assert key not in reads
        if surface == "telegram" and key == "a":
            runtime.process_conversation_message(conversation_id="telegram:77", chat_id="77",
                user_message="別の依頼", turn_id="parallel-telegram-turn", checkpoint=False)
        price = 37 if key == "a" else 47
        output = {"details": [{"source_page_url": url, "price": price}], "result_kind": "browser_page_collection",
                  "pages": [{"page_url": url, "status": "completed", "read_kind": "detail"}]}
        reads[key] = (invocation.invocation_id, price)
        return ToolResult(invocation.invocation_id, tool_name, "completed", output)

    registry.register(ToolSpec(tool_name, "Read source", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), code_mode_allowed=True, input_schema={"type": "object", "properties": {"url": {"type": "string"}},
                                               "required": ["url"]}), fetch)
    if normal_approval:
        def read_approved(invocation):
            approved_reads.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"approved": True})
        registry.register(ToolSpec(approval_tool, "Read a separate protected record", ToolRiskLevel.HIGH,
            ToolSideEffectClass.READ, True, 3, permission_scope="exact_invocation",
            input_schema={"type": "object", "properties": {}}), read_approved)
        registry.register(ToolSpec(unrelated_tool, "Write unrelated fixture", ToolRiskLevel.LOW,
            ToolSideEffectClass.WRITE, False, 3),
            lambda invocation: pytest.fail("An unrelated tool was invoked"))

    class Model:
        phase = 0
        error = None

        def create(self, **kwargs):
            if (protocol := workflow_provider_reply(kwargs, completion=False)) is not None:
                return protocol
            try:
                return self.advance(kwargs)
            except Exception as error:
                self.error = self.error or error
                raise

        def advance(self, kwargs):
            self.phase += 1
            phase = self.phase - int(normal_approval and self.phase > 5)
            names = {tool["name"] for tool in kwargs.get("tools", ())}

            def request(name, args):
                response = call(name, args)
                response["content"][0]["id"] += f"-{self.phase}"
                return response

            if phase == 1:
                return request("request_tool_scope", {"capabilities": ["web"],
                    "tool_names": [tool_name, approval_tool] if normal_approval else [tool_name],
                    **({"table_delivery": "inline"} if table_mode == "inline" else {}),
                    "required_tool_names": [tool_name], "required_outcomes": [
                        {"id": key, "description": f"資料{key.upper()}の料金"} for key in ("a", "b")]})
            if normal_approval and self.phase == 5:
                assert approval_tool in names
                return request(approval_tool, {})
            if phase in (2, 5):
                if phase == 5:
                    assert ("code_mode" if code_mode else tool_name) in names
                    assert reads["a"][0] in json.dumps(kwargs["messages"])
                    assert '"model_calls": 6' in kwargs["system"]
                    if normal_approval:
                        assert len(approved_reads) == 1
                        assert current_budget().native_calls == 1
                        assert "request_tool_scope" in names and unrelated_tool not in names
                key = "a" if phase == 2 else "b"
                args = {"url": f"https://source.example.test/{key}"}
                if code_mode:
                    action = f"call_tool({tool_name!r}, {args!r})"
                    commands = (
                        "first = " + action + "\nfirst['output']" if phase == 2 else
                        "assert first['output']['details'][0]['price'] == 37\n" + action + "['output']"
                    )
                    return request("code_mode", {"tool_names": [tool_name], "code": commands})
                return request(tool_name, args)
            if phase in (3, 6):
                key = "a" if phase == 3 else "b"
                invocation_id, price = reads[key]
                if phase == 3:
                    from tests.workflow_provider_protocol import displayed_receipt
                    if code_mode:
                        view, = [out["value"] for message in kwargs["messages"] for b in message["content"]
                                 if b.get("type") == "tool_result" and isinstance(b.get("content"), list)
                                 and (out := json.JSONDecoder().raw_decode(b["content"][0]["text"])[0]["output"])
                                 and out.get("value_reference", {}).get("invocation_id") == invocation_id]
                    else:
                        view = displayed_receipt(kwargs, invocation_id)["output"]
                    self.price_id = view["evidence_refs"]["/details/0/price"]
                return request("request_tool_scope", {"capabilities": [], "outcome_updates": [
                    {"id": key, "status": "verified", "evidence": [
                        {"invocation_id": invocation_id, "json_pointer": "/details/0/price", "value": price}]}],
                    **({"table_delivery": "automatic"} if table_mode == "inline" and phase == 6 else {})})
            if phase == 4:
                assert tool_name not in names
                return request("present_research_answer", {"answer": preview, "outcome_updates": [], "findings": [
                    {"text": partial, "evidence": [{"evidence_ref": self.price_id}]}]})
            assert phase == 7
            return text(final)

    model = Model()
    orchestrator = AgentOrchestrator(model_client=model)
    cid = "web:research-budget-pause"
    app = create_app(runtime, orchestrator, registry)
    with ExitStack() as cleanup:
        page = None
        if surface == "web":
            from playwright.sync_api import expect, sync_playwright
            from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port

            server = cleanup.enter_context(_UvicornThread(app, _free_port()))
            playwright = cleanup.enter_context(sync_playwright())
            browser = playwright.chromium.launch(headless=True)
            cleanup.callback(browser.close)
            page = browser.new_page()
            page.goto(server.base_url, wait_until="domcontentloaded")
            page.wait_for_function("() => ws && ws.readyState === WebSocket.OPEN")
            page.locator("#user-input").fill(prompt)
            page.locator("#send-btn").click()
            card = page.locator("#messages .approval-bubble")
            expect(card).to_contain_text("Doctor paused research", timeout=10000)
            expect(card).to_contain_text(partial)
            expect(card).to_contain_text("Nullion reached a call limit with work left to do.")
            expect(card).to_contain_text("Nothing more runs until you choose.")
            expect(card).to_contain_text(partial)
            expect(card).not_to_contain_text("1. 後で調べる")
            expect(card.locator("[data-budget-choice]")).to_have_text(numbered_choices)
            approval_id = card.get_attribute("data-approval-id")
        elif surface == "telegram":
            from nullion import telegram_app
            from nullion.config import load_settings
            from nullion.messaging_adapters import list_platform_delivery_receipts
            from nullion.table_delivery import TableDeliveryScope

            settings = load_settings(env={"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "77",
                "NULLION_TELEGRAM_CHAT_ENABLED": "true",
                "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz"})
            service = telegram_app.ChatOperatorService(runtime=runtime, settings=settings, bot_token="888:fixture",
                operator_chat_id="77", model_client=model, agent_orchestrator=orchestrator)
            delivered = []
            markup = []
            sent_messages = []
            uploaded = []
            superseded_prompts = []

            class Message:
                chat_id = 77
                message_id = 701
                caption = None
                from_user = SimpleNamespace(id=77)
                reply_to_message = None
                text = prompt
                chat = SimpleNamespace(id=77, send_action=lambda **kw: asyncio.sleep(0))

                async def reply_text(self, value, **kwargs):
                    delivered.append(value)
                    if kwargs.get("reply_markup"):
                        markup.append(kwargs["reply_markup"])
                    sent = SimpleNamespace(message_id=800 + len(sent_messages), text=value, chat=self.chat,
                        from_user=SimpleNamespace(id=888, is_bot=True), reply_markup=kwargs.get("reply_markup"),
                        reply_parameters=kwargs.get("reply_parameters"))
                    sent_messages.append(sent)
                    if table_mode == "superseded" and "The results table has 24 rows" in value:
                        # Another request keeps the offer (test_telegram_table_delivery). A fresh start ends it.
                        runtime.store.add_conversation_event({"conversation_id": "telegram:77",
                            "event_type": "conversation.session_reset", "event_id": "fresh-start",
                            "created_at": datetime.now(UTC).isoformat()})
                    return sent

                async def reply_document(self, document, **kwargs):
                    uploaded.append((document.name, document.read()))
                    return SimpleNamespace(message_id=900)

                async def edit_text(self, value, **kwargs):
                    if table_mode == "edit-fails" and self.reply_markup:
                        self.reply_markup = None
                        raise RuntimeError("Telegram rejected the approval-card edit")
                    delivered.append(value)

                def get_bot(self):
                    async def edit_message_text(**kwargs):
                        superseded_prompts.append(kwargs["message_id"])

                    return SimpleNamespace(edit_message_text=edit_message_text)

            bot = SimpleNamespace(id=888)
            first_message = Message()
            asyncio.run(service.on_message(SimpleNamespace(message=first_message, update_id=701),
                SimpleNamespace(bot=bot)))
            if model.error:
                raise model.error
            card_text = next(message for message in delivered if "Doctor paused research" in message)
            assert "Nullion reached a call limit with work left to do." in card_text
            assert "Nothing more runs until you choose." in card_text
            assert "1. 後で調べる" not in card_text and "2. ここで止める" not in card_text
            assert [line for line in card_text.splitlines() if line[:1].isdigit() and line[1:3] == ". "] == numbered_choices
            assert partial in card_text and "`" not in card_text
            assert markup
            approval_id = next(row.approval_id for row in runtime.store.list_approval_requests()
                if (row.context or {}).get("research_budget"))
        else:
            client = cleanup.enter_context(TestClient(app))
            first = client.post("/api/chat", json={"text": prompt, "conversation_id": cid})
            if model.error:
                raise model.error
            paused = first.json()
            assert paused["type"] == "approval_required", paused
            assert paused["budget_kind"] == "research" and "Doctor paused research" in paused["text"]
            assert partial in paused["tool_detail"] and "資料Bの料金" in paused["tool_detail"]
            assert "Nullion reached a call limit" in paused["display_copy"] and paused["display_choices"] == choices
            approval_id = paused["approval_id"]
        saved = runtime.store.get_suspended_turn(approval_id)
        assert saved and saved.resume_token["research_execution"]["result"]["tool_results"]
        if surface == "telegram":
            assert saved.resume_token["research_execution"]["conversation_turn_id"] == "telegram-update:701"
        assert set(reads) == {"a"}
        actions = [row for row in runtime.store.list_doctor_actions() if row["recommendation_code"] == "research_budget_paused"]
        assert len(actions) == 1 and actions[0]["status"] == "pending"
        if page:
            assert page.request.get(f"{server.base_url}/api/status?full=1").ok
            assert runtime.store._memory_checkpoint_path == runtime.checkpoint_path
            page.locator("#user-input").fill("1" if choice else "2")
            endpoint = "approve" if choice else "reject"
            with page.expect_response(lambda reply: f"/api/{endpoint}/{approval_id}" in reply.url, timeout=10000):
                page.locator("#send-btn").click()
            expected = final if choice else "Stopped."
            expect(page.locator("#messages")).to_contain_text(expected, timeout=10000)
            assert set(reads) == ({"a", "b"} if choice else {"a"})
            assert model.phase == (7 if choice else 4)
        elif surface == "telegram":
            card = Message()
            card.message_id = 800
            card.from_user = SimpleNamespace(id=888, is_bot=True)
            card.reply_markup = markup[-1]
            assert [button.text for row in card.reply_markup.inline_keyboard for button in row] == choices
            if table_mode in {"button", "edit-fails", "superseded"}:
                async def answer_callback(value, **kwargs):
                    assert value != "Already handled"

                tap = SimpleNamespace(message=card, from_user=first_message.from_user, answer=answer_callback,
                    data=card.reply_markup.inline_keyboard[0][0].callback_data)
                if table_mode == "button":
                    other_chat = Message()
                    other_chat.chat = SimpleNamespace(id=88, send_action=lambda **kw: asyncio.sleep(0))
                    alerts = []

                    async def other_chat_notice(value, **kwargs):
                        alerts.append(value)

                    forwarded_tap = SimpleNamespace(message=other_chat, from_user=first_message.from_user,
                        answer=other_chat_notice, data=tap.data)
                    before = len(delivered)
                    asyncio.run(service.on_callback_query(SimpleNamespace(callback_query=forwarded_tap, update_id=705),
                        SimpleNamespace(bot=bot)))
                    assert alerts == ["Resume this research from its original Telegram chat."]
                    assert len(delivered) == before
                    assert runtime.store.get_suspended_turn(approval_id) is not None
                    assert runtime.store.get_approval_request(approval_id).status.value == "pending"
                asyncio.run(service.on_callback_query(SimpleNamespace(callback_query=tap, update_id=703),
                    SimpleNamespace(bot=bot)))
            else:
                reply = Message()
                reply.message_id = 703
                reply.text = "1"
                reply.reply_to_message = card
                asyncio.run(service.on_message(SimpleNamespace(message=reply, update_id=703), SimpleNamespace(bot=bot)))
            if model.error:
                raise model.error
            resume_reply = sent_messages[-1]
            assert resume_reply.reply_parameters.message_id == first_message.message_id
            assert resume_reply.reply_parameters.allow_sending_without_reply is True
            assert all("`" not in message for message in delivered if "Continuing with" in message)
            assert set(reads) == {"a", "b"} and model.phase == 7
            terminal = next(row for row in runtime.store.list_conversation_events("telegram:77",
                event_types=("conversation.chat_turn",)) if row.get("history_state") == "terminal"
                and (row.get("approval_resume") or {}).get("approval_id") == approval_id)
            assert terminal["turn_id"] == "telegram-update:701"
            assert runtime.store.get_conversation_turn("parallel-telegram-turn").user_message == "別の依頼"
            scope = TableDeliveryScope("telegram", "77", "77")

            def table_offer():
                return runtime.store.latest_conversation_event_after_reset("telegram:77", scope.event_type())

            if table_mode in {"button", "reply", "edit-fails"}:
                import csv
                from io import StringIO

                offer, = [message for message in sent_messages if "The results table has 24 rows" in message.text]
                assert "3. CSV file" in offer.text and not uploaded
                assert not any("資料 23" in message for message in delivered)
                assert table_offer()["message_id"] == str(offer.message_id)
                assert table_offer()["source_turn_id"] == terminal["turn_id"]
                selection = Message()
                selection.message_id = 704
                selection.text = "3"
                selection.reply_to_message = offer
                asyncio.run(service.on_message(SimpleNamespace(message=selection, update_id=704),
                    SimpleNamespace(bot=bot)))
                assert model.phase == 7
                (filename, data), = uploaded
                assert filename.endswith("results-table.csv")
                assert list(csv.reader(StringIO(data.decode()))) == [["資料", "料金"], *rows]
                assert table_offer()["status"] == "delivered"
                receipts = {receipt["request_id"]: receipt for receipt in list_platform_delivery_receipts()}
                assert receipts["telegram-update:703"]["message_id"] == str(offer.message_id)
                assert receipts["telegram-update:704"]["attachment_count"] == 1
            else:
                expected = "資料 23" if table_mode in {"inline", "superseded"} else final
                assert any(expected in message for message in delivered), delivered
                assert table_offer() is None and not uploaded
                if table_mode == "superseded":
                    offer, = [message for message in sent_messages if "The results table has 24 rows" in message.text]
                    assert superseded_prompts == [offer.message_id]
        elif choice:
            response = client.post(f"/api/approve/{approval_id}", json={"mode": f"limit_{choice}x"})
            if model.error:
                raise model.error
            if normal_approval:
                paused_again = response.json()["resume"]
                assert paused_again["type"] == "approval_required", response.text
                normal_approval_id = paused_again["approval_id"]
                suspended = runtime.store.get_suspended_turn(normal_approval_id)
                pending = suspended.pending_tool_calls[0]
                assert pending["work_usage"]["research_approved_model_calls"] == 6 and not approved_reads
                allowed = pending["research_scope"]["allowed_tools"]
                assert {"request_tool_scope", tool_name, approval_tool} <= set(allowed)
                assert unrelated_tool not in allowed
                assert set(allowed) <= set(saved.resume_token["research_execution"]["pause"]["allowed_tools"])
                response = client.post(f"/api/approve/{normal_approval_id}", json={"mode": "once"})
                if model.error:
                    raise model.error
                assert len(approved_reads) == 1
            assert final in json.dumps(response.json(), ensure_ascii=False), response.text
            assert set(reads) == {"a", "b"} and model.phase == 7 + int(normal_approval)
            repeated = client.post(f"/api/approve/{approval_id}", json={"mode": f"limit_{choice}x"})
            assert repeated.json().get("already_handled") is True
        else:
            response = client.post(f"/api/reject/{approval_id}")
            assert partial in response.json()["confirmation_text"]
            assert set(reads) == {"a"} and model.phase == 4
        assert runtime.store.get_suspended_turn(approval_id) is None
        assert len(execution_principals) == 1
        action = runtime.store.get_doctor_action(actions[0]["action_id"])
        assert action["status"] == ("completed" if choice else "cancelled")


@pytest.mark.parametrize(("decision", "surface"), [
    ("continue", "web"), ("stop", "web"), ("legacy", "web"), ("tool-continue", "web"),
    ("tool-deny", "web"), ("native-read", "web"), ("tool-continue", "telegram"),
    ("after-text", "web"), ("after-action", "web"), ("inspect-scoped", "web"), ("recheck", "web"), ("unconfirmed", "web"),
    ("late-text", "web"),
])
def test_doctor_holds_the_live_chromium_tab_until_decision(tmp_path, monkeypatch, decision, surface, work_states):
    from dataclasses import replace
    from datetime import UTC, datetime
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import sys
    import threading

    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_use_adapter, register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app
    from nullion.workflow_recovery import fingerprint

    runtime = isolate(tmp_path, monkeypatch)
    needs_snapshot = decision in {"after-text", "after-action"}
    inspect_scoped = decision == "inspect-scoped"
    # An action without observe_after is a write, not a source read.
    recheck = decision in {"recheck", "unconfirmed"}
    native_limit = 5 if decision == "after-text" or recheck else 3
    for key, value in {
        "NULLION_BROWSER_BACKEND": "playwright", "NULLION_BROWSER_HEADLESS": "true",
        "NULLION_BROWSER_BLOCK_PRIVATE": "false", "NULLION_CODE_MODE": "on",
        "NULLION_RESEARCH_TOOL_CALLS": str(native_limit), "NULLION_RESEARCH_MODEL_CALLS": "8",
        "NULLION_DOCTOR_ENABLED": "true",
        "NULLION_TASK_DECOMPOSITION_ENABLED": "0",
    }.items():
        monkeypatch.setenv(key, value)
    save_preferences({"outbound_request_mode": "allow_all"})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        "public-read", GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
        PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    runtime.active_tool_registry = registry
    visits = []
    partial = "窓口に着きました。時間を確認中です。"
    final = "空き時間は14時20分です。"

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/catalog":
                body = '<main><a href="/counter">予約窓口</a></main>'
            elif self.path == "/counter":
                visits.append(self.path)
                body = """<main><button>窓口を開く</button></main>
                <script>
                const main = document.querySelector("main");
                main.querySelector("button").onclick = () => {
                    main.innerHTML = "<button>空き時間を確認</button>";
                    main.querySelector("button").onclick = () => main.innerHTML = "<p>14時20分</p>";
                };
                </script>"""
                if decision == "unconfirmed":
                    body = body.replace("<button>空き時間を確認</button>", "<button>戻る</button>")
                elif recheck:
                    body = body.replace("<button>空き時間を確認</button>",
                                        "<h1>緑の相談室</h1><p>14時20分</p><button>戻る</button>")
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(body.encode())

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://localhost:{server.server_port}/catalog"
    entry_tool, click_tool = "browser_run_task", "browser_click_id"
    approval_tool = "read_protected_record"
    needs_tool_approval = decision in {"tool-continue", "tool-deny", "native-read"}
    approved_calls = []

    if needs_tool_approval:
        def read_protected_record(invocation):
            approved_calls.append(invocation.arguments["record"])
            return ToolResult(invocation.invocation_id, approval_tool, "completed", {"record": 42})

        registry.register(ToolSpec(approval_tool, "Read a protected record", ToolRiskLevel.HIGH,
            ToolSideEffectClass.READ, True, 3, permission_scope="exact_invocation",
            code_mode_allowed=decision != "native-read", input_schema={"type": "object", "properties": {"record": {"type": "integer"}}, "required": ["record"]}),
            read_protected_record)


    class Provider:
        phase = 0
        resumed = 0
        approved = False
        error = None

        def create(self, **kwargs):
            if (protocol := workflow_provider_reply(kwargs, completion=False)) is not None:
                return protocol
            try:
                return self.advance(kwargs)
            except Exception as error:
                self.error = self.error or error
                raise

        def advance(self, kwargs):
            if self.approved:
                self.resumed += 1
            else:
                self.phase += 1

            def request(name, arguments):
                response = call(name, arguments)
                stage = f"resume-{self.resumed}" if self.approved else f"step-{self.phase}"
                response["content"][0]["id"] = f"pause-{stage}"
                return response

            if not self.approved and self.phase == 1:
                names = ["browser_read_pages", entry_tool, "browser_snapshot" if inspect_scoped else click_tool]
                if needs_snapshot or recheck:
                    names.extend(["browser_extract_text", "browser_snapshot"])
                if needs_tool_approval:
                    names.append(approval_tool)
                return request("request_tool_scope", {"capabilities": ["web"], "tool_names": names,
                    **({"research_effort": "standard", "evidence_policy": "fresh"}
                       if needs_snapshot or inspect_scoped or recheck else {}),
                    "required_tool_names": [entry_tool], "required_outcomes": [
                        {"id": "time", "description": "窓口の空き時間", **({"itemized": {
                            "fields": [{"id": "open", "label": "空き時間", "kind": "fact"}]}} if recheck else {})}]})
            if not self.approved and self.phase == 2:
                program = (
                    f"catalog = call_tool('browser_read_pages', {{'pages':[{{'url':{url!r},'read_kind':'text'}}]}})\n"
                    "entry = [link['url'] for doc in catalog['output']['documents'] for link in doc['links'] "
                    "if link['url'].endswith('/counter')][0]\n"
                    "opened = call_tool('browser_run_task', {'url':entry,'task':'空き時間',"
                    "'execution_kind':'native_controls','ready_text':'窓口を開く'})\nopened['output']"
                )
                return request("code_mode", {"tool_names": ["browser_read_pages", entry_tool], "code": program})
            if not self.approved and inspect_scoped and self.phase == 3:
                return request("request_tool_scope", {"capabilities": ["web"],
                    "tool_names": [entry_tool, "browser_snapshot", click_tool], "required_tool_names": [entry_tool]})
            if not self.approved and inspect_scoped and self.phase == 4:
                return request("code_mode", {"tool_names": ["inspect_retained_evidence"], "code":
                    "call_tool('inspect_retained_evidence', {'requests':[{'invocation_id':opened['invocation_id'],"
                    "'json_pointer':'/snapshot'}]})"})
            extra_steps = 2 if inspect_scoped else 0
            if not self.approved and self.phase == 3 + extra_steps:
                if inspect_scoped:
                    assert "code_mode" in {tool["name"] for tool in kwargs["tools"]}
                capture = next(row for message in reversed(kwargs["messages"])
                    if isinstance(message.get("content"), list)
                    for row in message["content"] if row.get("type") == "tool_result"
                    and row.get("tool_use_id") == "pause-step-2")
                receipt = json.JSONDecoder().raw_decode(capture["content"][0]["text"])[0]
                if receipt["status"] != "completed":
                    raise AssertionError(json.dumps(receipt, ensure_ascii=False))
                program = (
                    "opened = opened['output']\n"
                    "session = opened['session_id']\n"
                    "element = [row['element_id'] for row in opened['snapshot']['elements'] "
                    "if row['text']=='窓口を開く'][0]\n"
                    "args = {'session_id':session,'element_id':element}\n"
                )
                names = [click_tool]
                if recheck:
                    program += "args['observe_after'] = {'ready_text':'空き時間を確認', 'timeout_seconds':0.25}\n"
                elif decision != "after-action":
                    program += "args['observe_after'] = {'ready_text':'空き時間を確認'}\n"
                program += "entered = call_tool('browser_click_id', args)\nassert entered['output']['session_id'] == session\n"
                if decision == "after-text":
                    names.append("browser_extract_text")
                    program += "read = call_tool('browser_extract_text', {'session_id':session})\nassert '空き時間を確認' in read['output']['text']\n"
                return request("code_mode", {"tool_names": names, "code": program + "entered['output']"})
            if recheck:
                if self.phase == 4:
                    # The click reached its destination, but the requested landmark never appeared.
                    return text("窓口を確認しました。")
                assert self.phase == 5
                assert "present_research_answer" in {tool["name"] for tool in kwargs["tools"]}
                if decision == "unconfirmed":
                    return request("present_research_answer", {"items": []})
                return request("present_research_answer", {"items": [
                    quoted_item(kwargs, "time", "緑の相談室", open="14時20分")]})
            if not self.approved and self.phase == 4 and needs_snapshot:
                assert "code_mode" in {tool["name"] for tool in kwargs["tools"]}
                return request("code_mode", {"tool_names": ["browser_snapshot"], "code":
                    "entered = call_tool('browser_snapshot', {'session_id': session})\nentered['output']"})
            if not self.approved and self.phase == 4 + needs_snapshot + extra_steps:
                # The allowance is used up, so the writer gets the pages as they look now.
                assert current_budget().native_calls == native_limit
                pages = "\n".join(shown_pages(kwargs).values())
                assert "空き時間を確認" in pages and "14時20分" not in pages
                return text(partial)
            if not self.approved:
                return text(partial)
            if self.resumed == 1 and decision == "legacy":
                assert "previously open browser tabs are no longer available" in json.dumps(kwargs["messages"])
                return text(partial)
            if self.resumed == 1 and decision == "native-read":
                return request(approval_tool, {"record": 42})
            click_phase = 2 if decision in {"legacy", "native-read"} else 1
            if self.resumed == click_phase:
                program = ""
                if needs_tool_approval and decision != "native-read":
                    program = "protected = call_tool('read_protected_record', {'record':42})\n"
                if decision == "legacy":
                    context = next(row["text"] for message in reversed(kwargs["messages"])
                        if isinstance(message.get("content"), list)
                        for row in message["content"] if row.get("type") == "text"
                        and row.get("text", "").startswith("Request completion state: "))
                    assert "live_browser_continuations" not in context
                    program = (
                        "reopened = call_tool('browser_run_task', {'url':entry,'task':'空き時間',"
                        "'execution_kind':'native_controls','ready_text':'窓口を開く'})['output']\n"
                        "assert reopened['session_id'] != session\n"
                        "session = reopened['session_id']\n"
                        "element = [row['element_id'] for row in reopened['snapshot']['elements'] "
                        "if row['text']=='窓口を開く'][0]\n"
                        "entered = call_tool('browser_click_id', {'session_id':session,'element_id':element,"
                        "'observe_after':{'ready_text':'空き時間を確認'}})\n"
                    )
                if decision == "native-read":
                    # Continuing must bring back the open tab and its controls.
                    capture = next(row for message in reversed(kwargs["messages"])
                        if isinstance(message.get("content"), list)
                        for row in message["content"] if row.get("type") == "tool_result"
                        and row.get("tool_use_id") == "pause-step-3")
                    opened = json.JSONDecoder().raw_decode(capture["content"][0]["text"])[0]["output"]["value"]
                    element = next(row["element_id"] for row in opened["snapshot"]["elements"]
                        if row["text"] == "空き時間を確認")
                    program += f"session = {opened['session_id']!r}\nelement = {element!r}\n"
                else:
                    program += (
                        "assert entered['output']['session_id'] == session\n"
                        "element = [row['element_id'] for row in entered['output']['snapshot']['elements'] "
                        "if row['text']=='空き時間を確認'][0]\n"
                    )
                program += (
                    "observed = call_tool('browser_click_id', {'session_id':session,'element_id':element,"
                    "'observe_after':{'ready_text':'14時20分'}})\n"
                    "assert observed['output']['session_id'] == session\n"
                    "{'native': observed['invocation_id'], 'fact': observed['output']['snapshot']['page_text_excerpt']}"
                )
                if decision == "late-text":
                    program = program.replace("'ready_text':'14時20分'", "'ready_text':'残席', 'timeout_seconds':0.25")
                    program += "\nassert observed['output']['observation_readiness']['reason'] == 'source_not_ready'\n"
                    program += "{'native': observed['invocation_id'], 'fact': observed['output']['snapshot']['page_text_excerpt']}"
                names = [entry_tool, click_tool] if decision == "legacy" else [click_tool]
                if needs_tool_approval and decision != "native-read":
                    names.append(approval_tool)
                return request("code_mode", {"tool_names": names, "code": program})
            if self.resumed == click_phase + 1:
                capture = next(row for message in reversed(kwargs["messages"])
                    if isinstance(message.get("content"), list)
                    for row in message["content"] if row.get("type") == "tool_result"
                    and row.get("tool_use_id") == f"pause-resume-{click_phase}")
                receipt = json.JSONDecoder().raw_decode(capture["content"][0]["text"])[0]
                evidence = receipt["output"]["value"]
                assert "14時20分" in evidence["fact"]
                return request("request_tool_scope", {"capabilities": [], "outcome_updates": [{
                    "id": "time", "status": "verified", "evidence": [{
                        "invocation_id": evidence["native"], "json_pointer": "/snapshot/page_text_excerpt",
                        "value": evidence["fact"]}]}]})
            return text(final)

    model = Provider()
    monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: sys.executable)
    # Both ingestion and execution must use this test's loopback policy,
    # independent of which earlier fixture first used the process default.
    from nullion.plugins.browser_plugin import browser_policy
    policy = BrowserPolicy()
    monkeypatch.setattr(browser_policy, "_default_policy", policy)
    register_browser_tools(registry, policy=policy, model_client_getter=lambda: model)
    browser = registry.get_resumable_resource("browser_plugin")
    orchestrator = AgentOrchestrator(model_client=model)
    app = create_app(runtime, orchestrator, registry)
    prompt = f"{url} この窓口の空き時間を調べて"
    if surface == "telegram":
        from nullion import telegram_app
        from nullion.config import load_settings

        settings = load_settings(env={"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "77",
            "NULLION_TELEGRAM_CHAT_ENABLED": "true",
            "NULLION_TELEGRAM_BOT_TOKEN": "888:abcdefghijklmnopqrstuvwxyz"})
        service = telegram_app.ChatOperatorService(runtime=runtime, settings=settings, bot_token="888:fixture",
            operator_chat_id="77", model_client=model, agent_orchestrator=orchestrator)
        bot = SimpleNamespace(id=888)
        cards = {}
        delivered = []

        class Message:
            chat_id = 77
            caption = None
            from_user = SimpleNamespace(id=77)
            reply_to_message = None
            chat = SimpleNamespace(id=77, send_action=lambda **kw: asyncio.sleep(0))

            async def reply_text(self, value, **kwargs):
                delivered.append(value)
                message_id = 900 + len(delivered)
                if markup := kwargs.get("reply_markup"):
                    for row in markup.inline_keyboard:
                        for button in row:
                            parsed = telegram_app._parse_callback_data(button.callback_data)
                            if parsed and parsed[0] == "approval":
                                cards[parsed[2]] = (message_id, markup)
                return SimpleNamespace(message_id=message_id)

            async def edit_text(self, value, **kwargs):
                delivered.append(value)

        def telegram_send(message_id, user_text, reply_to=None):
            message = Message()
            message.message_id = message_id
            message.text = user_text
            message.reply_to_message = reply_to
            asyncio.run(service.on_message(SimpleNamespace(message=message, update_id=message_id),
                SimpleNamespace(bot=bot)))
            if model.error:
                raise model.error

        def telegram_choose(approval_id, action, message_id):
            card = Message()
            card.message_id, card.reply_markup = cards[approval_id]
            card.from_user = SimpleNamespace(id=888, is_bot=True)
            actions = [telegram_app._parse_callback_data(button.callback_data)[1]
                for row in card.reply_markup.inline_keyboard for button in row]
            telegram_send(message_id, str(actions.index(action) + 1), card)

    with ExitStack() as cleanup:
        cleanup.callback(server.server_close)
        cleanup.callback(server.shutdown)
        cleanup.callback(browser.close_tracked_sessions)
        client = cleanup.enter_context(TestClient(app))
        if surface == "telegram":
            telegram_send(701, prompt)
            assert any("Doctor paused research" in message for message in delivered), delivered
            approval_id = next(row.approval_id for row in runtime.store.list_approval_requests()
                if (row.context or {}).get("research_budget"))
        else:
            first = client.post("/api/chat", json={"text": prompt, "conversation_id": "web:doctor-browser-tab"})
            if model.error:
                raise model.error
            pause = first.json()
            if decision == "unconfirmed":
                assert first.status_code == 200 and "expected page update" in pause["text"], pause
                assert "14時20分" not in pause["text"] and len(visits) == 1
                return
            if recheck:
                assert first.status_code == 200 and "14時20分" in pause["text"] and "緑の相談室" in pause["text"], pause
                turn = next(row for row in runtime.store.list_conversation_events("web:doctor-browser-tab")
                            if row["event_type"] == "conversation.chat_turn")
                click, = [r for r in turn["tool_results"] if r["tool_name"] == click_tool]
                capture, = [r for r in turn["tool_results"] if r["tool_name"] == "browser_snapshot"]
                assert click["output"]["observation_readiness"]["reason"] == "source_not_ready"
                assert click["output"]["session_id"] == capture["output"]["session_id"]
                # The answer must stand on the second look, not on the unconfirmed click.
                evidence = work_states["web:doctor-browser-tab"]["outcomes"]["time"]["evidence"]
                assert evidence and {row["invocation_id"] for row in evidence} == {capture["invocation_id"]}
                assert turn["response_fulfilled"] is True and len(visits) == 1
                return
            assert pause["type"] == "approval_required" and "窓口に着きました" not in pause["tool_detail"], pause
            approval_id = pause["approval_id"]
        assert len(visits) == 1
        saved = runtime.store.get_suspended_turn(approval_id)
        binding = saved.resume_token["research_execution"]["pause"]["browser_session"]
        assert set(browser._sessions_by_scope) == {binding["lease_id"]}
        model.session, = {row["output"]["session_id"] for row in
                          saved.resume_token["research_execution"]["result"]["tool_results"]
                          if row["tool_name"] == click_tool}
        assert model.session in browser._sessions_by_scope[binding["lease_id"]]
        if decision == "legacy":
            from nullion.runtime_persistence import checkpoint_pending_approvals

            browser.close_paused_lease(binding["lease_id"])
            checkpoint = saved.resume_token["research_execution"]
            checkpoint["pause"].pop("browser_session")
            approval = runtime.store.get_approval_request(approval_id)
            runtime.store.add_approval_request(replace(approval, context={**approval.context,
                "research_checkpoint_binding": fingerprint(checkpoint)}))
            runtime.store.add_suspended_turn(saved)
            checkpoint_pending_approvals(runtime.store, runtime.checkpoint_path, [approval_id])
        if decision != "stop":
            model.approved = True
            if surface == "telegram":
                telegram_choose(approval_id, "extend_limit_1x", 703)
                action_id = next(key for key in cards if key != approval_id)
            else:
                response = client.post(f"/api/approve/{approval_id}", json={"mode": "limit_2x"})
                if model.error:
                    raise model.error
                if needs_tool_approval:
                    pause_again = response.json()["resume"]
                    assert pause_again["type"] == "approval_required", response.text
                    action_id = pause_again["approval_id"]
            if needs_tool_approval:
                assert not approved_calls
                action = runtime.store.get_suspended_turn(action_id)
                checkpoint = action.pending_tool_calls[0]["_browser_approval_checkpoint"]
                assert checkpoint["approval_id"] == action_id and checkpoint["lease_id"] != binding["lease_id"]
                assert set(browser._sessions_by_scope) == {checkpoint["lease_id"]}
                assert model.session in browser._sessions_by_scope[checkpoint["lease_id"]]
                if decision == "tool-deny":
                    rejected = client.post(f"/api/reject/{action_id}")
                    assert rejected.json()["ok"] and not approved_calls
                elif surface == "telegram":
                    telegram_choose(action_id, "allow_once", 705)
                    assert approved_calls == [42]
                else:
                    response = client.post(f"/api/approve/{action_id}", json={"mode": "once"})
                    if model.error:
                        raise model.error
                    assert approved_calls == [42]
            if decision != "tool-deny":
                rendered = "\n".join(delivered) if surface == "telegram" else json.dumps(response.json(), ensure_ascii=False)
                assert final in rendered, rendered
                assert model.resumed >= 3
        else:
            response = client.post(f"/api/reject/{approval_id}")
            assert response.json()["ok"] and model.resumed == 0, response.text
        assert len(visits) == (2 if decision == "legacy" else 1)
        assert not browser._sessions_by_scope and not browser._paused_leases
        assert runtime.store.get_suspended_turn(approval_id) is None


def test_research_budget_delivers_the_grounded_draft_when_it_is_the_only_output(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_RESEARCH_MODEL_CALLS", "3")
    monkeypatch.setenv("NULLION_DOCTOR_ENABLED", "true")
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    url = "https://source.example.test/programme"
    title = "Alborada llegó al catálogo el 29 de noviembre."
    source_text = title + " La página incluye notas editoriales del estreno." * 18
    popularity = "Confirmar la clasificación de audiencia"
    reads = []
    registry = ToolRegistry()

    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "completed_pages": 1,
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url}],
            "documents": [{"url": url, "text": source_text, "links": []}],
        })

    registry.register(ToolSpec("browser_read_pages", "Read an opened title page", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",),
        input_schema={"type": "object", "properties": {"url": {"type": "string"}}, "required": ["url"]}), read)
    runtime.active_tool_registry = registry

    class Model:
        steps = 0

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "research_effort": "standard",
                    "required_outcomes": [{"id": "title", "description": "Título y estreno"},
                                          {"id": "popularity", "description": popularity}]})
            if self.steps == 2:
                return call("browser_read_pages", {"url": url})
            doc, = displayed_documents(kwargs, reads[0])
            block = (doc.get("text_windows") or doc["evidence_blocks"])[0]
            return call("present_research_answer", {"answer": title, "outcome_updates": [{
                "id": "title", "status": "verified", "evidence": [{"evidence_ref": block["evidence_ref"]}]}]})

    model = Model()
    conversation = "web:publish-draft-at-research-limit"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": conversation,
            "text": "Recomienda un documental reciente y confirma su popularidad."})
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["type"] == "message" and not data.get("approval_id"), data
    assert title in data["text"] and popularity in data["text"], data
    assert len(reads) == 1 and model.steps == 3
    events = runtime.store.list_conversation_events(conversation)
    budget = next(row for row in events if row["event_type"] == "conversation.research_budget")
    assert budget["reason"] == "model_call_limit"
    delivered = next(row for row in events if row["event_type"] == "conversation.chat_turn")
    assert delivered["response_fulfilled"] is False

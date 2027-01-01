"""Live tracking through real chat, SQLite, workers, browser and alert delivery.

The model and a synthetic external observation endpoint are the only fakes.
"""

from tests.workflow_provider_protocol import workflow_provider_reply, fixture_action_acknowledgement
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time
from types import SimpleNamespace
from urllib.request import urlopen

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E"
)


def text(value):
    return {"stop_reason": "end_turn", "content": [{"type": "text", "text": value}]}


def use(name, args):
    # These pre-existing scenarios exercise first-match contracts explicitly.
    # Continuous defaults and repeated changes have their own route/worker E2E.
    if name == 'create_live_tracker':
        args = {'stop_after_match': True, **args}
    return {
        "stop_reason": "tool_use",
        "content": [{"type": "tool_use", "id": name, "name": name, "input": args}],
    }


@pytest.fixture
def live_fixture(tmp_path, monkeypatch):
    from nullion import chat_store, crons
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import (
        ToolRegistry,
        ToolSpec,
        ToolRiskLevel,
        ToolSideEffectClass,
        ToolResult,
        register_cron_tools,
    )
    from nullion.live_tracking_tools import register_live_tracker_tools
    from nullion.agent_orchestrator import AgentOrchestrator

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "false")
    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "off")
    monkeypatch.setenv("NULLION_ACTIVITY_TRACE_ENABLED", "false")
    chat_store._store = None
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    state = SimpleNamespace(
        available=False,
        slot=None,
        reads=0,
        hold=False,
        entered=threading.Event(),
        release=threading.Event(),
        extra={},
    )

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            state.reads += 1
            if state.hold:
                state.entered.set()
                assert state.release.wait(20)
            body = json.dumps(
                {"available": state.available, "slot": state.slot, **state.extra}
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, *args):
            pass

    source = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    threading.Thread(target=source.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{source.server_port}/observation"
    registry = ToolRegistry()

    def read(inv):
        with urlopen(inv.arguments["url"], timeout=15) as response:
            output = json.load(response)
        return ToolResult(inv.invocation_id, inv.tool_name, "completed", output)

    registry.register(
        ToolSpec(
            "observation_read",
            "Read a narrow public observation",
            ToolRiskLevel.LOW,
            ToolSideEffectClass.READ,
            False,
            15,
            capability_tags=("public_web",),
            observation_setup_tools=("observation_wait",),
        ),
        read,
    )
    register_cron_tools(registry)
    register_live_tracker_tools(registry)
    runtime.active_tool_registry = registry

    class Model:
        mode = "live"
        prepared = False
        created = False
        semantic = False
        quote_evidence = False
        hold_on_create = False
        duration = 90
        interval = 5
        bad_pointer = False
        bad_attempted = False
        final_delay = 0
        agent_calls = 0
        semantic_calls = 0
        classifier_calls = 0

        def create(self, **kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            names = {r["name"] for r in kw.get("tools", [])}
            system = str(kw.get("system") or "")
            if not names:
                if system.startswith("Evaluate only the supplied current observations"):
                    self.semantic_calls += 1
                    packet = json.loads(kw["messages"][0]["content"][0]["text"])
                    output = packet["observations"][0]
                    return text(
                        json.dumps(
                            {
                                "status": (
                                    "matched" if output["available"] else "no_match"
                                ),
                                "summary": f"Slot {output['slot']} is available.",
                                "evidence": [{"step": 0, "pointer": "/content", "kind": "quote",
                                              "value": json.dumps({"slot": output["slot"]})[1:-1]}] if self.quote_evidence else [
                                    {
                                        "step": 0,
                                        "pointer": "/slot",
                                        "value": output["slot"],
                                    }
                                ],
                            }
                        )
                    )
                if '"tracking_mode":' in system:
                    self.classifier_calls += 1
                    return text(
                        json.dumps(
                            {
                                "tracking_mode": (
                                    self.mode
                                    if self.mode != "missing_duration"
                                    else "live"
                                ),
                                "requested_tool_names": (
                                    ["create_live_tracker", "observation_read"]
                                    if self.mode == "live"
                                    else []
                                ),
                                "confidence": 1,
                            }
                        )
                    )
                return text("{}")
            self.agent_calls += 1
            if self.mode == "plain":
                return text("Hello.")
            if self.mode == "clarify":
                if self.agent_calls % 2:
                    return use(
                        "request_tool_scope",
                        {"capabilities": ["live_tracking"], "tracking_mode": "clarify"},
                    )
                return text("Choose the tracking lifetime.")
            action = (
                "create_cron" if self.mode == "recurring" else "create_live_tracker"
            )
            if action not in names or (self.mode != 'recurring' and not self.prepared and 'observation_read' not in names):
                return use(
                    "request_tool_scope",
                    {
                        "capabilities": (
                            ["scheduler_mutate"]
                            if self.mode == "recurring"
                            else ["live_tracking", "web"]
                        ),
                        "tracking_mode": (
                            "recurring" if self.mode == "recurring" else "live"
                        ),
                        "tool_names": (
                            [action]
                            if self.mode == "recurring"
                            else [action, "observation_read"]
                        ),
                        "required_tool_names": [action],
                        **(
                            {"scheduler_action": "mutate"}
                            if self.mode == "recurring"
                            else {}
                        ),
                    },
                )
            if self.mode == "recurring":
                if not self.created:
                    self.created = True
                    return use(
                        action,
                        {
                            "name": "Daily sensor report",
                            "schedule": "0 12 * * *",
                            "task": "Summarize the daily sensor reading.",
                            "enabled": False,
                        },
                    )
                return text(fixture_action_acknowledgement(kw) or "The recurring schedule is saved.")
            if not self.prepared and "observation_read" in names:
                self.prepared = True
                return use("observation_read", {"url": url})
            if not self.created:
                self.created = True
                if self.hold_on_create:
                    state.entered.clear()
                    state.hold = True
                condition = (
                    {
                        "kind": "semantic",
                        "history_mode": "records",
                        "instruction": "Alert only once the requested slot is actually available and include the slot label.",
                    }
                    if self.semantic
                    else {
                        "kind": "structured",
                        "conditions": [
                            {
                                "step": 0,
                                "pointer": "/available",
                                "op": "equals",
                                "value": True,
                            },
                            {
                                "step": 0,
                                "pointer": "/slot",
                                "op": "exists",
                                "label": "Slot",
                            },
                        ],
                        "summary": "The requested slot is available.",
                    }
                )
                if self.bad_pointer and not self.bad_attempted:
                    self.bad_attempted = True
                    self.created = False
                    condition["conditions"][0]["pointer"] = "/output/available"
                return use(
                    action,
                    {
                        "name": "Cedar slot watch",
                        "stop_after_match": True,
                        "interval_seconds": self.interval,
                        **(
                            {}
                            if self.mode == "missing_duration"
                            else {"duration_seconds": self.duration}
                        ),
                        "probe": [
                            {"tool_name": "observation_read", "arguments": {"url": url}}
                        ],
                        "matcher": condition,
                    },
                )
            time.sleep(self.final_delay)
            return text(fixture_action_acknowledgement(kw) or "Tracking request processed.")

    model = Model()
    f = SimpleNamespace(
        runtime=runtime,
        registry=registry,
        model=model,
        source=state,
        url=url,
        orchestrator=AgentOrchestrator(model_client=model),
        tmp_path=tmp_path,
    )
    yield f
    state.release.set()
    source.shutdown()
    source.server_close()


def wait_for(predicate, timeout=12):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    assert predicate()


@pytest.mark.parametrize(
    "prompt",
    [
        "Watch the slot for 90 seconds and alert as soon as it is assigned.",
        "Vigila la plaza durante 90 segundos y avísame en cuanto esté asignada.",
        "90秒間だけ枠を確認して、割り当てられたらすぐ知らせてください。",
    ],
)
def test_real_chat_and_worker_repeat_prepared_probe_then_alert_once(
    live_fixture, prompt
):
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion import crons
    from nullion.chat_store import get_chat_store

    f = live_fixture
    conversation = "web:live-source"
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        response = client.post(
            "/api/chat", json={"text": prompt, "conversation_id": conversation}
        )
        assert response.status_code == 200, response.text
        jobs = client.get("/api/live-trackers").json()["trackers"]
        assert len(jobs) == 1, (response.json(), f.model.agent_calls)
        job = jobs[0]
        assert job["state"] == "active" and job["interval_seconds"] == 5
        assert (
            crons.list_crons() == []
        ), "A live observation must never create a recurring cron"
        assert "Live tracker" in response.json()["text"]
        turn = next(e for e in reversed(f.runtime.store.list_conversation_events(conversation))
                    if e.get('event_type') == 'conversation.chat_turn')
        accepted = next(row['output']['deferred_execution'] for row in turn['tool_results']
                        if row['tool_name'] == 'create_live_tracker' and row['status'] == 'completed')
        assert accepted['handle'] == job['id'] and accepted['configuration']['duration_seconds'] == 90
        assert accepted['configuration']['accepted_at'] == job['created_at']
        agent_calls = f.model.agent_calls
        wait_for(
            lambda: client.get("/api/live-trackers").json()["trackers"][0]["checks"]
            >= 1
        )
        assert f.model.agent_calls == agent_calls and f.model.semantic_calls == 0
        f.source.available = True
        f.source.slot = "B7"
        wait_for(
            lambda: client.get("/api/live-trackers").json()["trackers"][0]["state"]
            == "matched"
        )
        wait_for(
            lambda: client.get("/api/live-trackers").json()["trackers"][0][
                "notification_status"
            ]
            == "sent"
        )
        messages = get_chat_store().load_messages(conversation)
        alerts = [
            m
            for m in messages
            if (m.get("metadata") or {}).get("source") == "live_tracker"
        ]
        assert (
            len(alerts) == 1
            and "B7" in alerts[0]["text"]
            and "Tracking has stopped" in alerts[0]["text"]
        ), alerts
        assert "probe" not in alerts[0]["text"] and '{"' not in alerts[0]["text"]
        assert f.model.agent_calls == agent_calls and f.model.semantic_calls == 0
        current = client.get("/api/live-trackers").json()["trackers"][0]
        assert current["checks"] >= 2 and "probe" not in current
        f.runtime.checkpoint(force=True)
        from nullion.live_tracking import LiveTrackerStore

        assert (
            LiveTrackerStore(f.tmp_path / "runtime.db").get(job["id"])["state"]
            == "matched"
        )
        assert any(
            e.event_type == "live_tracker.notification.sent"
            for e in f.runtime.store.list_events()
        )


def test_browser_live_alert_and_stop_during_inflight_check(live_fixture):
    from nullion.web_app import create_app
    from tests.e2e.test_web_surface_contracts import (
        _UvicornThread,
        _free_port,
        _open_page,
    )
    from playwright.sync_api import expect

    f = live_fixture
    f.model.hold_on_create = True
    app = create_app(f.runtime, f.orchestrator, f.registry)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.locator("#user-input").fill(
                "Watch the slot for 90 seconds and alert me once it is available."
            )
            page.locator("#user-input").press("Enter")
            expect(page.locator("#messages")).to_contain_text(
                "Live tracker", timeout=12000
            )
            assert f.source.entered.wait(8), "Prepared probe never started"
            page.locator("#sidebar [data-view='trackers']").click()
            row = page.locator("#live-trackers-dash [data-live-tracker-id]")
            expect(row).to_contain_text("Cedar slot watch", timeout=12000)
            expect(row).to_contain_text("Every 5 seconds")
            row.get_by_role("button", name="Stop", exact=True).click()
            expect(row).to_contain_text("Stopped", timeout=10000)
            f.source.available = True
            f.source.slot = "B7"
            f.source.release.set()
            time.sleep(0.3)
            assert (
                app.state.live_tracker_store.list("workspace_admin")[0]["state"]
                == "stopped"
            )
            assert (
                "The requested slot is available."
                not in page.locator("#messages").inner_text()
            )
            assert not errors
        finally:
            f.source.release.set()
            browser.close()
            playwright.stop()


def test_real_browser_receives_background_match_without_another_chat_turn(live_fixture):
    from nullion.web_app import create_app
    from tests.e2e.test_web_surface_contracts import (
        _UvicornThread,
        _free_port,
        _open_page,
    )
    from playwright.sync_api import expect

    f = live_fixture
    with _UvicornThread(
        create_app(f.runtime, f.orchestrator, f.registry), _free_port()
    ) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.locator("#user-input").fill(
                "Observe the slot for 90 seconds. Tell me once it is available."
            )
            page.locator("#user-input").press("Enter")
            expect(page.locator("#messages")).to_contain_text(
                "Live tracker", timeout=12000
            )
            f.source.available = True
            f.source.slot = "B7"
            expect(page.locator("#messages")).to_contain_text("Slot: B7", timeout=15000)
            expect(page.locator("#live-trackers-dash")).to_contain_text(
                "Match found", timeout=10000
            )
            assert not errors
        finally:
            browser.close()
            playwright.stop()


@pytest.mark.parametrize(
    "mode,prompt,fragment",
    [
        (
            "clarify",
            "Keep watching this and tell me when it changes",
            "1. Live tracking",
        ),
        ("clarify", "Sigue vigilándolo y avísame si cambia", "2. Recurring schedule"),
        (
            "missing_duration",
            "Track this urgently until it is available",
            "1. 30 minutes",
        ),
    ],
)
def test_unclear_tracking_intent_or_lifetime_asks_before_creating(
    live_fixture, mode, prompt, fragment
):
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion import crons

    f = live_fixture
    f.model.mode = mode
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        response = client.post(
            "/api/chat", json={"text": prompt, "conversation_id": "web:clarification"}
        )
        assert response.status_code == 200, response.text
        assert fragment in response.json()["text"], response.json()
        turn = f.runtime.store.list_recent_conversation_events(
            "web:clarification", event_type="conversation.chat_turn", limit=1,
        )[-1]
        assert len(turn["numbered_choices"]) == (3 if mode == "missing_duration" else 2)
        number = int(fragment.split(".", 1)[0])
        assert f"{number}. {turn['numbered_choices'][number - 1]}".startswith(fragment)
        assert f.model.agent_calls <= (3 if mode == "missing_duration" else 1)
        assert client.get("/api/live-trackers").json()["trackers"] == []
        assert crons.list_crons() == []


def _ask_tracking_question(f, client, conversation):
    """Read the source once, answer, and leave our tracking question open."""
    original = f.model.create

    def provider(**kw):
        names = {row["name"] for row in kw.get("tools", [])}
        if "request_tool_scope" in names and not f.model.agent_calls:
            f.model.agent_calls += 1
            return use("request_tool_scope", {"capabilities": ["web"], "tracking_mode": "clarify", "tracked_fact_id": "now",
                "tool_names": ["observation_read"], "required_outcomes": [
                    {"id": "now", "kind": "fact", "description": "空席"}]})
        if "observation_read" in names and f.model.agent_calls == 1:
            f.model.agent_calls += 1
            return use("observation_read", {"url": f.url})
        return original(**kw)

    f.model.create, f.model.mode = provider, "clarify"
    said = client.post("/api/chat", json={"text": "空いたら知らせて", "conversation_id": conversation}).json()
    f.model.create = original
    turn = f.runtime.store.list_recent_conversation_events(
        conversation, event_type="conversation.chat_turn", limit=1)[-1]
    assert [row["tracking_mode"] for row in turn["choice_settings"]] == ["live", "recurring"], said
    assert client.get("/api/live-trackers").json()["trackers"] == []
    f.model.classifier_calls = f.model.agent_calls = 0


@pytest.mark.parametrize("answer", ["1", "１", "words", "words_unclear"])
def test_an_answered_tracking_question_is_never_asked_again(live_fixture, answer):
    from datetime import datetime
    from fastapi.testclient import TestClient
    from nullion.live_tracking_tools import tracking_mode_clarification
    from nullion.web_app import create_app

    f, menu = live_fixture, tracking_mode_clarification()
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        _ask_tracking_question(f, client, "web:選択")
        original, unclear, relation = f.model.create, [answer == "words_unclear"], []

        def provider(**kw):
            if any(tool.get("name") == "SelectTurnRelationship" for tool in kw.get("tools", [])):
                relation.append(1)
                return use("SelectTurnRelationship", {"relationship": "follow_up", "effect": "continue",
                    "confidence": 1.0, "target_index": 0, "target_is_explicit": True})
            if unclear[0] and "request_tool_scope" in {row["name"] for row in kw.get("tools", [])}:
                unclear[0] = False
                return use("request_tool_scope", {"capabilities": ["live_tracking"], "tracking_mode": "clarify"})
            reply = original(**kw)
            for block in reply.get("content", []):
                if block.get("name") == "create_live_tracker":
                    block["input"].pop("duration_seconds", None)
                    block["input"].pop("interval_seconds", None)
                    if answer.startswith("words"):
                        block["input"]["duration_seconds"] = 21600
            return reply

        f.model.create, f.model.mode = provider, "live"
        said = client.post("/api/chat", json={"conversation_id": "web:選択", "text":
            answer if not answer.startswith("words") else menu["recovery_options"][0]["label"] + " 6時間"}).json()
        jobs = client.get("/api/live-trackers").json()["trackers"]
        assert menu["user_question"] not in said["text"] and len(jobs) == 1, (said, jobs)
        seconds = (datetime.fromisoformat(jobs[0]["expires_at"])
                   - datetime.fromisoformat(jobs[0]["created_at"])).total_seconds()
        if answer.startswith("words"):
            assert seconds == 21600
        else:
            # The number carries its settings. No planning call is needed.
            assert (seconds, jobs[0]["interval_seconds"]) == (7200, 300)
            assert f.model.classifier_calls == 0 and not relation
        client.post("/api/live-trackers/" + jobs[0]["id"] + "/stop")


@pytest.mark.parametrize("answer,state", [("1", "waiting"), ("3", "canceled")])
def test_the_cart_question_is_asked_once_and_its_number_answers_it(live_fixture, monkeypatch, answer, state):
    """The model adds its own question and marks its own yes. The person still gets one question, and one number settles it."""
    from fastapi.testclient import TestClient
    from nullion import tracker_cart_step
    from nullion.live_tracking import LiveTrackerStore
    from nullion.markdown_tables import markdown_numbered_groups
    from nullion.web_app import create_app

    f, chat, asked = live_fixture, "web:かご", "空いたら、かごに入れて知らせて"
    monkeypatch.setattr(tracker_cart_step, "robots_text", lambda origin: "User-agent: *\nDisallow: /")
    original, calls = f.model.create, []

    def provider(**kw):
        calls.append(1)
        reply = original(**kw)
        for block in reply.get("content", []):
            if block.get("name") == "create_live_tracker":
                block["input"]["cart_step"] = {"item": "券 1枚", "url": "https://shop.example/ken", "asked_words": "かごに入れて"}
            elif f.model.created and block.get("type") == "text" and not block["text"].lstrip().startswith(("{", "[")):
                block["text"] += "\n\n一度だけ試しますか？\n\n1. はい\n2. いいえ"
        return reply

    f.model.create, f.model.mode, f.model.duration = provider, "live", 600
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        def say(text):
            return client.post("/api/chat", json={"text": text, "conversation_id": chat}).json()["text"]

        shown = say(asked)
        [job] = client.get("/api/live-trackers").json()["trackers"]
        store = LiveTrackerStore(f.registry.live_tracker_store_path)
        assert store.cart_step(job["id"])["state"] == "needs_yes"
        assert len(markdown_numbered_groups(shown)[0]) == 1 and "1. Yes, try it" in shown and "- はい" in shown, shown
        before = len(calls)
        told = say(answer)
        assert store.cart_step(job["id"])["state"] == state and "Reply with a number" not in told, told
        assert len(calls) == before  # Read by code, before any model.
        client.post("/api/live-trackers/" + job["id"] + "/stop")


def test_the_same_number_again_shows_the_card_that_is_still_open(live_fixture):
    from fastapi.testclient import TestClient
    from nullion.approvals import ApprovalStatus
    from nullion.preferences import save_preferences
    from nullion.web_app import create_app

    f = live_fixture
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        _ask_tracking_question(f, client, "web:二度")
        save_preferences({"sentinel_mode": "ask_all"})
        f.model.mode, cards = "live", []
        for _ in range(2):
            f.model.created, f.model.prepared = False, True
            said = client.post("/api/chat", json={"text": "1", "conversation_id": "web:二度"}).json()
            cards.append([row.approval_id for row in f.runtime.store.list_approval_requests()
                          if row.status is ApprovalStatus.PENDING])
        assert len(cards[0]) == 1 and cards[1] == cards[0] and said["approval_id"] == cards[0][0], (cards, said)
        assert client.get("/api/live-trackers").json()["trackers"] == []


def test_the_second_choice_plans_a_schedule_without_asking_again(live_fixture):
    from fastapi.testclient import TestClient
    from nullion import crons
    from nullion.web_app import create_app

    f = live_fixture
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        _ask_tracking_question(f, client, "web:毎日")
        f.model.mode = "recurring"
        said = client.post("/api/chat", json={"text": "2", "conversation_id": "web:毎日"}).json()
        assert len(crons.list_crons()) == 1 and f.model.classifier_calls == 0, said
        assert client.get("/api/live-trackers").json()["trackers"] == []


def test_a_number_answers_only_the_latest_open_question(live_fixture):
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app

    f, packets = live_fixture, []
    menu = use("PresentUserChoices", {"question": "色は？", "options": ["赤", "青"]})
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        def say(value):
            return client.post("/api/chat", json={"text": value, "conversation_id": "web:二つ"}).json()

        _ask_tracking_question(f, client, "web:二つ")
        original = f.model.create

        def ask_color(**kw):
            names = {row["name"] for row in kw.get("tools", [])}
            if "SelectTurnRelationship" in names:
                return use("SelectTurnRelationship", {"relationship": "independent", "effect": "independent",
                    "confidence": 1.0, "target_index": None, "target_is_explicit": False})
            return menu if "PresentUserChoices" in names else original(**kw)

        f.model.create = ask_color
        assert "色は？" in say("絵を描いて")["text"]

        def answered(**kw):
            packets.append(json.dumps(kw, ensure_ascii=False, default=str))
            return text("赤で描きます。") if kw.get("tools") else original(**kw)

        f.model.create, f.model.mode = answered, "plain"
        assert "赤で描きます" in say("1")["text"]
        assert any("Structured numbered-option selection 1:" in packet and "赤" in packet for packet in packets)
        assert client.get("/api/live-trackers").json()["trackers"] == []


@pytest.mark.parametrize("second", ["same", "other_question", "other_finding"])
def test_only_the_very_same_menu_is_not_shown_again(live_fixture, second):
    """A yes to one question must never answer the next one."""
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app

    f, asked = live_fixture, []

    def menu(question, finding=None):
        reply = use("PresentUserChoices", {"question": question, "options": ["はい", "いいえ"]})
        if finding:
            reply["content"].insert(0, {"type": "text", "text": finding})
        return reply

    first = menu("送りますか？", "宛先: 甲")
    following = {"same": first, "other_question": menu("消しますか？", "宛先: 甲"),
                 "other_finding": menu("送りますか？", "宛先: 乙")}[second]
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        def say(value):
            return client.post("/api/chat", json={"text": value, "conversation_id": "web:確認"}).json()["text"]

        original = f.model.create

        def provider(**kw):
            if "PresentUserChoices" not in {row["name"] for row in kw.get("tools", [])}:
                return original(**kw)
            asked.append(1)
            return first if len(asked) == 1 else following if len(asked) == 2 else text("続けます。")

        f.model.create, f.model.mode = provider, "plain"
        assert "送りますか？" in say("準備して")
        said = say("1")
        if second == "same":
            assert "続けます" in said and "送りますか？" not in said, (said, asked)
        else:
            assert len(asked) == 2 and "1. はい" in said, (said, asked)
            assert ("消しますか？" if second == "other_question" else "宛先: 乙") in said


@pytest.mark.parametrize("still_unclear", [False, True])
def test_a_question_back_is_no_answer_to_the_tracking_question(live_fixture, still_unclear):
    from fastapi.testclient import TestClient
    from nullion import crons
    from nullion.live_tracking_tools import tracking_mode_clarification
    from nullion.web_app import create_app

    f, scopes = live_fixture, []
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        _ask_tracking_question(f, client, "web:違い")
        original = f.model.create

        def provider(**kw):
            names = {row["name"] for row in kw.get("tools", [])}
            if "SelectTurnRelationship" in names:
                return use("SelectTurnRelationship", {"relationship": "follow_up", "effect": "continue",
                    "confidence": 1.0, "target_index": 0, "target_is_explicit": True})
            if "request_tool_scope" in names and len(scopes) < (2 if still_unclear else 0):
                scopes.append(1)
                return use("request_tool_scope", {"capabilities": ["live_tracking"], "tracking_mode": "clarify"})
            return original(**kw) if not names else text("一つ目は短時間、二つ目は毎日です。")

        f.model.create, f.model.mode = provider, "clarify"
        said = client.post("/api/chat", json={"text": "違いは？", "conversation_id": "web:違い"}).json()["text"]
        question = tracking_mode_clarification()["user_question"]
        assert (question in said) is still_unclear, said
        assert still_unclear or "二つ目は毎日" in said
        assert client.get("/api/live-trackers").json()["trackers"] == [] and crons.list_crons() == []


def test_recurring_task_stays_a_cron_and_plain_chat_keeps_fast_path(live_fixture):
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion import crons

    f = live_fixture
    f.model.mode = "plain"
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        elapsed = []
        for index, prompt in enumerate(["Hello", "Hola", "こんにちは", "مرحبا"]):
            before = f.model.agent_calls
            start = time.perf_counter()
            reply = client.post(
                "/api/chat",
                json={"text": prompt, "conversation_id": f"web:plain-{index}"},
            )
            elapsed.append(time.perf_counter() - start)
            assert (
                reply.json()["text"] == "Hello." and f.model.agent_calls == before + 1
            )
        assert (
            f.model.classifier_calls == 0
            and sum(elapsed) / len(elapsed) < 0.4
            and max(elapsed) < 0.6
        ), elapsed
        f.model.mode = "recurring"
        result = client.post(
            "/api/chat",
            json={
                "text": "Informe diario del sensor a mediodía. Déjalo desactivado.",
                "conversation_id": "web:regular",
            },
        )
        assert (
            result.status_code == 200 and "Scheduled job created" in result.json()["text"]
        ), result.json()
        assert (
            len(crons.list_crons()) == 1
            and client.get("/api/live-trackers").json()["trackers"] == []
        )


def test_web_settings_are_persistent_and_invalid_requests_are_rejected(live_fixture):
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion.live_tracking import LiveTrackerStore

    f = live_fixture
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        assert (
            client.put(
                "/api/live-trackers/settings", json={"max_parallel_jobs": 2}
            ).status_code
            == 200
        )
        assert client.get("/api/live-trackers").json()["max_parallel_jobs"] == 2
        assert LiveTrackerStore(f.tmp_path / "runtime.db").capacity() == 2
        for invalid in [[], None, 3, "oops"]:
            assert (
                client.put("/api/live-trackers/settings", json=invalid).status_code
                == 400
            )
            assert client.post("/api/live-trackers", json=invalid).status_code == 400
        assert client.post("/api/live-trackers/unknown/stop").status_code == 404


def test_telegram_handler_creates_tracker_and_background_transport_delivers_once(
    live_fixture, monkeypatch
):
    import asyncio
    from nullion import telegram_app, web_app
    from nullion.config import load_settings
    from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker
    from fastapi.testclient import TestClient

    f = live_fixture
    monkeypatch.setenv(
        "NULLION_TELEGRAM_BOT_TOKEN", "123456:abcdefghijklmnopqrstuvwxyz"
    )
    settings = load_settings(
        env={
            "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
            "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "202",
            "NULLION_TELEGRAM_CHAT_ENABLED": "true",
        }
    )
    service = telegram_app.ChatOperatorService(
        runtime=f.runtime,
        settings=settings,
        bot_token=settings.telegram.bot_token,
        operator_chat_id="202",
        model_client=f.model,
        agent_orchestrator=f.orchestrator,
    )
    service._turn_dispatch_tracker = AsyncTurnDispatchTracker()
    wire = []
    alerts = []

    class Sent:
        message_id = 1000

        async def edit_text(self, text, **kwargs):
            wire.append(text)
            return self

        async def delete(self):
            pass

    class Message:
        text = "Vigila la plaza durante 90 segundos y avísame en cuanto esté asignada."
        message_id = 11
        caption = None
        reply_to_message = None
        from_user = SimpleNamespace(
            id=202, first_name="Example", last_name="", username="example"
        )
        chat = SimpleNamespace(id=202)

        async def reply_text(self, text, **kwargs):
            wire.append(text)
            return Sent()

    async def delivered(token, target, text, **kwargs):
        alerts.append((target, text, kwargs))
        return True

    monkeypatch.setattr(
        "nullion.telegram_entrypoint._send_operator_telegram_delivery", delivered
    )
    with TestClient(
        web_app.create_app(f.runtime, f.orchestrator, f.registry)
    ) as client:
        asyncio.run(
            service.on_message(
                SimpleNamespace(update_id=11, message=Message()),
                SimpleNamespace(bot=None),
            )
        )
        jobs = client.get("/api/live-trackers").json()["trackers"]
        assert len(jobs) == 1 and any("Live tracker" in text for text in wire), (
            wire,
            f.runtime.store.list_conversation_events("telegram:202"),
        )
        assert (
            client.app.state.live_tracker_store.get(jobs[0]["id"])["conversation_id"]
            == "telegram:202"
        )
        calls = f.model.agent_calls
        f.source.available = True
        f.source.slot = "B7"
        wait_for(lambda: len(alerts) == 1)
        assert (
            alerts[0][0] == "202"
            and "B7" in alerts[0][1]
            and alerts[0][2]["message_only"] is True
            and alerts[0][2]["request_id"] == jobs[0]["id"] + ":matched"
        )
        wait_for(
            lambda: client.get("/api/live-trackers").json()["trackers"][0][
                "notification_status"
            ]
            == "sent"
        )
        assert f.model.agent_calls == calls


def test_immediate_match_waits_for_setup_receipt_before_background_alert(live_fixture):
    from nullion.web_app import create_app
    from tests.e2e.test_web_surface_contracts import (
        _UvicornThread,
        _free_port,
        _open_page,
    )
    from playwright.sync_api import expect

    f = live_fixture
    f.source.slot = "B7"
    # A tracker whose condition is already met isn't started, so the match comes right after the setup.
    # The first check finds it while the reply is still being written.
    f.model.final_delay = 8
    order = []
    app = create_app(f.runtime, f.orchestrator, f.registry)

    def match_after_setup():
        store = app.state.live_tracker_store
        wait_for(lambda: store.list("workspace_admin"), timeout=20)
        f.source.available = True
        wait_for(lambda: store.list("workspace_admin")[0]["state"] == "matched", timeout=20)
        order.append("matched")

    create = f.model.create

    def model_reply(**kwargs):
        reply = create(**kwargs)
        if f.model.created and any(block.get("type") == "text" for block in reply["content"]):
            order.append("reply")
        return reply

    f.model.create = model_reply

    threading.Thread(target=match_after_setup, daemon=True).start()
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.locator("#user-input").fill(
                "Watch this for 90 seconds every 5 seconds."
            )
            page.locator("#user-input").press("Enter")
            expect(page.locator("#messages")).to_contain_text(
                "Tracking has stopped.", timeout=30000
            )
            visible = page.locator("#messages").inner_text()
            assert visible.index(
                "Live tracker “Cedar slot watch” is active."
            ) < visible.index("Live tracker: Cedar slot watch"), visible
            assert order == ["reply", "matched"], order
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_live_tracker_keeps_prepared_browser_page_across_checks(live_fixture, monkeypatch, record_property):
    """Prepare one tracker-owned page, then reuse its state across checks."""
    from fastapi.testclient import TestClient
    from pathlib import Path
    from nullion.web_app import create_app
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.live_tracking import LiveTrackerStore

    f = live_fixture
    state = SimpleNamespace(title="pending", loads=0, page_requests=[])

    class PageSource(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/state":
                body = state.title.encode()
                self.send_response(200)
                self.end_headers()
                self.wfile.write(body)
                return
            state.page_requests.append(self.path)
            if self.path != "/":
                self.send_response(404)
                self.end_headers()
                return
            state.loads += 1
            body = b'''<title>pending</title><main id="assignment-source" hidden>
            <h1>Assignment source</h1><input name="page-instance" readonly>
            <input name="prepared-marker" readonly><input name="document-instance" readonly></main><script>
            sessionStorage.setItem('prepared','yes');
            if(!sessionStorage.getItem('page-instance'))
              sessionStorage.setItem('page-instance',crypto.randomUUID());
            document.querySelector('[name="page-instance"]').value=sessionStorage.getItem('page-instance');
            document.querySelector('[name="prepared-marker"]').value=sessionStorage.getItem('prepared');
            document.querySelector('[name="document-instance"]').value=crypto.randomUUID();
            document.querySelector('main').hidden=false;
            setInterval(async()=>{document.title=await(await fetch('/state')).text()},100)</script>'''
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), PageSource)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "playwright")
    register_browser_tools(f.registry)
    phase = 0
    prepared_probe = None
    snapshots = []
    native_steps = []
    native_invoke = f.registry.invoke

    def capture_native_snapshot(invocation):
        result = native_invoke(invocation)
        if invocation.tool_name in {"browser_navigate", "browser_snapshot", "create_live_tracker"}:
            native_steps.append({"tool_name": invocation.tool_name, "arguments": dict(invocation.arguments),
                "status": result.status, "html_loads": state.loads, "paths": list(state.page_requests),
                "flow_kind": (invocation.flow_context or {}).get("flow_kind"),
                "owner": (invocation.flow_context or {}).get("browser_session_owner"),
                "session_id": result.output.get("session_id")})
        if invocation.tool_name == "browser_snapshot" and result.status == "completed":
            snapshots.append({"arguments": dict(invocation.arguments), "output": result.output,
                "context": {key: (invocation.flow_context or {}).get(key) for key in
                    ("flow_kind", "browser_session_owner", "browser_session_scope")}})
        return result

    monkeypatch.setattr(f.registry, "invoke", capture_native_snapshot)

    def observed_snapshot(kwargs):
        # The scripted external actor selects a landmark from the actual native
        # message, rather than inventing a selector before observing the source.
        for message in reversed(kwargs.get("messages", [])):
            for block in reversed(message.get("content", []) if isinstance(message.get("content"), list) else []):
                if block.get("type") != "tool_result":
                    continue
                content = block.get("content", "")
                texts = [content] if isinstance(content, str) else [
                    part.get("text", "") for part in content if part.get("type") == "text"]
                for raw in reversed(texts):
                    try:
                        # Native JSON can be followed by runtime preparation
                        # guidance. Decode that envelope without parsing prose.
                        payload, _ = json.JSONDecoder().raw_decode(raw)
                    except (TypeError, ValueError):
                        continue
                    output = payload.get("output")
                    if payload.get("status") == "completed" and isinstance(output, dict) and isinstance(output.get("elements"), list):
                        return output
        raise AssertionError("The actor did not receive the native source snapshot")

    def model(**kwargs):
        nonlocal phase, prepared_probe
        protocol_reply = workflow_provider_reply(kwargs)
        if protocol_reply is not None: return protocol_reply
        names = {d["name"] for d in kwargs.get("tools", [])}
        if not names:
            return text("{}")
        phase += 1
        if phase == 1:
            return use("request_tool_scope", {
                "tracking_mode": "live", "capabilities": ["live_tracking", "browser"],
                "tool_names": ["browser_navigate", "browser_snapshot", "create_live_tracker"],
                "required_tool_names": ["browser_navigate", "browser_snapshot", "create_live_tracker"],
                "reason": "Prepare one bounded live source and reuse its current page.",
            })
        if phase == 2:
            return use("browser_navigate", {"url": f"http://127.0.0.1:{server.server_port}/", "session_id": "source-a"})
        if phase == 3:
            return use("browser_snapshot", {"session_id": "source-a"})
        if phase == 4:
            observation = observed_snapshot(kwargs)
            landmark = next(element for element in observation["elements"] if element.get("name") == "prepared-marker")
            assert landmark["value"] == "yes"
            # Native model context keeps observed control attributes even when
            # the raw snapshot is compacted. Select exactly that visible input.
            prepared_probe = {"session_id": "source-a", "ready_selector":
                "input[name=" + json.dumps(landmark["name"]) + "]"}
            return use("browser_snapshot", dict(prepared_probe))
        if phase == 5:
            assert any(element.get("name") == "prepared-marker" and element.get("value") == "yes"
                       for element in observed_snapshot(kwargs)["elements"])
            return use("create_live_tracker", {
                "name": "割り当ての観測", "duration_seconds": 90, "interval_seconds": 5,
                "source_refresh": "reuse",
                "probe": [{"tool_name": "browser_snapshot", "arguments": dict(prepared_probe)}],
                "matcher": {"kind": "structured", "summary": "Assigned resource is ready.", "conditions": [{
                    "step": 0, "pointer": "/snapshot/title", "op": "equals", "value": "slot-7", "label": "Assignment",
                }]},
            })
        assert phase == 6, "Polling must not restart the agent/model workflow"
        return text(fixture_action_acknowledgement(kwargs) or "Watching.")

    model_errors = []
    def checked_model(**kwargs):
        try:
            return model(**kwargs)
        except Exception as exc:
            model_errors.append({"phase": phase, "error": repr(exc)})
            raise
    f.model.create = checked_model
    try:
        with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
            reply = client.post("/api/chat", json={"text": "このページの割り当てを90秒だけ監視してください。", "conversation_id": "web:stateful-observation"})
            assert "Live tracker" in reply.json()["text"], {"reply": reply.json(), "phase": phase,
                "model_errors": [{"phase": row["phase"], "error": row["error"]} for row in model_errors]}
            store = LiveTrackerStore(f.tmp_path / "runtime.db")
            deadline = time.monotonic() + 25
            job = store.list("workspace_admin")[0]
            while time.monotonic() < deadline:
                job = store.get(job["id"])
                if job["checks"] >= 2:
                    break
                time.sleep(.1)
            assert job["checks"] >= 2 and job["last_outcome"] == "no_match", job
            assert job["probe"][0]["arguments"] == prepared_probe
            assert job["probe_contexts"][0]["observation_refresh"] == "reuse"
            assert job["probe_contexts"][0]["observation_setup"][-1] == {
                "tool_name": "browser_wait_for", "arguments": {"selector": prepared_probe["ready_selector"]}}
            assert not any(key.startswith("browser_session_") for key in job["probe_contexts"][0]), job
            creator = [row for row in snapshots if row["context"]["flow_kind"] != "live_tracker"]
            # Before the tracker is saved, its page is read once in a fresh tab of its own.
            worker = [row for row in snapshots if row["context"]["browser_session_owner"] == "live-tracker:" + job["id"]]
            assert len(creator) == 2 and len(worker) >= 2
            assert creator[0]["output"]["observation_readiness"]["verified"] is False
            assert creator[1]["output"]["observation_readiness"]["verified"] is True
            assert all(row["output"]["observation_readiness"]["verified"] is True for row in worker)
            creator_session = creator[0]["output"]["session_id"]
            worker_session = worker[0]["output"]["session_id"]
            assert creator_session != worker_session
            assert all(row["output"]["session_id"] == creator_session for row in creator)
            assert all(row["output"]["session_id"] == worker_session for row in worker)
            assert all(row["context"]["browser_session_owner"] == "live-tracker:" + job["id"] for row in worker)
            def markers(row):
                return {element["name"]: element["value"] for element in row["output"]["snapshot"]["elements"]
                        if element.get("name") in {"page-instance", "prepared-marker", "document-instance"}}
            creator_instance = markers(creator[0])["page-instance"]
            worker_instance = markers(worker[0])["page-instance"]
            assert creator_instance and worker_instance and creator_instance != worker_instance
            creator_document = markers(creator[0])["document-instance"]
            worker_document = markers(worker[0])["document-instance"]
            assert creator_document and worker_document and creator_document != worker_document
            assert all(markers(row) == {"page-instance": creator_instance, "prepared-marker": "yes",
                "document-instance": creator_document} for row in creator)
            assert all(markers(row) == {"page-instance": worker_instance, "prepared-marker": "yes",
                "document-instance": worker_document} for row in worker)
            # Expected: the creator's load, one read in a fresh tab before saving, and the worker's preparation.
            # Repeated polling must preserve the worker's prepared page.
            assert state.loads == 3, {"error": "A source was reopened during repeated checks", "paths": state.page_requests}
            model_calls_after_setup = phase
            assert model_calls_after_setup == 6
            state.title = "slot-7"
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                job = store.get(job["id"])
                if job["notification_status"] == "sent":
                    break
                time.sleep(.1)
            assert job["state"] == "matched" and job["notification_status"] == "sent", job
            assert state.loads == 3, {"error": "Polling reopened the tracker-owned page", "paths": state.page_requests}
            assert phase == model_calls_after_setup, "Polling restarted the agent/model workflow"
            worker = [row for row in snapshots if row["context"]["browser_session_owner"] == "live-tracker:" + job["id"]]
            assert all(row["output"]["session_id"] == worker_session and markers(row) == {
                "page-instance": worker_instance, "prepared-marker": "yes", "document-instance": worker_document} for row in worker)
    finally:
        record_property("prepared_source_html_loads", state.loads)
        evidence = Path("/outputs/tracker-page-reuse") if Path("/outputs").is_dir() else f.tmp_path / "evidence"
        evidence.mkdir(parents=True, exist_ok=True)
        (evidence / "native-preparation.json").write_text(json.dumps({"html_loads": state.loads,
            "paths": state.page_requests, "native_steps": native_steps, "snapshots": snapshots,
            "model_calls": phase}, ensure_ascii=False, indent=2, default=str))
        f.registry.run_cleanup_hooks()
        server.shutdown()
        thread.join(timeout=2)


@pytest.mark.parametrize("selection,hours", [("1",1),("2",2),("3",4),("4",0),("２",2)])
def test_expiry_notice_numeric_choice_through_real_chat(live_fixture, selection, hours):
    from datetime import timedelta, datetime
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion.live_tracking import utcnow
    from nullion.chat_store import get_chat_store

    f = live_fixture
    conversation = "web:expiry-choice"
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        response = client.post("/api/chat", json={"text":"枠を90秒確認してください。", "conversation_id":conversation})
        assert response.status_code == 200
        store = client.app.state.live_tracker_store
        engine = client.app.state.live_tracker_engine
        job = store.list("workspace_admin")[0]
        engine.stop()
        store.expire(datetime.fromisoformat(job["expires_at"]) + timedelta(seconds=1))
        notice = store.claim_notice(datetime.fromisoformat(job["expires_at"]) + timedelta(seconds=1))
        # Exercise the production platform delivery callback, not a helper copy.
        assert engine.deliver(store.get(job["id"]), notice["text"], notice["id"])
        history = get_chat_store().load_messages(conversation)
        expiry = history[-1]
        assert expiry["metadata"]["live_tracker_extension_choice"]
        assert "1. Continue for 1 more hour" in expiry["text"]
        calls = f.model.agent_calls + f.model.classifier_calls
        start = utcnow()
        response = client.post("/api/chat", json={"text":selection,"conversation_id":conversation})
        assert response.status_code == 200, response.text
        updated = store.get(job["id"])
        assert len(store.list("workspace_admin")) == 1
        assert f.model.agent_calls + f.model.classifier_calls == calls, "A numbered UI choice must not need a model"
        assert updated["interval_seconds"] == job["interval_seconds"]
        if hours:
            assert "active again until" in response.json()["text"]
            assert updated["state"] == "active"
            assert abs((datetime.fromisoformat(updated["expires_at"]) - start).total_seconds() - hours*3600) < 5
            assert engine.ready_to_deliver(updated), "Extension receipt must unlock later alerts"
        else:
            assert "stay stopped" in response.json()["text"] and updated["state"] == "stopped"
        # Explicit replies to the already-consumed expiry are idempotent even
        # after unrelated messages; the exact same window cannot be extended twice.
        anchored = {"reply_to_message_id":"expiry-1", "reply_to_from_bot":True,"reply_to_text":expiry["text"]}
        from nullion.messaging_turn_graph import PlatformChatRequest, run_platform_chat_request
        repeated = run_platform_chat_request(f.runtime, PlatformChatRequest(
            platform="web", text="1", chat_id=conversation, conversation_id=conversation,
            request_id="repeat-choice", model_client=f.model, agent_orchestrator=f.orchestrator,
            reply_context=anchored,
        ))
        assert "already handled" in repeated.text
        assert store.get(job["id"])["expires_at"] == updated["expires_at"]


def test_expiry_choice_ignores_unrelated_and_other_chat_numbers(live_fixture):
    from datetime import timedelta, datetime
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion.chat_store import get_chat_store
    from nullion.live_tracking_choices import expiry_choice_reply

    f = live_fixture
    chat = "web:maple"
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        client.post("/api/chat",json={"text":"Observe for 90 seconds.","conversation_id":chat})
        store=client.app.state.live_tracker_store
        engine=client.app.state.live_tracker_engine
        engine.stop()
        job=store.list("workspace_admin")[0]
        future=datetime.fromisoformat(job["expires_at"])+timedelta(seconds=1)
        store.expire(future)
        notice=store.claim_notice(future)
        assert engine.deliver(store.get(job["id"]),notice["text"],notice["id"])
        assert expiry_choice_reply(f.runtime,prompt="1",conversation_id="web:birch",principal_id="web:birch") is None
        history=get_chat_store()
        history.save_message(chat,"bot","別の質問です。\n1. 赤\n2. 青")
        assert expiry_choice_reply(f.runtime,prompt="1",conversation_id=chat,principal_id=chat) is None
        assert store.get(job["id"])["state"] == "expired"


def _make_deletion_tracker(app, fixture, name, conversation):
    from datetime import timedelta
    from nullion.live_tracking import utcnow

    now = utcnow()
    return app.state.live_tracker_store.create(name=name, principal_id=conversation,
        conversation_id=conversation, workspace_id="workspace_admin",
        probe=[{"tool_name": "observation_read", "arguments": {"url": fixture.url}}],
        matcher={"kind": "structured", "conditions": [
            {"step": 0, "pointer": "/available", "op": "equals", "value": True}]},
        interval_seconds=5, expires_at=now + timedelta(minutes=5), request_key=name, now=now)


def test_browser_confirms_and_deletes_only_the_selected_live_tracker(live_fixture):
    from nullion.web_app import create_app
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page
    from playwright.sync_api import expect

    f = live_fixture
    app = create_app(f.runtime, f.orchestrator, f.registry)
    with _UvicornThread(app, _free_port()) as server:
        app.state.live_tracker_engine.stop()
        tracker = _make_deletion_tracker(app, f, "Réservation", "web:operator")
        other = _make_deletion_tracker(app, f, "Autre suivi", "web:operator")
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.locator("#sidebar [data-view='trackers']").click()
            rows = page.locator("#live-trackers-dash")
            selected = rows.locator(f'[data-live-tracker-id="{tracker["id"]}"]')
            selected.get_by_role("button", name="Delete").click()
            expect(page.locator("#confirm-message")).to_contain_text(tracker["name"])
            page.locator("#confirm-cancel").click()
            expect(selected).to_be_visible()
            assert app.state.live_tracker_store.get(tracker["id"]) is not None
            selected.get_by_role("button", name="Delete").click()
            with page.expect_response(lambda r: r.request.method == "DELETE" and r.url.endswith(tracker["id"])) as deleted:
                page.locator("#confirm-ok").click()
            assert deleted.value.status == 200
            expect(selected).to_have_count(0)
            expect(rows.get_by_text(other["name"])).to_be_visible()
            assert app.state.live_tracker_store.get(tracker["id"]) is None
            assert app.state.live_tracker_store.get(other["id"]) is not None
            assert not errors, errors
        finally:
            browser.close()
            playwright.stop()


@pytest.mark.parametrize(("surface", "decision"), [
    ("web", "approve"), ("web", "reject"), ("web-ui", "approve"), ("telegram", "approve"),
])
def test_chat_delete_requires_confirming_the_exact_named_tracker(live_fixture, monkeypatch, surface, decision):
    from contextlib import ExitStack
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.web_app import create_app

    f = live_fixture
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    conversation = "telegram:202" if surface == "telegram" else "web:tracker-delete"
    prompt = "「公演のお知らせ」の監視を完全に消して。"

    class DeleteModel:
        def create(self, **kwargs):
            reply = workflow_provider_reply(kwargs)
            if reply is not None:
                return reply
            names = {tool["name"] for tool in (kwargs.get("tools") or [])}
            if acknowledgement := fixture_action_acknowledgement(kwargs):
                return text(acknowledgement)
            if "delete_live_tracker" not in names:
                return use("request_tool_scope", {"capabilities": ["live_tracking"],
                    "tool_names": ["list_live_trackers", "delete_live_tracker"],
                    "required_tool_names": ["delete_live_tracker"]})
            if "live_tracker_list" not in json.dumps(kwargs["messages"]):
                return use("list_live_trackers", {"query": tracker["name"]})
            return use("delete_live_tracker", {"id": tracker["id"]})

    model = DeleteModel()
    orchestrator = AgentOrchestrator(model_client=model)
    app = create_app(f.runtime, orchestrator, f.registry)
    with ExitStack() as sessions:
        if surface == "web-ui":
            from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page
            from playwright.sync_api import expect

            server = sessions.enter_context(_UvicornThread(app, _free_port()))
        else:
            client = sessions.enter_context(TestClient(app))
        app.state.live_tracker_engine.stop()
        tracker = _make_deletion_tracker(app, f, "公演のお知らせ", conversation)
        neighbor = _make_deletion_tracker(app, f, "別の公演", conversation)
        if surface == "web-ui":
            playwright, browser, page, errors = _open_page(server.base_url)
            sessions.callback(playwright.stop)
            sessions.callback(browser.close)
            composer = page.locator("#user-input")
            composer.fill(prompt)
            composer.press("Enter")
            card = page.locator(".approval-bubble")
            expect(card).to_contain_text(tracker["name"])
            expect(card.locator(".approval-actions button")).to_have_text(["1. Delete", "2. Cancel"])
            assert app.state.live_tracker_store.get(tracker["id"])
            composer.fill("1")
            composer.press("Enter")
            expect(page.locator("#messages")).to_contain_text("TRACKER DELETED")
            assert app.state.live_tracker_store.get(tracker["id"]) is None
            assert app.state.live_tracker_store.get(neighbor["id"])
            assert not errors, errors
            return

        if surface == "telegram":
            import asyncio
            from nullion import telegram_app
            from nullion.config import load_settings

            settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "888:abcdefghijklmnopqrstuvwxyz",
                "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "202", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
            service = telegram_app.ChatOperatorService(runtime=f.runtime, settings=settings,
                bot_token=settings.telegram.bot_token, operator_chat_id="202",
                model_client=model, agent_orchestrator=orchestrator)
            wire = []
            cards = []

            class Message:
                chat_id = 202
                chat = SimpleNamespace(id=202)
                from_user = SimpleNamespace(id=202)
                message_id = 301
                text = prompt
                caption = None
                reply_to_message = None

                async def reply_text(self, value, **kwargs):
                    wire.append(value)
                    if markup := kwargs.get("reply_markup"):
                        cards.append((value, [button for row in markup.inline_keyboard for button in row]))
                    return SimpleNamespace(message_id=400 + len(wire), delete=self.delete, edit_text=self.edit_text)

                async def edit_text(self, value, **kwargs):
                    wire.append(value)

                async def delete(self):
                    pass

                async def answer(self, **kwargs):
                    pass

            message = Message()
            context = SimpleNamespace(bot=SimpleNamespace(id=888))
            asyncio.run(service.on_message(SimpleNamespace(update_id=301, message=message), context))
            detail, buttons = cards[-1]
            assert tracker["name"] in detail and "1. Delete" in detail and "2. Cancel" in detail
            assert [button.text for button in buttons] == ["Delete", "Cancel"]
            assert app.state.live_tracker_store.get(tracker["id"])
            callback = SimpleNamespace(message=message, from_user=message.from_user,
                data=buttons[0].callback_data, answer=message.answer)
            asyncio.run(service.on_callback_query(SimpleNamespace(callback_query=callback), context))
            assert any("TRACKER DELETED" in value for value in wire), wire
            assert app.state.live_tracker_store.get(tracker["id"]) is None
            assert app.state.live_tracker_store.get(neighbor["id"])
            return

        response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
        card = response.json()
        assert response.status_code == 200 and card["type"] == "approval_required", card
        assert tracker["name"] in card["tool_detail"]
        assert card["display_choices"] == ["Delete", "Cancel"]
        store = app.state.live_tracker_store
        assert store.get(tracker["id"])
        for broad_mode in ("always", "run"):
            rejected = client.post(f"/api/approve/{card['approval_id']}", json={"mode": broad_mode})
            assert rejected.status_code >= 400, rejected.text
            assert store.get(tracker["id"])
        result = client.post(f"/api/{decision}/{card['approval_id']}", json={"mode": "once"})
        assert result.status_code == 200 and result.json()["ok"], result.text
        assert (store.get(tracker["id"]) is None) == (decision == "approve"), result.text
        assert store.get(neighbor["id"])
        if decision == "approve":
            from nullion.tools import ToolExecutor, ToolInvocation

            assert "TRACKER DELETED" in json.dumps(result.json(), ensure_ascii=False)
            approval = f.runtime.store.get_approval_request(card["approval_id"])
            followup = ToolExecutor(store=f.runtime.store, registry=f.registry).invoke(
                ToolInvocation("different-invocation", "delete_live_tracker", approval.requested_by, {"id": tracker["id"]}))
            assert followup.status == "failed" and followup.output["reason"] == "live_tracker_not_found", followup


def test_live_tracker_stop_returns_not_found_if_delete_wins(live_fixture, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.live_tracking import LiveTrackerStore
    from nullion.web_app import create_app

    f = live_fixture
    app = create_app(f.runtime, f.orchestrator, f.registry)
    with TestClient(app) as client:
        app.state.live_tracker_engine.stop()
        tracker = _make_deletion_tracker(app, f, "Suivi terminé", "web:operator")
        store = app.state.live_tracker_store
        concurrent_store = LiveTrackerStore(store.path)
        stop = store.stop

        def concurrent_delete(ident, workspace):
            assert concurrent_store.delete(ident, workspace)
            return stop(ident, workspace)

        monkeypatch.setattr(store, "stop", concurrent_delete)
        response = client.post(f"/api/live-trackers/{tracker['id']}/stop")
        assert response.status_code == 404
        assert client.get("/api/live-trackers").json()["trackers"] == []


def test_browser_receives_expiry_and_extends_same_tracker(live_fixture):
    from datetime import datetime, timedelta
    from nullion.web_app import create_app
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page
    from playwright.sync_api import expect

    f=live_fixture
    app=create_app(f.runtime,f.orchestrator,f.registry)
    with _UvicornThread(app,_free_port()) as server:
        playwright,browser,page,errors=_open_page(server.base_url)
        try:
            page.locator("#user-input").fill("Vigila la plaza durante 90 segundos.")
            page.locator("#user-input").press("Enter")
            expect(page.locator("#messages")).to_contain_text("Live tracker", timeout=12000)
            engine=app.state.live_tracker_engine
            engine.stop()
            store=app.state.live_tracker_store
            job=store.list("workspace_admin")[0]
            future=datetime.fromisoformat(job["expires_at"])+timedelta(seconds=1)
            store.expire(future)
            notice=store.claim_notice(future)
            # The durable chat receipt must survive a best-effort runtime-event
            # checkpoint failure. Hold a real competing SQLite write transaction
            # instead of waiting for incidental scheduler contention.
            import sqlite3
            with sqlite3.connect(f.runtime.checkpoint_path) as busy:
                busy.execute("BEGIN IMMEDIATE")
                assert engine.deliver(store.get(job["id"]),notice["text"],notice["id"])
                busy.rollback()
            expect(page.locator("#messages")).to_contain_text("Continue for 2 more hours",timeout=10000)
            start=time.monotonic()
            page.locator("#user-input").fill("2")
            page.locator("#user-input").press("Enter")
            expect(page.locator("#messages")).to_contain_text("active again until",timeout=6000)
            assert time.monotonic()-start < 6
            updated=store.get(job["id"])
            assert updated["state"]=="active" and updated["extension_count"]==1
            assert len(store.list("workspace_admin"))==1
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_two_expiries_require_reply_anchor_and_select_exact_tracker(live_fixture):
    from datetime import datetime, timedelta
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion.chat_store import get_chat_store
    from nullion.messaging_turn_graph import PlatformChatRequest, run_platform_chat_request
    f=live_fixture
    chat="web:two-expiries"
    with TestClient(create_app(f.runtime,f.orchestrator,f.registry)) as client:
        client.post("/api/chat",json={"text":"90秒だけ観測してください。","conversation_id":chat})
        store=client.app.state.live_tracker_store
        engine=client.app.state.live_tracker_engine
        engine.stop()
        first=store.list("workspace_admin")[0]
        second=store.create(name="Birch watch",principal_id=first["principal_id"],conversation_id=chat,
            workspace_id=first["workspace_id"],probe=first["probe"],matcher=first["matcher"],
            interval_seconds=first["interval_seconds"],expires_at=datetime.fromisoformat(first["expires_at"]),request_key="second-watch")
        future=datetime.fromisoformat(first["expires_at"])+timedelta(seconds=1)
        store.expire(future)
        notices=[]
        for _ in range(2):
            notice=store.claim_notice(future)
            assert engine.deliver(store.get(notice["tracker_id"]),notice["text"],notice["id"])
            store.finish_notice(notice,True,future)
            notices.append(notice)
        reply=client.post("/api/chat",json={"text":"1","conversation_id":chat}).json()["text"]
        assert "More than one tracker" in reply
        assert all(j["state"]=="expired" for j in store.list("workspace_admin"))
        history=get_chat_store().load_messages(chat)
        expiry=next(m for m in history if (m.get("metadata") or {}).get("live_tracker_id")==first["id"])
        reply=run_platform_chat_request(f.runtime,PlatformChatRequest(
            platform="web",text="2",chat_id=chat,conversation_id=chat,request_id="select-first",
            reply_context={"reply_to_from_bot":True,"reply_to_message_id":"first-expiry","reply_to_text":expiry["text"]},
            model_client=f.model,agent_orchestrator=f.orchestrator))
        assert "active again until" in reply.text
        assert store.get(first["id"])["state"]=="active"
        assert store.get(second["id"])["state"]=="expired"


@pytest.mark.parametrize("option,expected", [("1","active again until"),("4","stay stopped")])
def test_telegram_expiry_choice_runs_real_handler_once(live_fixture, monkeypatch, option, expected, record_property):
    import asyncio
    from datetime import timedelta
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion import telegram_app, telegram_entrypoint
    from nullion.config import load_settings
    from nullion.live_tracking import utcnow
    f=live_fixture
    wire=[]
    async def send_expiry(token,target,text,**kwargs):
        wire.append(text)
        return True  # External Telegram transport boundary only.
    monkeypatch.setattr(telegram_entrypoint,"_send_operator_telegram_delivery",send_expiry)
    monkeypatch.setenv("NULLION_TELEGRAM_BOT_TOKEN","123456:abcdefghijklmnopqrstuvwxyz")
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID","123")
    settings=load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN":"123456:abcdefghijklmnopqrstuvwxyz",
        "NULLION_TELEGRAM_OPERATOR_CHAT_ID":"123","NULLION_TELEGRAM_CHAT_ENABLED":"true"})
    with TestClient(create_app(f.runtime,f.orchestrator,f.registry)) as client:
        store=client.app.state.live_tracker_store
        engine=client.app.state.live_tracker_engine
        engine.stop()
        now=utcnow()
        job=store.create(name="Aspen observation",principal_id="telegram:123",conversation_id="telegram:123",
            workspace_id="workspace_admin",probe=[{"tool_name":"observation_read","arguments":{"url":"https://example.test/observation"}}],
            matcher={"kind":"structured","conditions":[{"step":0,"pointer":"/available","op":"equals","value":True}]},
            interval_seconds=5,expires_at=now+timedelta(seconds=30),request_key="telegram-expiry",now=now)
        store.expire(now+timedelta(seconds=31))
        notice=store.claim_notice(now+timedelta(seconds=31))
        assert engine.deliver(store.get(job["id"]),notice["text"],notice["id"])
        class Sent:
            message_id=501
            async def edit_text(self,text,**kwargs):return self
            async def delete(self):pass
        class Message:
            text=option
            message_id=502
            caption=None
            from_user=SimpleNamespace(id=123,first_name="Example",last_name="",username="example")
            reply_to_message=SimpleNamespace(message_id=501,text=notice["text"],caption=None,from_user=SimpleNamespace(id=999,is_bot=True))
            async def send_action(self,action):pass
            async def reply_text(self,text,**kwargs):
                wire.append(text)
                return Sent()
        message=Message()
        message.chat=SimpleNamespace(id=123,send_action=message.send_action)
        service=telegram_app.ChatOperatorService(runtime=f.runtime,settings=settings,
            bot_token=settings.telegram.bot_token,operator_chat_id="123",model_client=f.model,agent_orchestrator=f.orchestrator)
        update=SimpleNamespace(update_id=502,message=message)
        samples=[]
        async def deliver():
            for _ in range(2):
                started=time.monotonic()
                task=asyncio.create_task(service.on_message(update,SimpleNamespace(bot=None)))
                done,_=await asyncio.wait({task},timeout=2)
                if not done:
                    task.cancel()
                    await asyncio.wait({task},timeout=2)
                assert done, 'The completed numeric action did not finish its typing keepalive'
                await task
                samples.append(time.monotonic()-started)
        asyncio.run(deliver())
        record_property('telegram_choice_average_seconds',sum(samples)/len(samples))
        record_property('telegram_choice_max_seconds',max(samples))
        assert sum(samples)/len(samples)<1 and max(samples)<2
        assert len([s for s in wire if expected in s])==1,wire
        assert len(store.list("workspace_admin"))==1
        assert store.get(job["id"])["state"]==("active" if option=="1" else "stopped")
        assert f.model.agent_calls==0 and f.model.classifier_calls==0


def test_silent_tracker_expiry_ack_survives_busy_chat(live_fixture):
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion.live_tracking import utcnow
    f=live_fixture
    chat="web:busy-expiry"
    with TestClient(create_app(f.runtime,f.orchestrator,f.registry)) as client:
        client.post("/api/chat",json={"text":"Observe the slot for 90 seconds.","conversation_id":chat})
        store=client.app.state.live_tracker_store
        job=store.list("workspace_admin")[0]
        assert not job["require_start_receipt"]
        for i in range(40):
            f.runtime.store.add_conversation_event({"event_type":"conversation.chat_turn","conversation_id":chat,
                "created_at":utcnow().isoformat(),"turn_id":f"busy-{i}","user_message":"別件", "assistant_reply":"完了", "tool_results":[]})
        assert client.app.state.live_tracker_engine.ready_to_deliver(store.get(job["id"]))


@pytest.mark.parametrize("selection,expected", [("3", "active again until"), ("4", "stay stopped")])
def test_committed_expiry_choice_survives_real_sqlite_writer(live_fixture, monkeypatch, selection, expected):
    import sqlite3
    from datetime import datetime, timedelta
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion.runtime import bootstrap_persistent_runtime
    f=live_fixture
    chat="web:contended-choice"
    with TestClient(create_app(f.runtime,f.orchestrator,f.registry)) as client:
        client.post("/api/chat",json={"text":"90秒だけ観測してください。","conversation_id":chat})
        store=client.app.state.live_tracker_store
        engine=client.app.state.live_tracker_engine
        engine.stop()
        original=store.list("workspace_admin")[0]
        future=datetime.fromisoformat(original["expires_at"])+timedelta(seconds=1)
        store.expire(future)
        notice=store.claim_notice(future)
        assert engine.deliver(store.get(original["id"]),notice["text"],notice["id"])
        store.finish_notice(notice,True,future)
        committed=threading.Event()
        locked=threading.Event()
        release=threading.Event()
        real_connect=sqlite3.connect

        def writer():
            assert committed.wait(10)
            with real_connect(str(store.path),timeout=3) as connection:
                connection.execute("BEGIN IMMEDIATE")
                connection.execute("UPDATE runtime_meta SET value=value WHERE key='format_version'")
                locked.set()
                assert release.wait(25)

        class ObservedConnection(sqlite3.Connection):
            def __init__(self,*args,**kwargs):
                super().__init__(*args,**kwargs)
                self.choice_changed=False
                def trace(sql):
                    if sql.startswith("UPDATE live_tracker_choices SET selected="):
                        self.choice_changed=True
                self.set_trace_callback(trace)
            def __exit__(self,*args):
                result=super().__exit__(*args)  # Real SQLite commit first.
                if self.choice_changed:
                    committed.set()
                    assert locked.wait(5), "External writer did not acquire its real lock"
                return result

        def observed_connect(database,*args,**kwargs):
            if str(database)==str(store.path):
                kwargs.setdefault("factory",ObservedConnection)
            return real_connect(database,*args,**kwargs)

        worker=threading.Thread(target=writer,daemon=True)
        worker.start()
        calls=f.model.agent_calls+f.model.classifier_calls
        monkeypatch.setattr(sqlite3,"connect",observed_connect)
        started=time.monotonic()
        try:
            response=client.post("/api/chat",json={"text":selection,"conversation_id":chat})
            elapsed=time.monotonic()-started
            assert response.status_code==200,response.text
            assert expected in response.json()["text"],response.json()
            assert "database is locked" not in response.json()["text"]
            assert elapsed < 2, f"Secondary persistence blocked the receipt for {elapsed:.2f}s"
            assert f.model.agent_calls+f.model.classifier_calls==calls
        finally:
            release.set()
            worker.join(timeout=5)
            monkeypatch.setattr(sqlite3,"connect",real_connect)
        assert not worker.is_alive()
        job=store.get(original["id"])
        assert job["state"]==("active" if selection=="3" else "stopped")
        assert len(store.list("workspace_admin"))==1
        if selection=="3":
            assert job["extension_count"]==1
            # A fresh runtime has no secondary extended chat event. The
            # committed choice must still permit later live notifications.
            fresh=bootstrap_persistent_runtime(f.tmp_path/"runtime.db")
            fresh_app=create_app(fresh,f.orchestrator,f.registry)
            assert fresh_app.state.live_tracker_engine.ready_to_deliver(job)
            store.expire(datetime.fromisoformat(job["expires_at"])+timedelta(seconds=1))
            expired=store.get(job["id"])
            assert expired["extension_offer_id"] != expired["window_extension_choice_id"]
            assert fresh_app.state.live_tracker_engine.ready_to_deliver(expired), "New expiry menus must preserve the current window's durable authorization"
        # Once the writer is gone the actual bounded log can be flushed.
        f.runtime.checkpoint_conversation_events(timeout_seconds=2)
        with real_connect(str(store.path)) as connection:
            rows=connection.execute("SELECT payload FROM conversation_events WHERE collection='conversation_events'").fetchall()
        assert any(json.loads(p).get("user_message")==selection and expected in json.loads(p).get("assistant_reply","") for p, in rows)


def test_busy_before_choice_keeps_option_retryable(live_fixture):
    import sqlite3
    from datetime import datetime,timedelta
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    f=live_fixture
    chat="web:busy-before-choice"
    with TestClient(create_app(f.runtime,f.orchestrator,f.registry)) as client:
        client.post("/api/chat",json={"text":"Observe for 90 seconds.","conversation_id":chat})
        store=client.app.state.live_tracker_store
        engine=client.app.state.live_tracker_engine
        engine.stop()
        job=store.list("workspace_admin")[0]
        future=datetime.fromisoformat(job["expires_at"])+timedelta(seconds=1)
        store.expire(future)
        notice=store.claim_notice(future)
        assert engine.deliver(store.get(job["id"]),notice["text"],notice["id"])
        store.finish_notice(notice,True,future)
        lock=sqlite3.connect(str(store.path))
        lock.execute("BEGIN IMMEDIATE")
        lock.execute("UPDATE runtime_meta SET value=value WHERE key='format_version'")
        try:
            response=client.post("/api/chat",json={"text":"2","conversation_id":chat})
            assert response.status_code==200
            assert "same number again" in response.json()["text"]
            assert "database is locked" not in response.json()["text"]
        finally:
            lock.rollback();lock.close()
        assert store.get(job["id"])["state"]=="expired"
        offer=store.get(job["id"])["extension_offer_id"]
        assert store.extension_offer(offer)["selected"] is None
        response=client.post("/api/chat",json={"text":"2","conversation_id":chat})
        assert "active again until" in response.json()["text"]
        assert store.get(job["id"])["extension_count"]==1


def test_real_web_pause_cause_repair_resume_and_match(live_fixture, monkeypatch):
    from nullion.web_app import create_app
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page
    from playwright.sync_api import expect
    f=live_fixture
    f.model.semantic=True
    monkeypatch.setenv('NULLION_WEB_STATUS_CACHE_TTL_S','60')
    app=create_app(f.runtime,f.orchestrator,f.registry)
    with _UvicornThread(app,_free_port()) as server:
        playwright,browser,page,errors=_open_page(server.base_url)
        try:
            page.locator('#user-input').fill('راقب اللوحة لمدة 90 ثانية وأبلغني عند تعيين الرصيف')
            page.locator('#user-input').press('Enter')
            expect(page.locator('#messages')).to_contain_text('Live tracker',timeout=15000)
            wait_for(lambda: app.state.live_tracker_store.list("workspace_admin")[0]['last_outcome']=='no_match')
            f.source.extra={'details':'z'*20000}
            page.locator('#sidebar [data-view="trackers"]').click()
            row=page.locator('#live-trackers-dash [data-live-tracker-id]')
            expect(row).to_contain_text('Paused',timeout=45000)
            expect(row).to_contain_text('more text than one check can read')
            expect(row).to_contain_text('Ask me to watch a smaller part of the page')
            expect(page.locator('#messages')).to_contain_text('Ask me to watch a smaller part of the page',timeout=15000)
            paused=app.state.live_tracker_store.list("workspace_admin")[0]
            assert paused['consecutive_errors']==3 and paused['last_problem']['code']=='observation_too_large'
            before=f.source.reads
            time.sleep(1)
            assert f.source.reads==before
            f.source.extra={}
            row.get_by_role('button',name='Resume',exact=True).click()
            expect(row).to_contain_text('no match yet',timeout=15000)
            assert app.state.live_tracker_store.list("workspace_admin")[0]['last_problem'] is None
            f.source.available=True
            f.source.slot='B7'
            expect(page.locator('#messages')).to_contain_text('Slot B7 is available.',timeout=15000)
            expect(row).to_contain_text('Match found',timeout=15000)
            with app.state.live_tracker_store.connection() as db:
                rows=[dict(r) for r in db.execute('SELECT kind,state,text FROM live_tracker_notifications')]
            assert sum(r['kind']=='blocked' and r['state']=='sent' for r in rows)==1
            assert sum(r['kind']=='matched' and r['state']=='sent' for r in rows)==1
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_real_web_reconnect_recovers_expiry_notice_once_without_reload(live_fixture):
    from nullion.web_app import create_app
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page
    from playwright.sync_api import expect
    f=live_fixture
    f.model.duration=30
    app=create_app(f.runtime,f.orchestrator,f.registry)
    with _UvicornThread(app,_free_port()) as server:
        playwright,browser,page,errors=_open_page(server.base_url)
        try:
            page.locator('#user-input').fill('راقب اللوحة لمدة 30 ثانية')
            page.locator('#user-input').press('Enter')
            expect(page.locator('#messages')).to_contain_text('Live tracker',timeout=15000)
            expect(page.locator('#messages .typing-bubble, #messages .status-bubble')).to_have_count(0)
            # Only the real browser transport is disconnected. The application,
            # worker, clock, SQLite and durable history continue normally.
            page.context.set_offline(True)
            page.evaluate('ws.close()')
            wait_for(lambda: app.state.live_tracker_store.list('workspace_admin')[0]['state']=='expired',timeout=40)
            wait_for(lambda: app.state.live_tracker_store.list('workspace_admin')[0]['notification_status']=='sent')
            assert 'Live tracker expired:' not in page.locator('#messages').inner_text()
            page.context.set_offline(False)
            # Reconnect uses an existing bounded exponential backoff of up to
            # 30 seconds. Recovery must happen without a reload once it opens.
            expect(page.locator('#messages')).to_contain_text('Live tracker expired:',timeout=35000)
            notices=page.locator('#messages .bubble[data-live-notice-id]')
            expect(notices).to_have_count(1)
            page.evaluate('ws.close()')
            expect(page.locator('#status-dot')).to_have_class('connected',timeout=15000)
            time.sleep(1)
            expect(notices).to_have_count(1)
            with app.state.live_tracker_store.connection() as db:
                assert db.execute("SELECT COUNT(*) FROM live_tracker_notifications WHERE kind='expired' AND state='sent'").fetchone()[0]==1
        finally:
            page.context.set_offline(False)
            browser.close()
            playwright.stop()


def test_real_browser_connection_failure_pauses_with_specific_repair_notice(live_fixture,monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion.plugins.browser_plugin import register_browser_tools
    from tests.e2e.test_web_surface_contracts import _free_port
    from nullion.chat_store import get_chat_store
    f=live_fixture
    port=_free_port()
    monkeypatch.setenv('NULLION_BROWSER_BACKEND','cdp')
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL',f'http://127.0.0.1:{port}')
    register_browser_tools(f.registry)
    with TestClient(create_app(f.runtime,f.orchestrator,f.registry)) as client:
        response=client.post('/api/live-trackers',json={
            'name':'Browser connection watch','duration_seconds':90,'interval_seconds':5,
            'conversation_id':'web:browser-health',
            'probe':[{'tool_name':'browser_navigate','arguments':{'url':'https://example.com'}}],
            'matcher':{'kind':'semantic','instruction':'観測','history_mode':'snapshot'},
        })
        assert response.status_code==200,response.json()
        wait_for(lambda: client.get('/api/live-trackers').json()['trackers'][0]['state']=='blocked',timeout=35)
        job=client.get('/api/live-trackers').json()['trackers'][0]
        assert job['checks']==3 and job['last_problem']['code']=='browser_connection_unavailable'
        wait_for(lambda: client.get('/api/live-trackers').json()['trackers'][0]['notification_status']=='sent')
        messages=get_chat_store().load_messages('web:browser-health')
        notice=next(m for m in messages if (m.get('metadata') or {}).get('live_tracker_id')==job['id'])
        assert 'The browser could not be reached.' in notice['text'] and 'econnect the browser' in notice['text']
        assert 'Connection refused' not in notice['text'] and str(port) not in notice['text']
        assert f.model.semantic_calls==0


@pytest.mark.parametrize('option', ['1','4'])
@pytest.mark.parametrize('same_name', [False,True])
def test_two_expired_trackers_support_numbered_target_selection_and_busy_retry(live_fixture,option,same_name):
    from datetime import datetime,timedelta
    import sqlite3
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    f=live_fixture
    chat='web:multiple-expiry-choices'
    with TestClient(create_app(f.runtime,f.orchestrator,f.registry)) as client:
        client.post('/api/chat',json={'text':'90秒だけ観測してください','conversation_id':chat})
        store=client.app.state.live_tracker_store
        engine=client.app.state.live_tracker_engine
        engine.stop()
        first=store.list('workspace_admin')[0]
        second=store.create(name=first['name'] if same_name else '新しい観測',principal_id=first['principal_id'],conversation_id=chat,
            workspace_id=first['workspace_id'],probe=first['probe'],matcher=first['matcher'],
            interval_seconds=5,expires_at=datetime.fromisoformat(first['expires_at']),request_key='other-expiry')
        future=datetime.fromisoformat(first['expires_at'])+timedelta(seconds=1)
        store.expire(future)
        for _ in range(2):
            notice=store.claim_notice(future)
            assert engine.deliver(store.get(notice['tracker_id']),notice['text'],notice['id'])
            store.finish_notice(notice,True,future)
        reply=client.post('/api/chat',json={'text':option,'conversation_id':chat}).json()['text']
        assert 'Reply with its number' in reply and '1.' in reply and '2.' in reply
        event=f.runtime.store.list_recent_conversation_events(chat,event_type='conversation.chat_turn',limit=1)[0]
        choices=event['tool_results'][0]['output']['tracker_choices']
        chosen=store.extension_offer(choices[1]['choice_id'])['tracker_id']
        untouched=first['id'] if chosen==second['id'] else second['id']
        lock=sqlite3.connect(str(store.path));lock.execute('BEGIN IMMEDIATE')
        try:
            reply=client.post('/api/chat',json={'text':'2','conversation_id':chat}).json()['text']
            assert 'Storage is busy' in reply and 'Reply with its number' in reply
        finally:
            lock.rollback();lock.close()
        assert all(j['state']=='expired' for j in store.list('workspace_admin'))
        reply=client.post('/api/chat',json={'text':'2','conversation_id':chat}).json()['text']
        assert ('active again until' if option=='1' else 'stay stopped') in reply
        assert store.get(chosen)['state']==('active' if option=='1' else 'stopped')
        assert store.get(untouched)['state']=='expired'
        assert (store.get(chosen).get('extension_count') or 0)==(1 if option=='1' else 0)


def test_legacy_ambiguous_expiry_reply_upgrades_to_numbered_target_selection(live_fixture):
    from datetime import datetime,timedelta,timezone
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion.chat_store import get_chat_store
    f=live_fixture;chat='web:legacy-expiry-choice'
    with TestClient(create_app(f.runtime,f.orchestrator,f.registry)) as client:
        client.post('/api/chat',json={'text':'90秒だけ観測してください','conversation_id':chat})
        store=client.app.state.live_tracker_store;engine=client.app.state.live_tracker_engine;engine.stop()
        first=store.list('workspace_admin')[0]
        store.create(name='別の観測',principal_id=first['principal_id'],conversation_id=chat,
            workspace_id=first['workspace_id'],probe=first['probe'],matcher=first['matcher'],interval_seconds=5,
            expires_at=datetime.fromisoformat(first['expires_at']),request_key='legacy-other')
        future=datetime.fromisoformat(first['expires_at'])+timedelta(seconds=1);store.expire(future)
        for _ in range(2):
            notice=store.claim_notice(future);assert engine.deliver(store.get(notice['tracker_id']),notice['text'],notice['id'])
            store.finish_notice(notice,True,future)
        # The old version persisted only a typed ambiguity reason and the
        # original numeric action; no target-selection fields existed yet.
        old_reply='複数の観測が終了しています。'
        f.runtime.store.add_conversation_event({'event_type':'conversation.chat_turn','conversation_id':chat,
            'created_at':datetime.now(timezone.utc).isoformat(),'turn_id':'old-ambiguity','user_message':'4',
            'assistant_reply':old_reply,'tool_results':[{'tool_name':'resume_live_tracker','status':'failed',
                'output':{'reason':'live_tracker_choice_ambiguous'}}]})
        get_chat_store().save_message(chat,'bot',old_reply,metadata={'runtime_turn_id':'old-ambiguity'})
        reply=client.post('/api/chat',json={'text':'1','conversation_id':chat}).json()['text']
        assert 'Reply with its number' in reply and 'option 4' in reply
        assert all(j['state']=='expired' for j in store.list('workspace_admin'))
        reply=client.post('/api/chat',json={'text':'1','conversation_id':chat}).json()['text']
        assert 'stay stopped' in reply
        assert sorted(j['state'] for j in store.list('workspace_admin'))==['expired','stopped']


def test_model_settings_repair_reaches_existing_live_tracker(live_fixture,monkeypatch):
    from dataclasses import dataclass
    from fastapi.testclient import TestClient
    from nullion import model_clients
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.model_clients import ModelClientTimeoutError
    from nullion.web_app import create_app
    from nullion.chat_store import get_chat_store
    f=live_fixture
    f.model.semantic=True
    seen=[]
    controls={'broken':False}
    @dataclass
    class Provider:
        model:str='old-connection'
        reasoning_effort:str='high'
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            if str(kw.get('system') or '').startswith('Evaluate only the supplied current observations'):
                seen.append((self.model,self.reasoning_effort))
                if self.model=='old-connection' and controls['broken']:
                    raise ModelClientTimeoutError('private old connection')
            return f.model.create(**kw)
    parent=Provider()
    new_parent=Provider('repaired-connection')
    monkeypatch.setattr(model_clients,'build_model_client_from_settings',lambda settings:new_parent)
    f.orchestrator=AgentOrchestrator(model_client=parent)
    chat='web:model-repair'
    monkeypatch.setenv('NULLION_ADMIN_FORCED_MODEL','')
    monkeypatch.setenv('NULLION_ADMIN_FORCED_PROVIDER','')
    app=create_app(f.runtime,f.orchestrator,f.registry)
    with TestClient(app) as client:
        # Get the existing source URL through a normal user turn and registered
        # tools, retaining real setup validation and persistence.
        response=client.post('/api/chat',json={'text':'راقب اللوحة لثلاث دقائق','conversation_id':chat})
        assert response.status_code==200,response.text
        controls['broken']=True  # Connection fails after valid setup, not before it.
        store=app.state.live_tracker_store
        wait_for(lambda: store.list('workspace_admin')[0]['consecutive_errors']>=1)
        before=store.list('workspace_admin')[0]
        result=client.post('/api/config/model-force',json={'model_name':'repaired-connection','model_provider':'codex'})
        assert result.status_code==200,result.text
        wait_for(lambda: store.get(before['id'])['last_outcome']=='no_match',timeout=15)
        repaired=store.get(before['id'])
        assert repaired['expires_at']==before['expires_at'] and repaired['consecutive_errors']==0
        assert repaired['last_problem'] is None
        assert ('repaired-connection','low') in seen
        assert parent.reasoning_effort=='high' and new_parent.reasoning_effort=='high'
        assert f.orchestrator.model_client is new_parent
        f.source.available=True
        f.source.slot='B7'
        wait_for(lambda: store.get(before['id'])['state']=='matched',timeout=15)
        wait_for(lambda: store.get(before['id'])['notification_status']=='sent')
        messages=get_chat_store().load_messages(chat)
        assert any('Slot B7 is available.' in row['text'] for row in messages)
        assert len(store.list('workspace_admin'))==1


@pytest.mark.parametrize('prompt', ['Set it again', '再開して', 'Vuelve a activarlo'])
def test_expired_tracker_resume_menu_numeric_renewal_and_alert(live_fixture, prompt):
    from datetime import datetime, timedelta
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion.chat_store import get_chat_store
    f = live_fixture
    chat = 'web:renew-window'
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        client.post('/api/chat', json={'text':'Observe this source for 90 seconds.', 'conversation_id':chat})
        store = client.app.state.live_tracker_store
        engine = client.app.state.live_tracker_engine
        engine.stop()
        job = store.list('workspace_admin')[0]
        # Expiry remains deliverable even if the secondary setup receipt was lost.
        store.expire(datetime.fromisoformat(job['expires_at'])+timedelta(seconds=1))
        expired = store.get(job['id'])
        expired['require_start_receipt'] = True
        with store.connection() as db:
            store._save(db, expired)
        assert engine.ready_to_deliver(expired)
        # An unrelated background menu must not steal a subsequent numeric
        # answer to the exact tracker selected by this tool-generated menu.
        other=store.create(name='Other observation',principal_id=job['principal_id'],conversation_id=chat,
            workspace_id=job['workspace_id'],probe=job['probe'],matcher=job['matcher'],interval_seconds=5,
            expires_at=datetime.fromisoformat(job['expires_at']),request_key='other-window')
        store.expire(datetime.fromisoformat(job['expires_at'])+timedelta(seconds=1))
        for pending in [store.get(job['id']),store.get(other['id'])]:
            offer=store.extension_offer(pending['extension_offer_id'])
            assert engine.deliver(pending,offer['text'],offer['notice_id'])
        phase = 0
        def resume_model(**kw):
            nonlocal phase
            protocol_reply = workflow_provider_reply(kw)
            if protocol_reply is not None: return protocol_reply
            if not kw.get('tools'): return text('{}')
            phase += 1
            if phase == 1:
                return use('request_tool_scope', {'capabilities':['live_tracking'], 'tracking_mode':'live',
                    'tool_names':['resume_live_tracker'], 'required_tool_names':['resume_live_tracker'],
                    'reason':'Continue the selected saved observation.'})
            if phase == 2:
                return use('resume_live_tracker', {'id':job['id']})
            return text('Processed.')
        f.model.create = resume_model
        reply = client.post('/api/chat', json={'text':prompt,'conversation_id':chat})
        assert '1. Continue for 1 more hour.' in reply.json()['text'], reply.json()
        assert "required step failed" not in reply.json()['text']
        # The menu came from a tool result, even if the background expiration
        # message was never seen. A numeric answer must still consume it.
        chosen = client.post('/api/chat', json={'text':'1','conversation_id':chat})
        assert 'active again' in chosen.json()['text'], chosen.json()
        active = store.get(job['id'])
        assert active['state']=='active' and len(store.list('workspace_admin'))==2
        assert store.get(other['id'])['state']=='expired'
        assert active['probe']==job['probe'] and active['extension_count']==1
        f.source.available=True; f.source.slot='C9'
        from nullion.live_tracking import LiveTrackerEngine
        restarted_engine = LiveTrackerEngine(store, registry=f.registry, runtime_store=f.runtime.store,
                                             deliver=engine.deliver, model_client=f.model)
        claimed, token=store.claim(1)
        restarted_engine.check_once(claimed,token)
        notice=store.claim_notice()
        assert notice['kind']=='matched'
        assert engine.deliver(store.get(job['id']),notice['text'],notice['id'])
        store.finish_notice(notice,True)
        alerts=[m for m in get_chat_store().load_messages(chat) if (m.get('metadata') or {}).get('source')=='live_tracker']
        matched=[m for m in alerts if 'C9' in m['text']]
        assert len(matched)==1


def test_invalid_model_menu_keeps_the_draft_without_running_a_paired_tool(live_fixture):
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app

    f = live_fixture
    draft = "Please tell me how long to monitor."
    foreground_calls = []

    def provider(**kwargs):
        offered = {tool["name"] for tool in kwargs.get("tools", [])}
        if "PresentUserChoices" not in offered:
            return text("{}")
        foreground_calls.append(offered)
        response = use("PresentUserChoices", {"question": "How long?", "options": ["Same", "Same"]})
        response["content"].append({"type": "text", "text": draft})
        response["content"].extend(use("request_tool_scope", {"tracking_mode": "live"})["content"])
        return response

    f.model.create = provider
    with TestClient(create_app(f.runtime, f.orchestrator, f.registry)) as client:
        conversation = "web:malformed-choice"
        reply = client.post("/api/chat", json={
            "conversation_id": conversation, "text": "Ask me how long to monitor this source.",
        })
        assert reply.status_code == 200
        assert reply.json()["text"] == draft
        turn = f.runtime.store.list_recent_conversation_events(
            conversation, event_type="conversation.chat_turn", limit=1,
        )[-1]
        assert "numbered_choices" not in turn
        assert turn["tool_results"] == []
        assert client.get("/api/live-trackers").json()["trackers"] == []
        assert len(foreground_calls) == 1


def _tracker_row(name):
    return {"id": "t-" + name, "name": name, "state": "active", "interval_seconds": 5, "checks": 0,
            "expires_at": "2099-01-01T00:00:00Z", "last_checked_at": None, "last_problem": None}


def test_panel_refresh_asked_for_during_a_running_one_is_not_lost(live_fixture):
    from nullion.web_app import create_app
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page

    f = live_fixture
    with _UvicornThread(create_app(f.runtime, f.orchestrator, f.registry), _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.wait_for_function("() => !dashboardRefreshPromise && !dashboardEventRefreshTimer")
            reads, shown = page.evaluate("""async (row) => {
                const original = window.fetch, scheduled = scheduleDashboardRefresh;
                scheduleDashboardRefresh = () => {};  // Only the three calls below count.
                while (dashboardRefreshPromise) await dashboardRefreshPromise;  // One can have started since the wait above.
                let reads = 0, open;
                const gate = new Promise(resolve => { open = resolve; });
                window.fetch = async (...args) => {
                    const answer = await original(...args);
                    if (!String(args[0]).startsWith('/api/status?full=1')) return answer;
                    const number = ++reads;
                    const data = await answer.json();
                    if (number === 1) await gate;
                    return new Response(JSON.stringify({...data, live_trackers: number === 1 ? [] : [row]}),
                        {status: 200, headers: {'Content-Type': 'application/json'}});
                };
                try {
                    const all = [refreshDashboard(), refreshDashboard(), refreshDashboard()];
                    open();
                    await Promise.all(all);
                } finally { window.fetch = original; scheduleDashboardRefresh = scheduled; }
                return [reads, document.querySelector('#live-trackers-dash').textContent];
            }""", _tracker_row("Cedar slot watch"))
            assert "Cedar slot watch" in shown  # Read in the same call. A later real refresh finds no tracker.
            assert reads == 2, "Several requests during one refresh need exactly one more"
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_saved_status_shows_a_tracker_created_since(live_fixture, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app

    monkeypatch.setenv("NULLION_WEB_STATUS_CACHE_TTL_S", "60")
    f = live_fixture
    app = create_app(f.runtime, f.orchestrator, f.registry)
    with TestClient(app) as client:
        assert client.get("/api/status?full=1").json()["live_trackers"] == []
        rows = [_tracker_row("new")]
        monkeypatch.setattr(app.state.live_tracker_store, "list", lambda *args, **kwargs: rows)
        answer = client.get("/api/status?full=1")
    assert answer.headers["X-Nullion-Status-Cache"] == "hit"
    assert [row["id"] for row in answer.json()["live_trackers"]] == ["t-new"]

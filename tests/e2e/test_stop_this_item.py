"""A change to "this" uses the message Nullion just sent, or the only item that fits."""
import json
import os
import re

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, text
from tests.e2e.test_tracker_reminder_change_records import app, create, invoke  # noqa: F401
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")
NAMES = ["list_live_trackers", "stop_live_tracker"]


class Model:
    """Stops a tracker only when the request it receives says which one is meant."""

    def __init__(self):
        self.notices, self.named = [], None

    def create(self, **options):
        if reply := workflow_provider_reply(options, completion=True):
            return reply
        if is_tool_scope_request(options):
            return text('{"capabilities":[],"confidence":1}')
        names = {tool["name"] for tool in options.get("tools") or ()}
        if not names:
            return text("[]")
        seen = json.dumps(options["messages"], ensure_ascii=False).replace("\\", "")
        if '"state": "stopped"' in seen and "stop_live_tracker-id" in seen:
            return text("止めました")
        if "request_tool_scope-id" not in seen:
            return call("request_tool_scope", {"capabilities": ["live_tracking"], "tool_names": NAMES,
                        "required_tool_names": NAMES, "tracking_mode": "live"})
        self.notices = re.findall(r'"kind": "live_tracker", "id": "(\w+)", "sent_at": "[^"]+", "after_last_answer": true', seen)
        only = re.findall(r'"only_target": \{"id": "(\w+)"', seen)
        if self.named and "list_live_trackers-id" in seen:
            only = [self.named]
        if target := (self.notices or only)[-1:]:
            return call("stop_live_tracker", {"id": target[0]})
        if "list_live_trackers-id" not in seen:
            return call("list_live_trackers", {})
        return text("どれですか")


def ask(client, message="これを止めて"):
    response = client.post("/api/chat", json={"text": message, "conversation_id": "web:operator"})
    assert response.status_code == 200, response.text
    return response.json()


@pytest.fixture
def chat(app):  # noqa: F811
    client, store, runtime, _, old = app
    model = Model()
    old.create = model.create
    return client, store, runtime, model


def states(store, *idents):
    return [store.get(ident, "workspace_admin")["state"] for ident in idents]


def test_this_means_the_update_that_was_just_sent(chat):
    client, store, _, model = chat
    first, second = create(client, "雨"), create(client, "雪")
    assert client.app.state.live_tracker_engine.deliver(store.get(first, "workspace_admin"), "🔔 雨の更新", "notice-1")
    reply = ask(client)
    assert model.notices == [first]
    assert states(store, first, second) == ["stopped", "active"], reply


def test_the_only_running_tracker_is_meant_without_an_update(chat):
    client, store, _, model = chat
    first, second = create(client, "雨"), create(client, "雪")
    assert client.post(f"/api/live-trackers/{first}/stop").status_code == 200
    reply = ask(client)
    assert model.notices == []
    assert states(store, first, second) == ["stopped", "stopped"], reply


def test_two_running_trackers_still_need_a_question(chat):
    client, store, *_ = chat
    first, second = create(client, "雨"), create(client, "雪")
    ask(client)
    assert states(store, first, second) == ["active", "active"]


def test_a_named_tracker_is_never_swapped_for_the_only_running_one(chat):
    client, store, _, model = chat
    first, second = create(client, "雨"), create(client, "雪")
    assert client.post(f"/api/live-trackers/{first}/stop").status_code == 200
    model.named = first
    ask(client, "雨の監視を止めて")
    assert states(store, first, second) == ["stopped", "active"]


def test_the_lists_say_which_kind_and_which_change_they_settle(app):  # noqa: F811
    client, _, _, registry, _ = app
    running, stopped = create(client, "雨"), create(client, "雪")
    assert client.post(f"/api/live-trackers/{stopped}/stop").status_code == 200
    reminder = invoke(registry, "set_reminder", text="水", due_in_seconds=3600).output["task_id"]
    trackers = invoke(registry, "list_live_trackers").output["only_target"]
    reminders = invoke(registry, "list_reminders").output["only_target"]
    assert (trackers["id"], trackers["kind"]) == (running, "live tracker")
    assert (reminders["id"], reminders["kind"]) == (reminder, "reminder")
    # A stopped tracker can be changed too, so one running tracker does not settle a change.
    assert "stop or pause" in trackers["note"] and "change" not in trackers["note"]
    # A bare "stop this" fits both kinds, and each list says so.
    assert all("check the other kinds" in row["note"] for row in (trackers, reminders))

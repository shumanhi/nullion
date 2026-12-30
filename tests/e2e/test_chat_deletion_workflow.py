"""Deleting chats through the real routes, with a second process and a restart."""
from datetime import UTC, datetime, timedelta
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import isolate

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def test_deleted_chats_stay_away(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import chat_store
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setattr(chat_store, "_local_history_timezone", lambda: UTC)
    monkeypatch.delenv("NULLION_DATA_RETENTION_DAYS", raising=False)
    monkeypatch.delenv("NULLION_DATA_RETENTION_TYPES", raising=False)
    noon = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(hours=12)
    chats = (("telegram:1", "avant", 6), ("telegram:1", "jour", 5), ("telegram:1", "après", 1),
             ("web:seul", "seul", 3), ("web:vieux", "vieux", 60))
    for chat, words, days in chats:
        runtime.store.add_conversation_event({
            "event_type": "conversation.chat_turn", "event_id": words, "turn_id": words, "conversation_id": chat,
            "workspace_id": "workspace_admin", "created_at": (noon - timedelta(days=days)).isoformat(),
            "user_message": f"{words}?", "assistant_reply": f"{words}!", "history_state": "terminal"})
    runtime.checkpoint()
    path = runtime.checkpoint_path
    other = bootstrap_persistent_runtime(path)

    def shown(client):
        client.get("/api/history/channels?sync_runtime=true")
        return {row["text"].rstrip("?!") for chat in {chat for chat, _, _ in chats}
                for row in client.get(f"/api/chat/history/{chat}").json()["messages"]}

    with TestClient(create_app(runtime, None, ToolRegistry())) as client:
        assert shown(client) == {words for _, words, _ in chats}
        day = (noon - timedelta(days=5)).date().isoformat()
        assert client.delete(f"/api/history/conversations/telegram:1/{day}").json()["deleted"] == 2
        assert client.delete("/api/chat/history/web:seul").json()["ok"] is True
        limit = {"data_retention_days": 30, "data_retention_types": ["chat"]}
        assert client.post("/api/doctor/cleanup", json=limit).json()["removed"]["chat_events"] == 0  # Nobody was asked.
        removed = client.post("/api/doctor/cleanup", json={**limit, "chat_retention_confirmed": True}).json()
        assert removed["removed"]["chat_events"] == 1
        other.checkpoint(force=True)
        assert shown(client) == {"avant", "après"}
    restarted = bootstrap_persistent_runtime(path)
    with TestClient(create_app(restarted, None, ToolRegistry())) as client:
        assert shown(client) == {"avant", "après"}
    assert {row["turn_id"] for row in restarted.store.read_conversation_events(("conversation.chat_turn",))} == {"avant", "après"}

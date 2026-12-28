"""A photo sent in the web chat can still be opened after an unrelated question."""
import json
from pathlib import Path

import pytest


@pytest.mark.parametrize("later", ["mach das bild kleiner", "その写真を白黒にして"])
def test_a_web_upload_is_offered_and_can_be_read_later(tmp_path, monkeypatch, later):
    from io import BytesIO
    from fastapi.testclient import TestClient
    from PIL import Image
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.messaging_adapters import messaging_file_allowed_roots
    from nullion.tools import build_default_tool_registry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import turn_relationship_reply, workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_CHAT_STARTUP_WARMUP", "0")
    workspace = tmp_path / "only-this"
    workspace.mkdir()
    # The folders the app itself gives its file tools.
    registry = build_default_tool_registry(workspace_root=workspace, allowed_roots=list(messaging_file_allowed_roots(workspace)))
    picture = BytesIO()
    Image.new("RGB", (40, 30), "red").save(picture, "PNG")

    class Model:
        path, offered, opened = None, "", ""

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True) or turn_relationship_reply(options, "separate"):
                return reply
            names = {tool["name"] for tool in options.get("tools") or ()}
            messages = json.dumps(options["messages"], ensure_ascii=False)
            if not names or later not in messages:
                return text("ok")
            if not self.offered:
                self.offered = messages
                return call("request_tool_scope", {"capabilities": ["local_files"], "tool_names": ["file_read"],
                                                   "required_tool_names": ["file_read"], "artifact_extensions": []})
            if not self.opened and "file_read" in names:
                self.opened = "asked"
                return call("file_read", {"path": self.path})
            return text("fertig")

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        sent = client.post("/api/upload", files={"file": ("rose.png", picture.getvalue(), "image/png")}).json()
        model.path = sent["path"]
        say = lambda words, **more: client.post("/api/chat", json={"conversation_id": "web:operator:c", "text": words, **more}).json()
        say("schau mal", attachments=[{"name": sent["name"], "path": sent["path"], "media_type": "image/png"}])
        say("7 mal 8")
        reply = say(later)
    assert not Path(sent["path"]).is_relative_to(workspace)
    assert "Earlier messages of the user" in model.offered and sent["path"] in model.offered
    turn = runtime.store.list_recent_conversation_events("web:operator:c", event_type="conversation.chat_turn")[-1]
    read = [row for row in turn["tool_results"] if row["tool_name"] == "file_read"]
    assert read and read[0]["status"] == "completed", (reply, turn["tool_results"])

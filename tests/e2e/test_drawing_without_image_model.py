"""Asked for a picture without an image model: Nullion draws it once, sends only that and says what it is."""
import json
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

SVG = ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 400 400"><rect width="400" height="400" fill="#103030"/>'
       '<circle cx="200" cy="200" r="120" fill="#1080c0"/><script>document.title="x"</script></svg>')


@pytest.mark.parametrize("prompt,line", [
    ("Kannst du ein Bild von einem Pfau erzeugen?", "Das ist eine Zeichnung, weil kein Bildmodell verbunden ist."),
    ("クジャクの画像を作って", "画像モデルが接続されていないため、これは描画したイラストです。")])
def test_a_picture_without_an_image_model_is_one_drawing(tmp_path, monkeypatch, prompt, line):
    from io import BytesIO
    from fastapi.testclient import TestClient
    from PIL import Image
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import build_default_tool_registry
    from nullion.web_app import create_app
    from tests.e2e.test_designed_image_workflow import _chromium
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import turn_relationship_reply, workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_CHAT_STARTUP_WARMUP", "0")
    _chromium(monkeypatch)
    registry = build_default_tool_registry(workspace_root=tmp_path, allowed_roots=[tmp_path])

    class Model:
        steps, seen = 0, []

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True) or turn_relationship_reply(options, "separate"):
                return reply
            names = {tool["name"] for tool in options.get("tools") or ()}
            if not names:
                return text("{}")
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["image_generation"], "artifact_extensions": [".png"],
                    "required_outcomes": [{"id": "bird", "kind": "artifact", "description": "Peacock picture"}]})
            if self.steps == 2:
                self.seen.append(json.dumps(options["messages"], ensure_ascii=False))
                assert "image_render" in names and "image_generate" not in names, sorted(names)
                return call("image_render", {"drawing_svg": SVG})
            return text(line)

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:bird", "text": prompt}).json()
        assert len(reply["artifacts"]) == 1 and line in reply["text"], reply
        with Image.open(BytesIO(client.get(reply["artifacts"][0]["url"]).content)) as image:
            assert image.width == image.height == 1600 and image.convert("RGB").getpixel((800, 800)) == (16, 128, 192)
    assert "drawing_svg" in model.seen[0] and model.steps == 3, model.steps
    turn, = runtime.store.list_recent_conversation_events("web:operator:bird", event_type="conversation.chat_turn")
    used = [row["tool_name"] for row in turn["tool_results"]]
    assert used.count("image_render") == 1 and not {"terminal_exec", "file_write"} & set(used), used


@pytest.mark.parametrize("prompt,line", [
    ("Färbe die Person rechts blau.", "Einfache Bearbeitung auf einer Kopie, weil kein Bildmodell verbunden ist."),
    ("右の人を青くして", "画像モデルが接続されていないため、コピーに簡単な編集をしました。"),
    ("Can u turn the person on right blue", "This is a simple edit on a copy, because no image model is connected.")])
@pytest.mark.parametrize("sent_along", [True, False])
def test_a_photo_is_edited_on_a_copy(tmp_path, monkeypatch, prompt, line, sent_along):
    """Only the marked area changes, the copy keeps its size and the original stays as it was."""
    from io import BytesIO
    from fastapi.testclient import TestClient
    from PIL import Image, ImageDraw
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import build_default_tool_registry
    from nullion.web_app import create_app
    from tests.e2e.test_designed_image_workflow import _chromium
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import turn_relationship_reply, workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_CHAT_STARTUP_WARMUP", "0")
    _chromium(monkeypatch)
    registry = build_default_tool_registry(workspace_root=tmp_path, allowed_roots=[tmp_path])
    # Two gray figures on white, drawn for this test.
    photo = tmp_path / "figuren.png"
    picture = Image.new("RGB", (1600, 1200), "white")
    for left in (200, 1000):
        ImageDraw.Draw(picture).rectangle((left, 200, left + 400, 1100), fill=(128, 128, 128))
    picture.save(photo)
    before = photo.read_bytes()
    svg = ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1600 1200"><image href="photo" width="1600" height="1200"/>'
           '<rect x="1000" y="200" width="401" height="901" fill="#0040ff" style="mix-blend-mode:color"/></svg>')

    class Model:
        steps, guidance, planned = 0, "", 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True) or turn_relationship_reply(options, "separate"):
                return reply
            if "requested_outcome=generated_media" in str(options.get("system") or ""):
                # The planner cannot know that Nullion can also edit without an image model.
                self.planned += 1
                return text(json.dumps({"valid": True, "requested_outcome": "generated_media", "confidence": 0.9,
                                        "requested_tool_names": ["image_generate"], "requested_artifact_extensions": [".png"]}))
            names = {tool["name"] for tool in options.get("tools") or ()}
            if not names:
                return text("{}")
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["image_generation"], "artifact_extensions": [".png"],
                    "required_outcomes": [{"id": "photo", "kind": "artifact", "description": "Edited photo"}]})
            if self.steps == 2:
                self.guidance = json.dumps(options["messages"], ensure_ascii=False)
                return call("image_render", {"drawing_svg": svg, "photo_path": self.photo})
            return text(line)

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        sent = {}
        if sent_along:
            upload = client.post("/api/upload", files={"file": ("figuren.png", before, "image/png")}).json()
            photo = Path(upload["path"])
            sent = {"attachments": [{"name": upload["name"], "path": upload["path"], "media_type": "image/png"}]}
        model.photo = str(photo)
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:photo", "text": prompt, **sent}).json()
        assert len(reply["artifacts"]) == 1 and line in reply["text"], reply
        with Image.open(BytesIO(client.get(reply["artifacts"][0]["url"]).content)) as image:
            image = image.convert("RGB")
            assert image.size == (1600, 1200)
            left, right, sky = (image.getpixel(at) for at in ((400, 600), (1200, 600), (800, 100)))
    assert left == (128, 128, 128) and sky == (255, 255, 255) and right[2] > right[0] + 60, (left, right, sky)
    assert "photo_path" in model.guidance and model.steps == 3 and photo.read_bytes() == before
    # No separate guess runs before the model that edits the photo.
    assert model.planned == 0, model.planned

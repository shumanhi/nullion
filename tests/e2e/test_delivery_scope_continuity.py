"""Verify repaired packages and generated images through the chat download boundary."""
import io
import os

import pytest

from test_scheduled_report_completion import setup_runtime, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E only")


@pytest.mark.parametrize("prompt", ["Entrega los dos archivos finales.", "最終ファイルを二つ届けて。"])
def test_html_repair_keeps_completed_csv(tmp_path, monkeypatch, prompt):
    from fastapi.testclient import TestClient
    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_file_write_handler

    runtime = setup_runtime(tmp_path, monkeypatch)
    conversation = "web:retained-package"
    root = artifact_root_for_principal(conversation)
    html = root / "report.html"
    csv = root / "data.csv"
    markup = "<!doctype html><html><head><title>Final</title></head><body><h1>Final report</h1></body></html>"
    calls = iter([
        tool_response("request_tool_scope", {"capabilities": ["local_files"], "tool_names": ["file_write"],
                    "artifact_extensions": [".html", ".csv"], "excluded_artifact_extensions": [".json"]}),
        tool_response("file_write", {"path": str(csv), "content": "name,value\nitem,37\n"}),
        tool_response("file_write", {"path": str(html), "content": markup.replace("Final", "Draft")}),
        tool_response("request_tool_scope", {"capabilities": ["local_files"], "tool_names": ["file_write"],
                    "artifact_extensions": [".html"], "excluded_artifact_extensions": [".csv", ".json"]}),
        tool_response("file_write", {"path": str(html), "content": markup}),
    ])

    class Provider:
        def create(self, **kwargs):
            if result := workflow_provider_reply(kwargs, completion=False):
                return result
            names = {tool["name"] for tool in kwargs.get("tools", [])}
            if "select_attachment_format" in names:
                return tool_response("select_attachment_format", {"extension": None, "confidence": 1})
            if "select_artifact_delivery" in names:
                return tool_response("select_artifact_delivery", {
                    "status": "selected", "selected_ids": ["a0", "a1"], "reason": "Both requested files are ready"})
            if not names:
                return text_response("{}")
            return next(calls, None) or text_response(f"Final files.\nMEDIA:{html}\nMEDIA:{csv}")

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("file_write", "Write a local file", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 30),
                      _build_file_write_handler(allowed_roots=[tmp_path]))
    provider = Provider()
    runtime.model_client = provider
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=provider), registry=registry)
    with TestClient(app) as client:
        response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
        assert response.status_code == 200, response.text
        data = response.json()
        attachments = {item["name"]: client.get(item["url"]).content for item in data["artifacts"]}
        assert attachments == {html.name: markup.encode(), csv.name: b"name,value\nitem,37\n"}, data
    turn = next(event for event in reversed(runtime.store.list_conversation_events(conversation))
                if event.get("event_type") == "conversation.chat_turn")
    assert set(turn["artifact_paths"]) == {str(html), str(csv)}


def test_relative_image_fallback_is_downloadable(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from PIL import Image
    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_image_generate_handler

    runtime = setup_runtime(tmp_path, monkeypatch)
    conversation = "web:raster-fallback"
    filename = "lake-poster.png"
    expected = artifact_root_for_principal(conversation) / filename
    calls = iter([
        tool_response("request_tool_scope", {"capabilities": ["media"], "tool_names": ["image_generate"],
                      "artifact_extensions": [".png"]}),
        tool_response("image_generate", {"prompt": "湖のポスター", "output_path": filename}),
    ])

    class Provider:
        def create(self, **kwargs):
            if result := workflow_provider_reply(kwargs, completion=False):
                return result
            names = {tool["name"] for tool in kwargs.get("tools", [])}
            if "select_attachment_format" in names:
                return tool_response("select_attachment_format", {"extension": ".png", "confidence": 1})
            if not names:
                return text_response("{}")
            return next(calls, None) or text_response(f"画像を添付しました。\nMEDIA:{expected}")

    monkeypatch.setenv("NULLION_IMAGE_GENERATE_ENABLED", "1")
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("image_generate", "Render a local image", ToolRiskLevel.LOW,
                               ToolSideEffectClass.WRITE, False, 30, produced_artifact_extensions=(".png",)),
                      _build_image_generate_handler(None))
    provider = Provider()
    runtime.model_client = provider
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=provider), registry=registry)
    with TestClient(app) as client:
        data = client.post("/api/chat", json={"text": "湖のポスターをPNGで作成して。", "conversation_id": conversation}).json()
        assert [item["path"] for item in data.get("artifacts", [])] == [str(expected)], data
        with Image.open(io.BytesIO(client.get(data["artifacts"][0]["url"]).content)) as image:
            assert image.format == "PNG"
            image.verify()
    assert expected.is_file()


def test_existing_portable_report_does_not_repackage_siblings(tmp_path, monkeypatch):
    from zipfile import ZipFile
    from fastapi.testclient import TestClient
    from PIL import Image
    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               _build_archive_create_handler, _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    conversation = "web:prepared-package"
    root = artifact_root_for_principal(conversation)
    folder = root / "linked"
    folder.mkdir(parents=True, exist_ok=True)
    asset, linked = folder / "hero.png", folder / "linked.html"
    Image.new("RGB", (20, 20), "green").save(asset)
    standalone, csv, archive = (root / name for name in ("standalone.html", "data.csv", "linked.zip"))
    linked_markup = '<!doctype html><html><body><img src="hero.png" alt="Source image"></body></html>'
    standalone_markup = "<!doctype html><html><body><h1>Separate final report</h1></body></html>"
    calls = iter([
        tool_response("request_tool_scope", {"capabilities": ["local_files"], "tool_names": ["file_write", "archive_create"],
                      "artifact_extensions": [".html", ".csv", ".zip"]}),
        tool_response("file_write", {"path": str(linked), "content": linked_markup, "inline_local_html_images": False}),
        tool_response("file_write", {"path": str(standalone), "content": standalone_markup}),
        tool_response("file_write", {"path": str(csv), "content": "name,value\nitem,37\n"}),
        tool_response("archive_create", {"output_path": str(archive), "source_paths": [str(linked), str(asset)]}),
    ])

    class Provider:
        selections = 0

        def create(self, **kwargs):
            if result := workflow_provider_reply(kwargs, completion=False):
                return result
            names = {tool["name"] for tool in kwargs.get("tools", [])}
            if "select_artifact_delivery" in names:
                self.selections += 1
                assert self.selections == 1
                return tool_response("select_artifact_delivery", {
                    "status": "needs_packaging", "selected_ids": [],
                    "reason": "Combine everything into one archive.",
                    "required_html_variants": ["linked", "self_contained"]})
            if not names:
                return text_response("{}")
            return next(calls, None) or text_response("Prepared the final reports and data.")

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    for name, builder in [("file_write", _build_file_write_handler), ("archive_create", _build_archive_create_handler)]:
        registry.register(ToolSpec(name, "Create a local artifact", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 30),
                          builder(allowed_roots=[tmp_path]))
    provider = Provider()
    runtime.model_client = provider
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=provider), registry=registry)
    with TestClient(app) as client:
        data = client.post("/api/chat", json={
            "text": "Entrega la página con su imagen, una página autónoma y los datos CSV.",
            "conversation_id": conversation,
        }).json()
        files = {row["name"]: client.get(row["url"]).content for row in data.get("artifacts", [])}
        assert set(files) == {archive.name, standalone.name, csv.name}, data
        assert files[standalone.name] == standalone_markup.encode()
        assert files[csv.name] == b"name,value\nitem,37\n"
        with ZipFile(io.BytesIO(files[archive.name])) as package:
            assert set(package.namelist()) == {linked.name, asset.name}
            assert package.read(linked.name) == linked_markup.encode()
            assert package.read(asset.name) == asset.read_bytes()
    assert provider.selections == 1

import json

import pytest

from nullion.tools import ToolInvocation


def test_designed_image_is_discoverable_without_loading_a_connector(tmp_path):
    from nullion.artifact_production import production_tool_names
    from nullion.tools import build_default_tool_registry
    registry = build_default_tool_registry(workspace_root=tmp_path)
    spec = registry.get_spec("image_render")
    assert spec.code_mode_allowed and not spec.requires_approval
    assert "image_render" in production_tool_names(registry, (".png",))
    definition = next(t for t in registry.list_tool_definitions() if t["name"] == "image_render")
    schema = definition["input_schema"]
    assert schema["properties"]["card_pages"]["maxItems"] == 1
    assert "$ref" not in json.dumps(schema)


@pytest.mark.parametrize("extra", [
    {"card_pages": []}, {"width": True}, {"width": 2000}, {"pixel_ratio": 3},
    {"output_path": "bad.jpg"}, {"output_path": 37},
    {"card_pages": [{"title": "旅", "cards": [{"heading": "予定", "text": "10:53", "wide": "yes"}]}]},
])
def test_invalid_image_arguments_are_repairable_before_any_capture(tmp_path, monkeypatch, extra):
    from nullion import image_render
    from nullion.tool_repair_contract import tool_repair_kind
    def unexpected(*args):
        pytest.fail("Invalid arguments must not start Chromium")
    monkeypatch.setattr(image_render, "_render", unexpected)
    args = {"card_pages": [{"title": "旅", "cards": [{"heading": "予定", "text": "10:53"}]}], **extra}
    result = image_render.build_handler(tmp_path, [tmp_path])(ToolInvocation("bad", "image_render", "web:image", args))
    assert result.status == "failed" and result.output["executed"] is False
    assert tool_repair_kind(result) == "correct_arguments"
    assert not list(tmp_path.rglob("*.png"))


@pytest.mark.parametrize("source", ["https://source.test/photo.png", "/etc/secret.png", "missing.png"])
def test_unavailable_or_unauthorized_images_do_not_start_capture(tmp_path, monkeypatch, source):
    from nullion import image_render
    monkeypatch.setattr(image_render, "_render", lambda *args: pytest.fail("Unexpected capture"))
    result = image_render.build_handler(tmp_path, [tmp_path])(ToolInvocation("assets", "image_render", "web:image", {
        "card_pages": [{"title": "旅", "cards": [{"heading": "予定", "text": "10:53", "image_path": source}]}]}))
    assert result.status == "failed" and result.output["reason"] == "invalid_tool_arguments"


def test_generated_image_preview_is_bound_to_exact_current_bytes(tmp_path):
    from hashlib import sha256
    from PIL import Image
    from nullion.agent_turn.reports import _tool_result_visual_reference_blocks
    from nullion.tools import ToolResult
    path = tmp_path / "designed.png"
    Image.new("RGB", (40, 40), "green").save(path)
    result = ToolResult("image", "image_render", "completed", {"path": str(path), "type": "image",
        "visual_preview_available": True, "image_sha256": sha256(path.read_bytes()).hexdigest()})
    assert any(b["type"] == "image" for b in _tool_result_visual_reference_blocks(result))
    Image.new("RGB", (40, 40), "red").save(path)
    assert not _tool_result_visual_reference_blocks(result)


def test_missing_source_capture_cannot_be_repaired_with_a_generated_image(tmp_path):
    from nullion.chat_operator import _repair_tool_registry_for_missing_attachment_extensions
    from nullion.tools import build_default_tool_registry
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision
    base=build_default_tool_registry(workspace_root=tmp_path)
    request='選択したページの撮影をPNGで返してください。'
    decision=TurnToolScopeDecision(valid=True,requested_tool_names=('browser_screenshot',),
        requested_artifact_extensions=('.png',),source_artifact_delivery_requested=True,
        source_artifact_request_evidence=request)
    scoped=ScopedTurnToolRegistry(base,evidence=TurnToolEvidence(current_user_message=request,has_url_target=True),
        tool_scope_decision=decision)
    repaired=_repair_tool_registry_for_missing_attachment_extensions(base_registry=base,active_registry=scoped,
        missing_extensions=('.png',),existing_registry_decision=decision)
    assert repaired is scoped
    assert not repaired.can_invoke_tool('image_render')


SVG = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 400 300">{}</svg>'


def drawn(tmp_path, monkeypatch, source, **extra):
    from nullion import image_render
    pages = []

    def render(html, path, width, ratio):
        pages.append(html)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"png")
        return width * ratio, 600 * ratio
    monkeypatch.setattr(image_render, "_render", render)
    result = image_render.build_handler(tmp_path, [tmp_path])(
        ToolInvocation("draw", "image_render", "web:image", {"drawing_svg": source, **extra}))
    return result, pages


def test_a_drawing_is_rendered_from_its_svg_without_cards(tmp_path, monkeypatch):
    from base64 import b64encode
    source = SVG.format("<circle r='40' cx='200' cy='150' fill='teal'/><text>孔雀</text>")
    result, pages = drawn(tmp_path, monkeypatch, source)
    assert result.status == "completed" and result.output["artifact_path"].endswith(".png")
    # As an image source the browser runs no script of it and loads nothing for it.
    assert "<svg" not in pages[0] and b64encode(source.encode()).decode() in pages[0]


@pytest.mark.parametrize("source", [
    "", " ", 7, "ein Pfau", "<svg", "<html/>", '<svg viewBox="0 0 4 3"/>', '<svg xmlns="http://www.w3.org/2000/svg"/>',
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 0 3"/>', '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 nan 3"/>',
    '<!DOCTYPE svg [<!ENTITY a SYSTEM "file:///etc/passwd">]><svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 4 3">&a;</svg>',
    SVG.format("<!--" + "a" * 200_000 + "-->")])
def test_a_faulty_drawing_can_be_corrected_and_starts_no_renderer(tmp_path, monkeypatch, source):
    from nullion.tool_repair_contract import tool_repair_kind
    result, pages = drawn(tmp_path, monkeypatch, source)
    assert result.status == "failed" and not pages and tool_repair_kind(result) == "correct_arguments"


def test_a_picture_is_either_a_drawing_or_cards(tmp_path, monkeypatch):
    result, pages = drawn(tmp_path, monkeypatch, SVG.format(""), card_pages=[{"title": "A", "cards": [{"heading": "B", "text": "C"}]}])
    assert result.status == "failed" and not pages


@pytest.mark.parametrize("connected", [False, True])
def test_without_an_image_model_the_scope_offers_a_drawing_at_once(tmp_path, connected):
    from nullion.tools import (ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, build_default_tool_registry)
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence
    registry = build_default_tool_registry(workspace_root=tmp_path)
    if connected:
        registry.register(ToolSpec("image_generate", "Image", ToolRiskLevel.MEDIUM, ToolSideEffectClass.WRITE, False, 5,
            capability_tags=("media", "image_generation"), produced_artifact_extensions=(".png",)),
            lambda call: ToolResult(call.invocation_id, call.tool_name, "completed", {}))
    scoped = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(current_user_message="クジャクの絵"))
    result, widened = scoped.apply_scope_request(ToolInvocation("scope", "request_tool_scope", "web:image", {
        "capabilities": ["image_generation"], "artifact_extensions": [".png"]}))
    assert result.status == "completed", result
    assert ("image_generation_unavailable_guidance" in result.output) is not connected
    assert widened.can_invoke_tool("image_generate" if connected else "image_render")


def _photo(tmp_path, size=(400, 300)):
    from PIL import Image

    path = tmp_path / "urlaub.jpg"
    Image.new("RGB", size, "white").save(path)
    return path


PHOTO = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 400 300">{}</svg>'


@pytest.mark.parametrize("arguments,said", [
    ({"drawing_svg": PHOTO.format('<image href="photo"/>').replace("400 300", "300 400")}, "0 0 400 300"),
    ({"drawing_svg": PHOTO.format("<rect/>")}, 'href="photo"'),
    ({"drawing_svg": PHOTO.format('<image href="photo"/>'), "photo_path": "fehlt.jpg"}, "authorized workspace"),
    ({"drawing_svg": PHOTO.format('<image href="photo"/>'), "photo_path": "/etc/hosts"}, "photo_path"),
    ({}, "drawing_svg")])
def test_a_photo_edit_names_what_is_wrong(tmp_path, monkeypatch, arguments, said):
    from nullion import image_render

    monkeypatch.setattr(image_render, "_render", lambda *args: pytest.fail("Unexpected render"))
    _photo(tmp_path)
    result = image_render.build_handler(tmp_path, [tmp_path])(ToolInvocation(
        "edit", "image_render", "web:image", {"photo_path": "urlaub.jpg", **arguments}))
    assert result.status == "failed" and said in result.error, result.error


def test_the_photo_itself_is_never_overwritten(tmp_path, monkeypatch):
    from PIL import Image
    from nullion import image_render

    monkeypatch.setattr(image_render, "_render", lambda *args: pytest.fail("Unexpected render"))
    path = tmp_path / "foto.png"
    Image.new("RGB", (400, 300), "white").save(path)
    before = path.read_bytes()
    result = image_render.build_handler(tmp_path, [tmp_path])(ToolInvocation("edit", "image_render", "web:image", {
        "photo_path": str(path), "output_path": str(path), "drawing_svg": PHOTO.format('<image href="photo"/>')}))
    assert result.status == "failed" and path.read_bytes() == before


def test_a_turned_photo_is_used_as_it_is_seen(tmp_path):
    from PIL import Image
    from nullion.image_render import _open_photo

    exif = Image.Exif()
    exif[274] = 6
    Image.new("RGB", (400, 300), "white").save(path := tmp_path / "hoch.jpg", exif=exif)
    assert _open_photo(path)[0] == (300, 400)

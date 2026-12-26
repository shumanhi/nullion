"""Reading a finished file never costs it the proof that its picture is inside."""
import pytest

from nullion.response_fulfillment_contract import artifact_completed_embedded_media_paths
from nullion.tools import ToolResult


@pytest.fixture
def files(tmp_path):
    from PIL import Image
    from pypdf import PdfWriter

    picture = tmp_path / "picture.png"
    Image.effect_noise((200, 200), 90).convert("RGB").save(picture)
    illustrated = tmp_path / "illustrated.pdf"
    Image.open(picture).save(illustrated)
    plain = tmp_path / "plain.pdf"
    writer = PdfWriter()
    writer.add_blank_page(200, 200)
    writer.write(plain)
    return str(picture), str(illustrated), str(plain)


def _made(path, *pictures, call="made"):
    return ToolResult(call, "pdf_create", "completed", {
        "path": path, "artifact_path": path, "embedded_images": list(pictures), "embedded_image_count": len(pictures)})


def _read(path, **row):
    descriptors = {"artifact_descriptors": [{"path": path, "role": "source", **row}]} if row else {}
    return ToolResult("read", "file_read", "completed", {"path": path, "content": "text", **descriptors})


def _collected(picture):
    return ToolResult("collect", "browser_image_collect", "completed", {
        "image_paths": [picture], "artifact_paths": [picture], "images": [{"path": picture}]})


@pytest.mark.parametrize("row", [
    {}, {"role": "source"}, {"role": "deliverable", "origin": "existing_workspace_artifact"}])
def test_a_file_that_was_made_and_then_read_keeps_its_proof(files, row):
    picture, illustrated, _ = files
    results = [_collected(picture), _made(illustrated, picture), _read(illustrated, **row)]

    assert artifact_completed_embedded_media_paths(results) == (illustrated,)


@pytest.mark.parametrize("row", [
    {}, {"role": "source"}, {"role": "deliverable", "origin": "existing_workspace_artifact"}])
def test_a_plain_file_written_over_the_illustrated_one_has_no_proof_even_after_reading(files, row):
    import shutil

    picture, illustrated, plain = files
    shutil.copyfile(plain, illustrated)
    results = [_collected(picture), _made(illustrated, picture), _made(illustrated, call="again"),
               _read(illustrated, **row)]

    assert artifact_completed_embedded_media_paths(results) == ()


def test_a_tool_that_names_only_the_path_counts_when_a_picture_is_inside(files):
    _, illustrated, plain = files

    def saved(path):
        return ToolResult("saved", "other_writer", "completed", {"path": path})

    assert artifact_completed_embedded_media_paths([saved(illustrated)]) == (illustrated,)
    assert artifact_completed_embedded_media_paths([saved(plain)]) == ()

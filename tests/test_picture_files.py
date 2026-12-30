"""Pictures come from anyone, so Nullion reads only common types, whatever a file is called."""
from io import BytesIO
from pathlib import Path
import re

from PIL import Image, UnidentifiedImageError
import pytest

import nullion
from nullion.picture_files import PICTURE_FORMATS, open_picture, require_picture
from nullion.tools import ToolInvocation, _build_file_read_handler, optimized_embedded_image_path

RARE = ("PPM", "TGA", "PCX", "EPS", "SGI")


def _bytes(kind: str) -> bytes:
    data = BytesIO()
    Image.new("RGB", (32, 32), "red").save(data, kind)
    return data.getvalue()


@pytest.mark.parametrize("kind", PICTURE_FORMATS)
def test_common_types_open(kind):
    with open_picture(BytesIO(_bytes(kind))) as picture:
        assert (picture.format, picture.size) == (kind, (32, 32))
        picture.load()


def test_phone_picture_with_a_second_frame_opens():
    data = BytesIO()
    Image.new("RGB", (32, 32), "red").save(data, "MPO", save_all=True, append_images=[Image.new("RGB", (32, 32))])
    data.seek(0)
    with open_picture(data) as picture:
        assert picture.size == (32, 32)
        picture.load()


@pytest.mark.parametrize("kind", RARE)
def test_a_rare_type_with_a_common_name_reaches_no_reader(tmp_path, kind):
    path = tmp_path / "photo.jpg"
    path.write_bytes(_bytes(kind))
    with pytest.raises(UnidentifiedImageError):
        open_picture(path)
    # The document writers open the file themselves, so it has to stop before them.
    with pytest.raises(UnidentifiedImageError):
        require_picture(optimized_embedded_image_path(path))
    read = _build_file_read_handler(tmp_path)(ToolInvocation("read", "file_read", "web:read", {"path": str(path)}))
    assert (read.status, read.output["reason"]) == ("failed", "invalid_image")


def test_every_picture_is_opened_in_one_place():
    source = Path(nullion.__file__).parent
    direct = re.compile(r"(?<![\w.])(?:PIL\.)?Image\.open\(")
    assert [path.name for path in source.rglob("*.py") if direct.search(path.read_text(encoding="utf-8"))] == ["picture_files.py"]
    # Libraries that read a picture on their own get its path from require_picture.
    unchecked = re.compile(r"(?:\.add_picture|WorksheetImage)\((?!\s*require_picture\()")
    found = [line.strip() for path in source.rglob("*.py") for line in path.read_text(encoding="utf-8").splitlines()
             if unchecked.search(line)]
    # An Excel file that is opened to change it reads its pictures too, and with every format.
    editable = re.compile(r"(?<!def )load_workbook\((?![^\n]*read_only=True)")
    assert not [path.name for path in source.rglob("*.py") if editable.search(path.read_text(encoding="utf-8"))]
    assert found == ["slide.shapes.add_picture(str(embed_path), picture_left, picture_top, width=picture_width, "
                     "height=picture_height)"]  # opened with open_picture a few lines above

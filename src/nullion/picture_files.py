"""Opening pictures that may come from anyone: a chat, a mail or a website."""
from PIL import Image

# Pillow goes by a file's content, not its name, and also reads rare formats (Photoshop, PostScript, JPEG 2000)
# whose readers had most of its security faults. Nullion reads only what people really send.
PICTURE_FORMATS = ("PNG", "JPEG", "GIF", "WEBP", "BMP", "TIFF", "AVIF", "ICO")


def open_picture(source, *, formats=PICTURE_FORMATS):
    """Like Image.open. Any other format raises PIL.UnidentifiedImageError, an OSError."""
    return Image.open(source, formats=formats)


def require_picture(path) -> str:
    """The path as text, for a library that opens the file itself with Pillow and would read every format."""
    with open_picture(path):
        return str(path)

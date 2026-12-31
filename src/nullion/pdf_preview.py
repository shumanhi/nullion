"""Bounded previews of exact PDF bytes, for the existing composer to inspect."""
from collections import OrderedDict
from contextlib import ExitStack, closing
from hashlib import sha256
import logging
from pathlib import Path
from threading import Lock

from nullion.pdf_hidden_text import remove_hidden_text
from nullion.pdf_tables import UNSAFE_NOTE, may_hold_table, page_tables

logger = logging.getLogger(__name__)

# PDFium must never run concurrently in threads, even for distinct documents.
_pdfium_lock = Lock()

# The text of the last documents, by their exact bytes. Reading the tables of a long timetable takes many seconds, and
# a follow-up question opens the same file again. Only in memory, and used under the lock above.
_KEPT_DOCUMENTS = 6
_kept_texts: OrderedDict = OrderedDict()


class _Tables:
    """The tables of one document. It is opened with pdfplumber only when a page may hold one."""

    def __init__(self, data: bytes | Path, closing_stack: ExitStack):
        self._data, self._stack, self._document = data, closing_stack, None
        self.failed = False

    def read(self, index: int, hidden: frozenset):
        try:
            if self._document is None:
                from io import BytesIO

                import pdfplumber

                source = BytesIO(self._data) if isinstance(self._data, bytes) else self._data
                self._document = self._stack.enter_context(pdfplumber.open(source))
            with closing(self._document.pages[index]) as page:
                return page_tables(page, hidden)
        except Exception as exc:
            logger.info("PDF tables could not be read (%s)", type(exc).__name__)
            self.failed = True
            return [], False


def _clean(text: str) -> str:
    return text.strip().replace("\r\n", "\n").replace("\r", "\n")


def _text_around(text_page, size, tables) -> str:
    """Put each table in its place. The text above, beside and below stays as it was read."""
    width, height = size
    parts, end = [], 0

    def between(left, top, right, bottom):
        if right - left > 1 and bottom - top > 1:
            parts.append(_clean(text_page.get_text_bounded(left, height - bottom, right, height - top)))

    for (left, top, right, bottom), text in tables:
        between(0, end, width, top)
        between(0, top, left, bottom)
        parts.append(text)
        between(right, top, width, bottom)
        end = max(end, bottom)
    between(0, end, width, height)
    return "\n".join(filter(None, parts))


def extract_pdf_text(data: bytes | Path, *, limit: int = 12000, page_spans: list | None = None,
                     max_pages: int | None = None) -> tuple[str, int, bool]:
    """Extract visible text with offsets into the joined document, under the shared PDFium lock."""
    key = (sha256(data).digest(), limit, max_pages) if isinstance(data, bytes) else None
    with _pdfium_lock:
        kept = _kept_texts.get(key)
        if kept is None:
            *kept, complete = _read_pdf_text(data, limit, max_pages)
            # A table can fail for a moment, such as without free memory. The next reading then tries again.
            if key is not None and complete:
                _kept_texts[key] = kept
                if len(_kept_texts) > _KEPT_DOCUMENTS:
                    _kept_texts.popitem(last=False)
        else:
            _kept_texts.move_to_end(key)
    found, spans = kept
    if page_spans is not None:
        page_spans.extend(list(span) for span in spans)
    return found


def _read_pdf_text(data, limit, max_pages) -> tuple[tuple[str, int, bool], list, bool]:
    """What extract_pdf_text returns, the place of each page, and whether every table could be tried. Needs the lock."""
    import pypdfium2 as pdfium

    parts, spans = [], []
    end = 0
    with ExitStack() as stack, pdfium.PdfDocument(data) as document:
        tables = _Tables(data, stack)
        total = len(document)
        count = total if max_pages is None else min(max_pages, total)
        for index in range(count):
            with closing(document[index]) as page, ExitStack() as opened:
                hidden = remove_hidden_text(page)
                text_page = opened.enter_context(closing(page.get_textpage()))
                text = _clean(text_page.get_text_bounded())
                if may_hold_table(text):
                    found, unsafe = tables.read(index, hidden)
                    if found:
                        text = _text_around(text_page, page.get_size(), found)
                    if unsafe:
                        text = f"{UNSAFE_NOTE}\n{text}"
            if not text:
                continue
            start = end + (2 if parts else 0)
            end = start + len(text)
            if start < limit:
                spans.append([index + 1, start, end])
            parts.append(text)
            if end > limit:
                break
    return ("\n\n".join(parts)[:limit].rstrip(), total, end > limit or count < total), spans, not tables.failed


def render_single_page_pdf_png(data: bytes, *, width: int, height: int) -> bytes:
    """Render a complete single-page document inside the observed viewport."""
    from io import BytesIO

    from PIL import Image
    import pypdfium2 as pdfium

    if not data.startswith(b"%PDF-") or len(data) > 20 * 1024 * 1024:
        raise ValueError("Incomplete or invalid PDF")
    if not 1 <= width <= 4096 or not 1 <= height <= 4096:
        raise ValueError("Unsupported PDF viewport")
    with _pdfium_lock, pdfium.PdfDocument(data) as document:
        if len(document) != 1:
            raise ValueError("A single viewport cannot represent the entire PDF")
        page = document[0]
        try:
            page_width, page_height = page.get_size()
            if page_width <= 0 or page_height <= 0:
                raise ValueError("Invalid PDF page size")
            bitmap = page.render(scale=min(width / page_width, height / page_height))
            try:
                with bitmap.to_pil() as image, Image.new("RGB", (width, height), "white") as canvas:
                    # Check the page itself before letterboxing can add contrast.
                    if not any(low != high for low, high in image.convert("RGB").getextrema()):
                        raise ValueError("PDF page is visually blank")
                    canvas.paste(image, ((width - image.width) // 2, (height - image.height) // 2))
                    with BytesIO() as output:
                        canvas.save(output, format="PNG")
                        return output.getvalue()
            finally:
                bitmap.close()
        finally:
            page.close()


def pdf_page_picture(path: Path, index: int, *, width: int, most: int, seconds: float = 10,
                     memory: int = 700 * 1024 * 1024) -> tuple[bytes, int]:
    """The same as _page_jpeg in a program of its own. A small prepared file can need minutes and gigabytes, or crash it."""
    import subprocess
    import sys
    import time

    import psutil

    end = time.monotonic() + seconds
    with subprocess.Popen([sys.executable, "-m", "nullion.pdf_preview", str(path), str(index), str(width), str(most)],
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)) as program:
        try:
            while True:
                try:
                    answer, _ = program.communicate(timeout=0.1)
                    break
                except subprocess.TimeoutExpired:
                    if time.monotonic() > end:
                        raise ValueError("The page takes too long") from None
                    try:
                        if psutil.Process(program.pid).memory_info().rss > memory:
                            raise ValueError("The page needs too much memory")
                    except psutil.Error:
                        pass                    # It just ended.
        finally:
            if program.poll() is None:
                program.kill()
    pages, _, picture = answer.partition(b"\n")
    if program.returncode or not picture:
        raise ValueError("The page could not be drawn")
    return picture, int(pages)


def _page_jpeg(path: Path, index: int, *, width: int, most: int) -> tuple[bytes, int]:
    """One page as a picture of at most ``most`` bytes, and how many pages there are."""
    from io import BytesIO

    import pypdfium2 as pdfium

    with _pdfium_lock, pdfium.PdfDocument(path) as document:
        with closing(document[index]) as page:
            page_width, page_height = page.get_size()
            if page_width <= 0 or page_height <= 0:
                raise ValueError("Invalid PDF page size")
            bitmap = page.render(scale=min(width / page_width, 3 * width / page_height))
            with closing(bitmap), bitmap.to_pil() as image:
                picture, pages = image.convert("RGB"), len(document)
    for quality in (82, 60, 35):
        output = BytesIO()
        picture.save(output, format="JPEG", quality=quality, optimize=True)
        if output.tell() <= most:
            return output.getvalue(), pages
        picture = picture.resize((max(1, picture.width * 3 // 4), max(1, picture.height * 3 // 4)))
    raise ValueError("The page is too large")


def render_pdf_previews(path: Path) -> dict:
    if path.stat().st_size > 20 * 1024 * 1024:
        return {"visual_preview_available": False, "preview_reason": "pdf_size_limit"}
    try:
        import pypdfium2 as pdfium
        from io import BytesIO
        import os
        from uuid import uuid4

        data = path.read_bytes()
        digest = sha256(data).hexdigest()
        root = path.parent / ".nullion-pdf-previews"
        root.mkdir(exist_ok=True)
        previews = []
        with _pdfium_lock, pdfium.PdfDocument(data) as document:
            total = len(document)
            for index in range(min(total, 3)):
                page = document[index]
                try:
                    width, height = page.get_size()
                    bitmap = page.render(scale=min(2.0, 1600 / max(width, height, 1)))
                    try:
                        image = bitmap.to_pil()
                        try:
                            with BytesIO() as buffer:
                                image.convert("RGB").save(buffer, format="JPEG", quality=88)
                                pixels = buffer.getvalue()
                        finally:
                            image.close()
                    finally:
                        bitmap.close()
                finally:
                    page.close()
                target = root / f"{digest}-page-{index + 1}.jpg"
                temporary = root / f".{uuid4().hex}.tmp"
                try:
                    temporary.write_bytes(pixels)
                    os.replace(temporary, target)
                finally:
                    temporary.unlink(missing_ok=True)
                previews.append({"path": str(target), "image_sha256": sha256(pixels).hexdigest(),
                                 "page_number": index + 1})
        return {"pdf_sha256": digest, "rendered_page_previews": previews,
                "preview_page_count": len(previews), "unpreviewed_page_count": total - len(previews),
                "visual_preview_available": bool(previews), "visual_content_verified": False,
                "preview_guidance": "Inspect these rendered PDF pages for clipping, readability and layout before finalizing. "
                "Text extraction and rendering success alone do not verify visual quality. Preview files are internal."}
    except Exception:
        return {"visual_preview_available": False, "preview_reason": "pdf_render_unavailable",
                "visual_content_verified": False}


if __name__ == "__main__":
    import sys

    _picture, _pages = _page_jpeg(Path(sys.argv[1]), int(sys.argv[2]), width=int(sys.argv[3]), most=int(sys.argv[4]))
    sys.stdout.buffer.write(b"%d\n" % _pages + _picture)

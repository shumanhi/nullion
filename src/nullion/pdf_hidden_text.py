"""Leave out the text of a PDF page that nobody can see.

Some programs place a whole other page behind the visible one and cut it off at the edge of a frame.
Read as plain text, its rows stand beside the real ones and look just as true.
"""
from __future__ import annotations

import ctypes

_NEAR = 0.5  # points


def remove_hidden_text(page) -> frozenset:
    """Take the text outside its own frame off an open PDFium page. Return where each such letter starts."""
    import pypdfium2.raw as raw

    frames, seen, hidden = {}, set(), {}
    text_page = page.get_textpage()
    try:
        for index in range(text_page.count_chars()):
            item = raw.FPDFText_GetTextObject(text_page, index)
            if not item:
                continue
            key = ctypes.cast(item, ctypes.c_void_p).value
            if key not in frames:
                frames[key] = _frame(raw, item)
            left, bottom, right, top = text_page.get_charbox(index)
            x, y = (left + right) / 2, (bottom + top) / 2
            start_x, start_y = ctypes.c_double(), ctypes.c_double()
            raw.FPDFText_GetCharOrigin(text_page, index, start_x, start_y)
            place = _place(chr(raw.FPDFText_GetUnicode(text_page, index)), start_x.value, start_y.value)
            frame = frames[key]
            if frame is None or (frame[0] - 1 <= x <= frame[2] + 1 and frame[1] - 1 <= y <= frame[3] + 1):
                seen.add((key, place))
            else:
                hidden.setdefault(key, []).append(place)
    finally:
        text_page.close()
    if not hidden:
        return frozenset()
    shown = {key for key, _ in seen}
    for item in list(page.get_objects(filter=[raw.FPDF_PAGEOBJ_TEXT], max_depth=15)):
        key = ctypes.cast(item.raw, ctypes.c_void_p).value
        if key in hidden and key not in shown:
            if item.container is None:
                page.remove_obj(item)
            else:
                raw.FPDFFormObj_RemoveObject(item.container, item)
    # The same letter can stand visibly at the same place.
    return frozenset(place for places in hidden.values() for place in places) - {
        near for _, place in seen for near in _around(place)}


def is_hidden(hidden: frozenset, char) -> bool:
    """Whether this pdfplumber letter is one of them. Both libraries know the point where a letter starts."""
    return not hidden.isdisjoint(_around(_place(char["text"], *char["matrix"][4:6])))


def _place(text, x, y):
    return text, int(x // _NEAR), int(y // _NEAR)


def _around(place):
    letter, column, row = place
    return [(letter, column + across, row + up) for across in (-1, 0, 1) for up in (-1, 0, 1)]


def _frame(raw, item):
    """The box in which this text can be seen, or None when nothing cuts it off."""
    clip = raw.FPDFPageObj_GetClipPath(item)
    count = raw.FPDFClipPath_CountPaths(clip) if clip else 0
    boxes = []
    for path in range(max(count, 0)):
        points = []
        for segment in range(raw.FPDFClipPath_CountPathSegments(clip, path)):
            x, y = ctypes.c_float(), ctypes.c_float()
            if raw.FPDFPathSegment_GetPoint(raw.FPDFClipPath_GetPathSegment(clip, path, segment), x, y):
                points.append((x.value, y.value))
        if points:
            across, up = zip(*points, strict=True)
            boxes.append((min(across), min(up), max(across), max(up)))
    if not boxes:
        return None
    lefts, bottoms, rights, tops = zip(*boxes, strict=True)
    return max(lefts), max(bottoms), min(rights), min(tops)

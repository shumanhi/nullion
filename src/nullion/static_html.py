"""Pages from a website or a mail made safe to keep and open: the only place that takes scripts out of HTML."""
from __future__ import annotations

import html
import re

from nullion.artifacts import ensure_utf8_html_encoding

# For the head of a page that shows foreign HTML, before any of it. It also stops what is no script element, such as
# onclick and a script that is never closed.
NO_SCRIPTS = '<meta http-equiv="Content-Security-Policy" content="script-src \'none\'">'
_SCRIPT_START = re.compile(r"<\s*script(?=[\s/>])", re.IGNORECASE)
# Browsers end a script at any closing tag of that name, also one with attributes: </script bar>.
_SCRIPT_END = re.compile(r"<\s*/\s*script(?=[\s/>])", re.IGNORECASE)
_NOTICE = (
    '<meta name="nullion-source" content="Fetched source response; scripts removed for safe local viewing">'
    "<style>body:before{content:'Saved source response - scripts disabled for local viewing';"
    "display:block;padding:10px 12px;margin:0 0 12px 0;background:#111827;color:#e5e7eb;"
    "font:13px -apple-system,BlinkMacSystemFont,Segoe UI,sans-serif;}</style>"
)


def without_scripts(source: str) -> str:
    """The HTML with a space for each script element. A script that is never closed stays as it is."""
    kept: list[str] = []
    position = 0
    while start := _SCRIPT_START.search(source, position):
        end = _SCRIPT_END.search(source, start.end())
        closed = source.find(">", end.end()) if end else -1
        if closed < 0:
            break
        # The space keeps the letters around it from joining into a new script tag.
        kept += source[position:start.start()], " "
        position = closed + 1
    return "".join(kept) + source[position:]


def viewable_static_html(source: str, *, source_url: str | None = None) -> str:
    """A saved copy of a page in which no script runs."""
    # Our head comes before the page, because the ban counts only for what follows it and browsers look for the
    # charset only at the start. They merge the page's own html and head tags into these.
    head = f'<!doctype html><html><head><meta charset="utf-8">{NO_SCRIPTS}'
    if source_url:
        head += f'<base href="{html.escape(source_url, quote=True)}">'
    page = re.search(r"<(?:html|head)(?=[\s/>])", source, re.IGNORECASE)
    if page:
        # The copy is saved as UTF-8, so the page's own old charset goes. Before the scripts, so that nothing joins into a new one.
        source = ensure_utf8_html_encoding(source, title="Saved page").removeprefix("\ufeff")
    body = without_scripts(source) if page else f"<body><pre>{html.escape(source)}</pre></body></html>"
    return f"{head}{_NOTICE}</head>{body}"

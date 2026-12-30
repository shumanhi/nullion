"""The look of Nullion for its own windows: the web app and the Mac app's loading window.

`assets/theme.css` holds the values. This file only turns them into plain CSS and keeps the choice of light, dark or automatic.
"""

from functools import lru_cache
from pathlib import Path
import re

THEME_KEY = "nullion_theme"  # In the browser's own storage, because light or dark fits a screen and not a person.

# Runs before the page is drawn, so a dark window never flashes white first.
THEME_BOOTSTRAP = (
    "<script>(function(k){window.__NULLION_THEME_KEY__=k;try{"
    # The Nullion window names itself and its look in the address. This counts once, a page that is loaded again
    # still knows its window and keeps what was chosen since.
    "var w=sessionStorage.getItem('nullion_window'),q=new URLSearchParams(location.search);"
    "if(!w&&/^(mac|plain)$/.test(q.get('window'))){w=q.get('window');sessionStorage.setItem('nullion_window',w);"
    "var c=q.get('theme');if(c==='auto')localStorage.removeItem(k);else if(c)localStorage.setItem(k,c)}"
    "if(w)document.documentElement.dataset.window=w;"
    "var t=localStorage.getItem(k);"
    "if(t==='light'||t==='dark')document.documentElement.dataset.theme=t"
    "}catch(e){}})('" + THEME_KEY + "');</script>"
)

_DARK = re.compile(r"@dark\s*\{(.*?)\n\}", re.DOTALL)


@lru_cache(maxsize=1)
def theme_css() -> str:
    css = (Path(__file__).with_name("assets") / "theme.css").read_text(encoding="utf-8")
    return _DARK.sub(
        lambda dark: (f":root[data-theme='dark'] {{{dark[1]}\n}}\n"
                      f"@media (prefers-color-scheme: dark) {{\n:root:not([data-theme='light']) {{{dark[1]}\n}}\n}}"),
        css,
    )


def page_background(dark: bool) -> str:
    """The color that a window shows before its page is drawn."""
    css = (Path(__file__).with_name("assets") / "theme.css").read_text(encoding="utf-8")
    colors = re.findall(r"--bg:\s*(#[0-9a-fA-F]{6})\s*;", css)
    return colors[1 if dark else 0]

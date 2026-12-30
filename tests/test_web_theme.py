"""One file holds the look, and both windows use it."""

import re
from pathlib import Path

from nullion.web_app import _HTML, _open_choices
from nullion.web_theme import theme_css
from nullion.webview_app import _loading_html


def _names(css: str) -> set[str]:
    return set(re.findall(r"(--[\w-]+)\s*:", css))


def test_dark_look_is_written_once_and_used_for_the_setting_and_the_device() -> None:
    css = theme_css()
    blocks = re.findall(r":root(?:\[data-theme='dark'\]|:not\(\[data-theme='light'\]\)) \{(.*?)\n\}", css, re.DOTALL)

    assert "@dark" not in css
    assert len(blocks) == 2 and blocks[0].strip() == blocks[1].strip()
    # A dark value without a light one would leave the light look empty.
    assert _names(blocks[0]) <= _names(css.split(":root[data-theme='dark']")[0])


def test_screens_use_only_the_shared_colors() -> None:
    page_css = _HTML[_HTML.index("</style>") : _HTML.index("</head>")]
    loading_css = _loading_html("http://127.0.0.1:1").split("</style>")[0].replace(theme_css(), "")
    known = _names(theme_css()) | _names(page_css)

    for css in (page_css, loading_css):
        assert not re.findall(r"#[0-9a-fA-F]{3,8}\b(?=[^{}]*;)|rgba?\(\s*\d", css)
        assert set(re.findall(r"var\((--[\w-]+)", css)) <= known


def test_theme_file_is_part_of_the_package() -> None:
    project = (Path(__file__).parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    assert '"assets/*.css"' in project


def test_only_the_saved_options_of_the_newest_answer_are_offered() -> None:
    class Store:
        def list_recent_conversation_events(self, conversation_id, *, event_type, limit):
            assert (conversation_id, event_type, limit) == ("web:a", "conversation.chat_turn", 1)
            return self.events

    class Runtime:
        store = Store()

    Runtime.store.events = [{"turn_id": "t2", "numbered_choices": ["Réserver", "予約しない"]}]
    assert _open_choices(Runtime, "web:a", "t2") == ["Réserver", "予約しない"]
    assert _open_choices(Runtime, "web:a") == ["Réserver", "予約しない"]
    assert _open_choices(Runtime, "web:a", "t1") == []
    Runtime.store.events = [{"turn_id": "t2"}]
    assert _open_choices(Runtime, "web:a", "t2") == []
    Runtime.store.events = []
    assert _open_choices(Runtime, "web:a", "t2") == []

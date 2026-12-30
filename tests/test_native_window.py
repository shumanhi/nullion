"""The window around the page: what it remembers, what the page tells it, and that menus and page know the same names."""

from __future__ import annotations

import ast
import json
from pathlib import Path
import re
import sys
from types import SimpleNamespace

import pytest

import nullion
from nullion import service_control, webview_app
from nullion.web_theme import THEME_BOOTSTRAP, page_background
from nullion.window_state import WindowState

SOURCE = Path(webview_app.__file__).parent


class _Handlers(list):
    def __iadd__(self, handler):
        self.append(handler)
        return self


def fake_window(**values):
    events = SimpleNamespace(**{name: _Handlers() for name in ("before_show", "shown", "moved", "resized")})
    return SimpleNamespace(events=events, state=_Handlers(), **values)


def test_window_opens_where_it_was_unless_that_screen_is_gone(tmp_path) -> None:
    path = tmp_path / "window.json"
    left, right = (SimpleNamespace(x=x, y=0, width=1500, height=900) for x in (0, 1500))
    WindowState(path).keep(bounds=[1700, 50, 1000, 700], theme="dark")
    again = WindowState(path)
    assert again.theme == "dark"
    assert again.bounds([left, right]) == (1700, 50, 1000, 700)
    assert again.bounds([left]) is None
    again.keep(bounds=[100, 890, 1000, 700])  # Nobody could reach this title bar.
    assert again.bounds([left, right]) is None


@pytest.mark.parametrize("content", ["", "[]", "{", '{"theme": 3, "zoom": "x", "bounds": [1, 2], "mac_frame": 5}',
                                     '{"zoom": 99, "bounds": [0, 0, "a", 5]}'])
def test_a_damaged_file_only_means_the_usual_place(tmp_path, content) -> None:
    path = tmp_path / "window.json"
    path.write_text(content, encoding="utf-8")
    state = WindowState(path)
    assert (state.theme, state.zoom, state.mac_frame, state.bounds([])) == ("", 1.0, "", None)
    state.keep(theme="light")
    assert WindowState(path).theme == "light"


def test_window_keeps_working_when_nothing_can_be_saved(tmp_path) -> None:
    state = WindowState(tmp_path / "missing" / "window.json")
    state.keep(theme="dark")
    assert state.theme == "dark"


def test_page_tells_its_window_the_count_the_look_and_that_nullion_must_start(tmp_path, monkeypatch) -> None:
    titles, starts = [], []
    monkeypatch.setattr(webview_app, "_restart_all_services_for_loading_screen", lambda: pytest.fail("cut off a running job"))
    monkeypatch.setattr(service_control, "start_stopped_services", lambda *, port: starts.append(port))
    window = fake_window(set_title=titles.append)
    state = WindowState(tmp_path / "window.json")
    webview_app._WindowShell(state, "http://127.0.0.1:8755/#tasks").surround(window)
    tell, = window.state
    tell("change", "page", {"theme": "dark", "needs_you": 2})
    tell("change", "page", {"theme": "anything", "needs_you": 0})
    tell("change", "page", "nonsense")
    assert titles == ["(2) Nullion", "Nullion", "Nullion"] and state.theme == ""
    tell("change", "notice", 1)  # Only a Mac has a Dock.
    assert not starts
    tell("change", "start", 1)
    assert starts == [8755]


def test_window_saves_its_place_outside_the_mac_but_not_when_minimized(tmp_path, monkeypatch) -> None:
    window = fake_window(x=-32000, y=-32000, width=1000, height=700)
    state = WindowState(tmp_path / "window.json")
    shell = webview_app._WindowShell(state)
    shell.surround(window)
    shell._keep_place()
    screen = SimpleNamespace(x=0, y=0, width=1500, height=900)
    assert state.bounds([screen]) is None
    window.x, window.y = 40, 30
    shell._keep_place()
    assert WindowState(tmp_path / "window.json").bounds([screen]) == (40, 30, 1000, 700)


def test_page_knows_its_window_from_the_address_and_keeps_the_part_to_open() -> None:
    assert webview_app._window_url("http://127.0.0.1:8742/#approvals", "", "mac") == "http://127.0.0.1:8742/?window=mac&theme=auto#approvals"
    assert webview_app._window_url("http://127.0.0.1:8742", "dark", "plain") == "http://127.0.0.1:8742/?window=plain&theme=dark"
    assert webview_app._window_url("http://127.0.0.1:8742/a?b=1", "", "plain") == "http://127.0.0.1:8742/a?b=1&window=plain&theme=auto"
    assert "(mac|plain)" in THEME_BOOTSTRAP


def test_window_has_the_color_of_the_page_before_the_page_is_there() -> None:
    css = (SOURCE / "assets" / "theme.css").read_text(encoding="utf-8")
    light, dark = page_background(False), page_background(True)
    assert light != dark
    assert f"--bg: {light}" in css.split("@dark")[0] and f"--bg: {dark}" in css.split("@dark")[1]


def test_start_screen_keeps_the_chosen_look() -> None:
    assert '<html data-theme="dark">' in webview_app._loading_html("http://127.0.0.1:1", theme="dark")
    assert "<html>" in webview_app._loading_html("http://127.0.0.1:1")


def test_every_menu_entry_of_the_mac_leads_somewhere_on_the_page() -> None:
    """mac_window needs macOS, so its menus are read from the source."""
    tree = ast.parse((SOURCE / "mac_window.py").read_text(encoding="utf-8"))
    menus = next(node.value for node in tree.body
                 if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "_MENUS")
    entries = [(item.elts[1].value, item.elts[2].value, len(item.elts)) for menu in menus.elts
               for item in menu.elts[1].elts if isinstance(item, ast.Tuple)]
    keys = [key for _action, key, size in entries if key and size == 3]
    assert len(keys) == len(set(keys)), "one key for two entries"
    commands = {action for action, _key, _size in entries
                if not action.endswith(":") and not action.startswith("zoom-")} - {"about", "services"}
    page = (SOURCE / "web_app.py").read_text(encoding="utf-8")
    known = set()
    for table in ("const WINDOW_COMMANDS = {", "const PAGE_ABOUT = {"):
        block = page.split(table, 1)[1].split("\n};", 1)[0]
        known |= set(re.findall(r"^\s*'?([\w-]+)'?:", block, re.MULTILINE))
    assert {"new-chat", "settings", "attention", "chat"} <= commands <= known


def test_state_file_holds_nothing_but_the_look_of_the_window(tmp_path) -> None:
    state = WindowState(tmp_path / "window.json")
    state.keep(theme="dark", zoom=1.2, mac_frame="1 2 3 4 0 0 9 9 ")
    assert set(json.loads((tmp_path / "window.json").read_text())) == {"theme", "zoom", "mac_frame"}


def test_window_and_page_agree_on_the_height_of_the_header() -> None:
    page = (SOURCE / "web_app.py").read_text(encoding="utf-8")
    assert "event.clientY < 52" in webview_app._loading_html("http://127.0.0.1:1")
    assert "event.clientY >= 52" in page and ".brand { flex: none; height: 52px;" in page


@pytest.mark.parametrize("broken", ["import", "window"])
def test_nullion_opens_even_when_its_mac_parts_are_broken(tmp_path, monkeypatch, broken) -> None:
    opened = []

    class MacWindow:
        def __init__(self, *_args, **_options):
            raise AttributeError("gone from macOS")

    monkeypatch.setattr(webview_app.sys, "platform", "darwin")
    monkeypatch.setattr(webview_app, "_nullion_home", lambda: tmp_path)
    for name in ("_write_window_pid", "_webview_icon_path"):
        monkeypatch.setattr(webview_app, name, lambda: None)
    monkeypatch.setattr(webview_app, "_set_macos_app_icon", lambda _path: None)
    module = None if broken == "import" else SimpleNamespace(MacWindow=MacWindow, is_dark=lambda: True)
    monkeypatch.setitem(sys.modules, "nullion.mac_window", module)  # None makes the import fail.
    monkeypatch.setattr(nullion, "mac_window", module, raising=False)
    if broken == "import":
        monkeypatch.delattr(nullion, "mac_window")
    webview = SimpleNamespace(screens=[], WebViewException=RuntimeError, start=lambda **_options: opened.append("started"),
                              create_window=lambda *_args, **options: opened.append(options["html"]) or fake_window())
    webview_app._run_webview(SimpleNamespace(width=0, height=0, debug=False), webview, "http://127.0.0.1:1")
    assert opened[-1] == "started"
    assert ("window=plain" in opened[0]) is (broken == "import")


def test_start_button_never_restarts_what_runs(monkeypatch) -> None:
    monkeypatch.setattr(webview_app, "_restart_all_services_for_loading_screen", lambda: pytest.fail("cut off a running job"))
    for started in (True, False):
        monkeypatch.setattr(service_control, "start_stopped_services", lambda *, port: started)
        assert webview_app._LoadingScreenApi("http://127.0.0.1:1").start_services() == {"ok": started}
    assert "answers ? api.restart_services() : api.start_services()" in webview_app._loading_html("http://127.0.0.1:1")


def test_nothing_below_api_may_be_kept_on_the_disk() -> None:
    page = (SOURCE / "web_app.py").read_text(encoding="utf-8")
    assert set(re.findall(r'"Cache-Control": "([^"]+)"', page)) == {"no-store"}

"""The header of the Web app keeps every button on screen in a narrow window."""
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def test_every_header_button_stays_on_screen(tmp_path, monkeypatch):
    from tests.e2e.test_web_surface_contracts import _free_port, _open_page, _UvicornThread, _web_app

    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, _errors = _open_page(server.base_url)
        try:
            for width in (320, 375, 440, 480, 500, 560, 600, 660, 720, 768, 800, 1000, 1280):
                page.set_viewport_size({"width": width, "height": 800})
                seen = page.evaluate("""() => ({
                    page: document.documentElement.scrollWidth,
                    header: document.querySelector('header').scrollWidth,
                    cut: [...document.querySelectorAll('header button')].filter(button => {
                        const box = button.getBoundingClientRect();
                        return box.width && (box.right > innerWidth + 0.5 || box.left < 0 || box.width < 30);
                    }).map(button => button.id)})""")
                assert seen["cut"] == [] and max(seen["page"], seen["header"]) <= width, (width, seen)
            assert page.get_by_role("button", name="Settings", exact=True).is_visible()
        finally:
            browser.close()
            playwright.stop()

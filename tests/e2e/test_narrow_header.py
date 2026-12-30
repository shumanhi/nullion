"""The header of the Web app keeps every button on screen in a narrow window."""
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("latest", ["", "v10.20.30"])
def test_every_header_button_stays_on_screen(tmp_path, monkeypatch, latest):
    from nullion import update_notifications
    from nullion.approvals import create_approval_request
    from playwright.sync_api import expect
    from tests.e2e.test_web_surface_contracts import _free_port, _open_page, _UvicornThread, _web_app

    monkeypatch.setattr(update_notifications, "check_available_update",
                        lambda *args, **kwargs: update_notifications.UpdateAvailability("v1.0.0", latest, bool(latest)))
    app, runtime, _registry = _web_app(tmp_path)
    runtime.store.add_approval_request(create_approval_request("web:operator", "use_tool", "werkzeug"))
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, _errors = _open_page(server.base_url)
        try:
            page.evaluate("checkForUpdates()")
            assert page.locator("#update-btn").is_visible() == bool(latest)
            expect(page.locator("#attention-chip")).to_be_visible(timeout=10000)
            # The longest texts that the header can show. Status, provider and model change while the page is open.
            page.evaluate("""() => {
                window.setStatus = () => {};
                document.querySelector('.status-pill').classList.remove('quiet');
                document.getElementById('status-label').textContent = 'Opening browser…';
                for (const id of ['header-model-provider', 'header-model-name'])
                    document.getElementById(id).innerHTML = `<option>${'a-long-name-of-a-model '.repeat(3)}</option>`;
            }""")
            for width in (320, 360, 361, 375, 440, 480, 481, 500, 560, 600, 601, 660, 720, 768, 769, 800, 900, 901, 1000, 1280):
                page.set_viewport_size({"width": width, "height": 800})
                seen = page.evaluate("""() => ({
                    page: document.documentElement.scrollWidth,
                    header: document.querySelector('header').scrollWidth,
                    cut: [...document.querySelectorAll('header button')].filter(button => {
                        const box = button.getBoundingClientRect();
                        return box.width && (box.right > innerWidth + 0.5 || box.left < 0 || box.width < 30);
                    }).map(button => button.id)})""")
                assert seen["cut"] == [] and max(seen["page"], seen["header"]) <= width, (width, seen)
                if page.locator("#menu-btn").is_visible():
                    # The menu holds Update and Settings, so opened it has to show both whole.
                    page.locator("#menu-btn").click()
                    for name in ("#settings-btn", *(["#update-btn"] if latest else [])):
                        button = page.locator(name)
                        button.scroll_into_view_if_needed()
                        expect(button).to_be_in_viewport(ratio=1)
                    page.evaluate("toggleMenu(false)")
                    expect(page.locator("#sidebar")).to_be_hidden()
            assert page.get_by_role("button", name="Settings", exact=True).is_visible()
        finally:
            browser.close()
            playwright.stop()

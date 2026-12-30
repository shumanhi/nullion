"""The card of what just happened is the first one in the Web app, however many older ones wait."""
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def test_a_new_card_stands_before_the_older_ones(tmp_path):
    from playwright.sync_api import expect
    from nullion.approvals import create_approval_request
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page, _web_app

    app, runtime, _ = _web_app(tmp_path)
    now = datetime.now(UTC)
    cards = [replace(create_approval_request("web:operator", "use_tool", f"werkzeug_{at}"), created_at=now - timedelta(hours=age))
             for at, age in enumerate([30, *range(29, 1, -1), 0])]
    for card in cards:
        runtime.store.add_approval_request(card)
    newest = cards[-1].approval_id
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.evaluate("refreshDashboard()")
            page.locator("#attention-chip").click()
            shown = page.locator("#attention-body .approval-panel-card")
            expect(shown.first).to_be_visible(timeout=10000)
            assert [row.get_attribute("data-approval-id") for row in shown.all()][:2] == [newest, cards[-2].approval_id]
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_every_waiting_card_shows_when_it_came_in_newest_first(tmp_path):
    import re

    from playwright.sync_api import expect
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page, _web_app

    old, new = "2026-12-26T20:12:00+00:00", "2026-12-27T01:05:00+00:00"
    app, _runtime, _ = _web_app(tmp_path)

    def pair(**item):
        # The older one stands first and was changed last, so only the time it came in gives the right order.
        return [{**item, "created_at": old, "updated_at": "2026-12-28T09:00:00+00:00"}, {**item, "created_at": new, "updated_at": new}]

    notice = {"title": "Hinweis", "happened": "Etwas ist passiert.", "choices": []}
    lists = {
        "approvals": [{**item, "approval_id": f"a{at}"} for at, item in enumerate(
            pair(status="pending", tool_name="werkzeug", action="use_tool", display_title="Doctor paused research"))],
        "builder_proposals": [{**item, "proposal_id": f"b{at}"} for at, item in enumerate(
            pair(status="pending", approval_mode="dependency", title="Paket", suggested_tags=[]))],
        "doctor_actions": [{**item, "action_id": f"d{at}"} for at, item in enumerate(
            pair(status="pending", notice={**notice, "needs_you": True}, severity="high"))],
        "task_frames": [{**item, "frame_id": f"t{at}"} for at, item in enumerate(pair(status="waiting_input", summary="Aufgabe"))],
        "mini_agent_tasks": [], "cron_delivery_tasks": [], "sentinel_escalations": [],
    }

    def answer(route):
        real = route.fetch()
        route.fulfill(response=real, json={**real.json(), **lists})

    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(
            server.base_url, configure_page=lambda page: page.route(re.compile(r"/api/status(\?|$)"), answer))
        try:
            page.evaluate("setUserTimePreferences({ timezone: 'America/New_York', time_format: '12h' }); refreshDashboard()")
            page.locator("#attention-chip").click()
            sections = page.locator("#attention-body .attention-section")
            expect(sections).to_have_count(4)
            for section in sections.all():
                expect(section.locator(".control-time")).to_have_text(
                    [re.compile(r"^Dec 26, 8:05\sPM$"), re.compile(r"^Dec 26, 3:12\sPM( · updated .*)?$")])
            page.locator("#attention-body button", has_text="Ask Doctor").first.click()
            expect(page.locator("#user-input")).to_have_value(re.compile(r"Timestamp: Dec 26, 8:05\sPM\n"))
            assert not errors
            page.unroute_all(behavior="ignoreErrors")
        finally:
            browser.close()
            playwright.stop()

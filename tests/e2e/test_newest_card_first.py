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
            panel = page.locator("#approvals-list .approval-panel-card")
            expect(page.locator("#approval-count")).to_have_text(str(len(cards)), timeout=10000)
            assert panel.first.get_attribute("data-approval-id") == newest
            page.locator("#attention-chip").click()
            shown = page.locator("#attention-body .approval-panel-card")
            expect(shown.first).to_be_visible(timeout=10000)
            assert [row.get_attribute("data-approval-id") for row in shown.all()][:2] == [newest, cards[-2].approval_id]
            assert not errors
        finally:
            browser.close()
            playwright.stop()

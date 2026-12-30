"""An open "Needs you" window lets go of a card that was answered in another channel."""
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("answer", ["approve", "deny"])
def test_a_card_answered_in_telegram_leaves_the_open_window(tmp_path, answer):
    from playwright.sync_api import expect
    from nullion.approvals import create_approval_request
    from nullion.runtime import bootstrap_persistent_runtime
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page, _web_app

    app, runtime, _ = _web_app(tmp_path)
    cards = [create_approval_request("telegram_chat", "allow_boundary", f"https://example.{end}", request_kind="boundary_policy")
             for end in ("com", "org")]
    for card in cards:
        runtime.store.add_approval_request(card)
    runtime.checkpoint()
    telegram = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.evaluate("refreshDashboard()")
            page.locator("#attention-chip").click()
            shown = page.locator("#attention-body .approval-panel-card")
            expect(shown).to_have_count(2, timeout=10000)
            expect(page.locator("#attention-chip .chip-count")).to_have_text("2")
            page.wait_for_timeout(3500)
            if answer == "approve":
                telegram.approve_approval_request(cards[0].approval_id, principal_id="telegram_chat", permissions=())
            else:
                telegram.deny_approval_request(cards[0].approval_id)
            # Well before the regular refresh, which comes every 30 seconds.
            expect(shown).to_have_count(1, timeout=12000)
            expect(shown).to_have_attribute("data-approval-id", cards[1].approval_id)
            expect(page.locator("#attention-chip .chip-count")).to_have_text("1")
            assert not errors
        finally:
            browser.close()
            playwright.stop()

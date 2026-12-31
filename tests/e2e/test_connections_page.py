"""Settings > Connections: connect, refuse, edit and remove, in the browser and against a made-up MCP server."""
import json
from datetime import UTC, datetime

import pytest

from nullion.policy import BoundaryKind, BoundaryPolicyRule, PolicyMode
from tests.e2e.test_mcp_connection_workflow import mcp, pytestmark  # noqa: F401
from tests.e2e.test_web_surface_contracts import _free_port, _open_page, _open_settings_tab, _UvicornThread


@pytest.fixture
def settings_page(mcp):
    with _UvicornThread(mcp.app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            yield mcp, page
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def _saved():
    from nullion import connections
    return {row["display_name"]: row for row in json.loads(connections._CONNECTIONS_PATH.read_text())["connections"]}


def test_connect_edit_and_remove_a_server(settings_page, tmp_path):
    from playwright.sync_api import expect

    server, page = settings_page
    before = _saved()["Tide"]
    _open_settings_tab(page, "MCP servers")
    expect(page.locator("#mcp-list")).to_contain_text("No MCP servers yet.")
    page.locator("#mcp-add-btn").click()
    form = page.locator("#mcp-form")
    form.locator("[name=display_name]").fill("Harbor")
    form.locator("[name=address]").fill(server.address)
    form.locator("[name=key]").fill("harbor-secret")

    # The server refuses: its own reason is shown and nothing is saved.
    server.refusal = (403, {"error": "insufficient_scope", "error_description": "The key lacks harbor.read"}, {})
    form.get_by_role("button", name="Connect", exact=True).click()
    expect(form.get_by_role("alert")).to_contain_text("The key lacks harbor.read")
    expect(form.get_by_role("alert")).to_contain_text("Nothing was saved.")
    assert list(_saved()) == ["Tide"] and "harbor-secret" not in (tmp_path / ".env").read_text()

    server.refusal = None
    form.get_by_role("button", name="Connect", exact=True).click()
    row = page.locator("#mcp-list .row").filter(has_text="Harbor")
    expect(row).to_contain_text("Connected · 1 tool")
    expect(form).to_be_empty()
    saved = _saved()
    assert saved["Harbor"]["protocol"] == "mcp" and saved["Tide"] == before
    assert "harbor-secret" not in json.dumps(saved) and "harbor-secret" in (tmp_path / ".env").read_text()
    assert server.done == []  # Connecting never ran a tool.

    row.get_by_role("button", name="Edit").click()
    form.locator("[name=display_name]").fill("Harbor board")
    form.get_by_role("button", name="Save", exact=True).click()
    row = page.locator("#mcp-list .row").filter(has_text="Harbor board")
    expect(row).to_contain_text("Connected · 1 tool")
    assert _saved()["Harbor board"]["credential_ref"] == saved["Harbor"]["credential_ref"]

    store = server.runtime.store
    from nullion.connections import load_connection_registry
    from nullion.connector_mcp import service_key

    harbor = next(row for row in load_connection_registry().connections if row.display_name.startswith("Harbor"))
    selector = f"mcp_tool:{service_key(harbor)}:report"
    store.add_boundary_policy_rule(BoundaryPolicyRule(
        "always", "global:operator", BoundaryKind.ACCOUNT_ACCESS, PolicyMode.ALLOW, selector, "operator", datetime.now(UTC)))
    row.get_by_role("button", name="Edit").click()
    form.get_by_role("button", name="Remove", exact=True).click()
    page.locator("#confirm-overlay").get_by_role("button", name="Remove", exact=True).click()
    expect(page.locator("#mcp-list")).to_contain_text("No MCP servers yet.")
    assert _saved() == {"Tide": before}
    env = (tmp_path / ".env").read_text()
    assert "harbor-secret" not in env and "made-up-key" in env
    assert store.get_boundary_policy_rule("always").revoked_at is not None  # A later "Harbor" has to ask again.


def test_an_older_connection_moves_once_a_check_confirms_it(settings_page):
    from playwright.sync_api import expect

    server, page = settings_page
    before = _saved()["Tide"]
    _open_settings_tab(page, "Accounts and APIs")
    row = page.locator("#accounts-list .row").filter(has_text="Tide")
    expect(row).to_contain_text("API or gateway")
    assert server.seen == []  # Opening the page contacts nobody.
    row.get_by_role("button", name="Check").click()
    expect(page.locator("#accounts-list")).to_contain_text("No accounts yet.")
    page.locator(".settings-nav button", has_text="MCP servers").click()
    expect(page.locator("#mcp-list .row").filter(has_text="Tide")).to_contain_text("Connected · 1 tool")
    assert _saved()["Tide"] == {**before, "protocol": "mcp"}


def test_a_page_opened_earlier_undoes_nobody_elses_change(settings_page):
    from playwright.sync_api import expect
    from nullion import connections

    _server, page = settings_page
    _open_settings_tab(page, "Accounts and APIs")
    row = page.locator("#accounts-list .row").filter(has_text="Tide")
    expect(row).to_be_visible()
    rows = connections.load_connection_registry()
    rows.connections.append(connections._coerce_connection({
        **rows.connections[0].to_dict(), "connection_id": "later", "provider_id": "later_connector_provider", "display_name": "Later"}))
    connections.save_connection_registry(rows)
    row.locator(".toggle-slider").click()
    expect(row).to_contain_text("Off")
    assert _saved()["Tide"]["active"] is False and _saved()["Later"]["active"] is True

"""One saved connection at a time: its record, the name of its key, and what goes away with it."""
import json

import pytest

from nullion import connection_setup as setup, connections
from nullion.connections import _coerce_connection


def _row(number, **fields):
    return _coerce_connection({"connection_id": f"c{number}", "workspace_id": "workspace_admin", "display_name": f"Row {number}",
                               "provider_id": "custom_connector_provider", "provider_profile": "https://one.example.com",
                               "credential_ref": {1: "ONE_API_KEY", 2: "TWO_API_KEY"}[number], "permission_mode": "read", **fields})


def _form(**fields):
    return {"provider_id": "custom_connector_provider", "display_name": "Tide Tables",
            "address": "https://tides.example.org/mcp", **fields}


@pytest.fixture(autouse=True)
def save(monkeypatch, tmp_path):
    saved = tmp_path / ".env"
    monkeypatch.setenv("NULLION_ENV_FILE", str(saved))
    for name in ("ONE_API_KEY", "TWO_API_KEY", "ACME_API_KEY", "NULLION_WORKSPACE_ADMIN_TIDE_TABLES_API_KEY"):
        monkeypatch.delenv(name, raising=False)

    def save(**values):
        saved.write_text("".join(f"{name}={value}\n" for name, value in values.items()))
        saved.chmod(0o600)
        for name, value in values.items():
            monkeypatch.setenv(name, value)
    return save


def test_a_new_server_gets_a_key_name_that_nothing_else_uses(monkeypatch):
    made = setup.prepare_connection(_form(protocol="mcp", key="secret"), [])
    assert made.record["protocol"] == "mcp" and made.record["permission_mode"] == "write"
    assert made.settings == {"NULLION_WORKSPACE_ADMIN_TIDE_TABLES_API_KEY": "secret"}
    assert "secret" not in json.dumps(made.record)
    monkeypatch.setenv("NULLION_WORKSPACE_ADMIN_TIDE_TABLES_API_KEY", "of-something-else")
    assert list(setup.prepare_connection(_form(protocol="mcp", key="secret"), []).settings) == [
        "NULLION_WORKSPACE_ADMIN_TIDE_TABLES_API_KEY_2"]
    assert list(setup.prepare_connection(_form(key="secret", who="shared"), []).settings) == ["NULLION_SHARED_TIDE_TABLES_API_KEY"]


def test_a_server_may_need_no_key_and_then_none_is_guessed():
    made = setup.prepare_connection(_form(protocol="mcp"), [])
    assert made.record["credential_ref"] is None and made.settings == {}
    connection = _coerce_connection(made.record)
    assert connections._external_provider_credential_candidates(connection) == ()
    assert _coerce_connection(connection.to_dict()) == connection
    with pytest.raises(ValueError, match="Enter the key"):
        setup.prepare_connection(_form(), [])


def test_replacing_a_shared_key_leaves_the_other_connection_alone(monkeypatch):
    monkeypatch.setenv("ONE_API_KEY", "old")
    mine, other = _row(1), _row(2, credential_ref="ONE_API_KEY")
    edit = _form(connection_id="c1", key="new")
    assert setup.prepare_connection(edit, [mine]).settings == {"ONE_API_KEY": "new"}
    changed = setup.prepare_connection(edit, [mine, other])
    assert changed.settings == {"NULLION_WORKSPACE_ADMIN_TIDE_TABLES_API_KEY": "new"}
    kept = setup.prepare_connection(_form(connection_id="c1"), [mine, other])
    assert kept.record["credential_ref"] == "ONE_API_KEY" and kept.settings == {}


@pytest.mark.parametrize("fields, message", [
    ({"key_name": "OPENAI_API_KEY", "key": "x"}, "another setting"),
    ({"key_name": "NULLION_TELEGRAM_BOT_TOKEN", "key": "x"}, "another setting"),
    ({"key_name": "ONE_API_KEY", "key": "x"}, "already holds another key"),
    ({"key_name": "NOT_SAVED_API_KEY"}, "No key is saved"),
    ({"key_name": "HOME"}, "must say what it holds"),
    ({"key_name": "OF_THE_COMPUTER_TOKEN"}, "No key is saved"),
    ({"address": "tides.example.org", "key": "x"}, "must start with"),
    ({"address": "https://me:pass@tides.example.org", "key": "x"}, "out of the address"),
    ({"connection_id": "gone", "key": "x"}, "no longer exists"),
])
def test_a_form_that_would_harm_something_is_refused(monkeypatch, fields, message):
    monkeypatch.setenv("ONE_API_KEY", "in-use")
    monkeypatch.setenv("OF_THE_COMPUTER_TOKEN", "not-ours")
    with pytest.raises(ValueError, match=message):
        setup.prepare_connection(_form(**fields), [_row(1)])


def test_the_same_mailbox_name_at_two_providers_stays_two_accounts():
    form = {"provider_id": "imap_smtp_provider", "display_name": "Mail", "imap_host": "imap.example.com", "password": "p"}
    first = setup.prepare_connection({**form, "username": "sam@one.example"}, [])
    second = setup.prepare_connection({**form, "username": "sam@two.example"}, [_coerce_connection(first.record)])
    assert first.settings.keys().isdisjoint(second.settings)


def test_a_field_cleared_in_a_mailbox_is_cleared_but_an_empty_password_is_kept(monkeypatch):
    monkeypatch.setenv("NULLION_IMAP_BOX_SMTP_HOST", "smtp.example.com")
    saved = _row(1, provider_id="imap_smtp_provider", credential_ref="BOX", provider_profile="BOX")
    made = setup.prepare_connection({"connection_id": "c1", "display_name": "Mail", "username": "sam", "imap_host": "imap.example.com",
                                     "smtp_host": "", "password": ""}, [saved])
    assert made.settings == {"NULLION_IMAP_BOX_USERNAME": "sam", "NULLION_IMAP_BOX_HOST": "imap.example.com",
                             "NULLION_IMAP_BOX_SMTP_HOST": ""}


def test_removal_deletes_a_key_only_when_nothing_else_needs_it(monkeypatch, save):
    save(ONE_API_KEY="v", OPENAI_API_KEY="v", ACME_API_KEY="v", NULLION_WEB_PORT="8742",
         NULLION_IMAP_BOX_PASSWORD="v", NULLION_IMAP_BOX_HOST="v")
    monkeypatch.setenv("TWO_API_KEY", "of-the-computer")
    forget = setup.settings_to_forget
    assert forget(_row(1), [_row(2)]) == {"ONE_API_KEY": ""}
    assert forget(_row(1), [_row(2, credential_ref="env:ONE_API_KEY", active=False, workspace_id="workspace_sam")]) == {}
    # This one never wrote a name down. It finds its key by its own name.
    assert forget(_row(1, credential_ref="ACME_API_KEY"), [_row(2, provider_id="acme_connector_provider", credential_ref=None)]) == {}
    for name in ("OPENAI_API_KEY", "NULLION_WEB_PORT", "TWO_API_KEY"):
        assert forget(_row(1, credential_ref=name), []) == {}
    mail = {"provider_id": "imap_smtp_provider", "credential_ref": "BOX"}
    assert forget(_row(1, **mail), []) == {"NULLION_IMAP_BOX_PASSWORD": "", "NULLION_IMAP_BOX_HOST": ""}
    assert forget(_row(1, **mail), [_row(2, **mail)]) == {}


@pytest.mark.parametrize("name", [
    "NULLION_CODEX_REFRESH_TOKEN", "NULLION_OPENAI_API_KEY", "NULLION_RECOVERY_TELEGRAM_BOT_TOKEN"])
def test_a_secret_of_nullion_itself_is_never_used_replaced_or_deleted(save, name):
    save(**{name: "nullions-own"})
    with pytest.raises(ValueError, match="another setting"):
        setup.prepare_connection(_form(key_name=name), [])
    named = _row(1, credential_ref=name)
    assert setup.settings_to_forget(named, []) == {}
    assert name not in setup.prepare_connection(_form(connection_id="c1", key="new"), [named]).settings


def test_a_key_made_for_a_connection_goes_away_with_it(save):
    made = setup.prepare_connection(_form(key="secret", who="workspace_sam"), [])
    assert list(made.settings) == ["NULLION_WORKSPACE_SAM_TIDE_TABLES_API_KEY"]
    save(**made.settings)
    assert setup.settings_to_forget(_coerce_connection(made.record), []) == dict.fromkeys(made.settings, "")


@pytest.mark.parametrize("content", ["{", "[]", '{"other": 1}'])
def test_a_damaged_list_is_never_saved_over(tmp_path, content):
    path = tmp_path / "connections.json"
    path.write_text(content)
    with pytest.raises(ValueError, match="left unchanged"):
        connections.save_connection_registry({"connections": []}, path=path)
    assert path.read_text() == content


def test_an_address_that_may_not_be_a_server_is_contacted_only_on_request(monkeypatch):
    asked = []
    monkeypatch.setattr(setup, "check_mcp_server", lambda record, key: asked.append(record) or {"ok": True, "tools": 1})
    writable = setup.PreparedConnection(_row(1, permission_mode="write").to_dict())
    readable = setup.PreparedConnection(_row(1).to_dict())
    ready = lambda body: {"ok": True, "summary": "ready"}
    assert setup.check_connection(writable, ready)["contacted"] is False
    assert setup.check_connection(readable, ready, look_for_mcp=True)["contacted"] is False
    assert asked == []
    assert setup.check_connection(writable, ready, look_for_mcp=True)["protocol"] == "mcp"


def _connection(number, name="tide", address="https://tide.example.com/mcp"):
    from nullion.connections import ProviderConnection

    return ProviderConnection(connection_id=f"c{number}", workspace_id="workspace_admin", display_name=name.title(),
                              provider_id=f"custom_{name}_connector_provider", provider_profile=address)


@pytest.mark.parametrize("change", ["removed", "another address", "a new one with its name"])
def test_a_new_service_with_an_old_name_has_to_ask_again(change):
    from datetime import UTC, datetime
    from nullion.connector_mcp import service_key
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, PolicyMode
    from nullion.runtime_store import RuntimeStore

    store = RuntimeStore()
    tide, tides = _connection(1), _connection(2, "tides", "https://tides.example.com/mcp")
    selectors = {f"mcp_tool:{service_key(tide)}:report": True, f"mcp_service:{service_key(tide)}": True,
                 "custom_tide_connector_provider:*": True,
                 "connector_address:custom_tide_connector_provider:https://tide.example.com": True,
                 f"mcp_tool:{service_key(tides)}:report": False, "custom_tides_connector_provider:*": False,
                 "custom_tide_connector_provider:post": False}
    for selector in selectors:
        mode = PolicyMode.DENY if selector.endswith(":post") else PolicyMode.ALLOW
        store.add_boundary_policy_rule(BoundaryPolicyRule(
            selector, "global:operator", BoundaryKind.ACCOUNT_ACCESS, mode, selector, "operator", datetime.now(UTC)))
    renamed = _connection(1)
    renamed.display_name = "Tide board"
    assert setup.end_permissions(store, [tide, tides], [renamed, tides]) is False
    after = {"removed": [tides], "another address": [_connection(1, address="https://tide.example.com/new"), tides],
             "a new one with its name": [_connection(3), tides]}[change]
    assert setup.end_permissions(store, [tide, tides], after) is True
    assert {row.selector: row.revoked_at is not None for row in store.list_boundary_policy_rules()} == selectors


def test_an_older_permission_is_kept_only_for_the_one_connection_it_belongs_to(tmp_path, monkeypatch):
    from datetime import UTC, datetime
    from nullion import connections
    from nullion.connector_mcp import service_key
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, PolicyMode
    from nullion.runtime import bootstrap_persistent_runtime

    monkeypatch.setattr(connections, "_CONNECTIONS_PATH", tmp_path / "connections.json")
    tide, *twins = _connection(1), _connection(2, "twin"), _connection(3, "twin", "https://twin.example.com/mcp")
    twins[1].workspace_id = "workspace_sam"
    connections.save_connection_registry(connections.ConnectionRegistry([tide, *twins]))
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    old = ["mcp_tool:custom_tide_connector_provider:report", "mcp_tool:custom:report", "mcp_tool:custom",
           "mcp_tool:custom_twin_connector_provider:report", "mcp_tool:gone_connector_provider:report"]
    for selector in (*old, "custom_tide_connector_provider:*"):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            selector, "global:operator", BoundaryKind.ACCOUNT_ACCESS, PolicyMode.ALLOW, selector, "operator", datetime.now(UTC)))
    runtime.checkpoint()
    saved = (tmp_path / "connections.json").read_text()
    (tmp_path / "connections.json").write_text(saved[:-9])
    rules = bootstrap_persistent_runtime(tmp_path / "runtime.db").store.list_boundary_policy_rules()
    assert all(row.revoked_at is None for row in rules)  # An unreadable list ends nothing.
    (tmp_path / "connections.json").write_text(saved)
    for _ in range(2):  # A second start changes nothing more.
        rules = bootstrap_persistent_runtime(tmp_path / "runtime.db").store.list_boundary_policy_rules()
        assert {row.selector for row in rules if row.revoked_at is None} == {
            f"mcp_tool:{service_key(tide)}:report", "custom_tide_connector_provider:*"}
        assert len(rules) == len(old) + 1

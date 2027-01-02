"""Who can use a saved connection, and what stays off once a person switched it off or removed it."""

from types import SimpleNamespace

import pytest

from nullion import connections, connector_prompt_context, turn_context_policy
from nullion.tool_boundaries import extract_boundary_facts
from nullion.tools import ToolInvocation, ToolRegistry, register_calendar_plugin


def _row(number, provider="tide_connector_provider", **fields):
    return {"connection_id": f"c{number}", "workspace_id": "workspace_admin", "provider_id": provider,
            "display_name": f"Service {number}", "credential_ref": f"SCOPE_KEY_{number}", "permission_mode": "write", **fields}


@pytest.fixture
def save(tmp_path, monkeypatch):
    monkeypatch.setattr(connections, "_CONNECTIONS_PATH", tmp_path / "connections.json")
    monkeypatch.delenv("NULLION_CONNECTOR_GATEWAY", raising=False)
    monkeypatch.setattr("nullion.skill_pack_installer.default_skill_pack_root", lambda: tmp_path / "packs")
    monkeypatch.setattr(connections, "workspace_id_for_principal",
                        lambda principal: "workspace_sam" if principal == "user:sam" else "workspace_admin")
    # What an earlier test cached must not show here, nor these made-up services in a later one.
    for name in ("_CONNECTIONS_STAMP", "_ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE", "_ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE",
                 "_PROVIDER_CONTEXT_IS_DUE"):
        monkeypatch.setattr(connector_prompt_context, name, None)
    for number in range(1, 5):
        monkeypatch.setenv(f"SCOPE_KEY_{number}", f"made-up-{number}")
    return lambda *rows: connections.save_connection_registry({"connections": list(rows)})


def _names(principal="web:operator"):
    return set(connections.connector_names_for_principal(principal))


def test_a_gateway_from_the_environment_stays_off_and_stays_removed(save, monkeypatch):
    monkeypatch.setenv("NULLION_CONNECTOR_GATEWAY", "acme")
    monkeypatch.setenv("ACME_API_KEY", "made-up")
    assert _names() == {"acme_connector_provider"}
    save(_row(1, credential_ref="ACME_API_KEY", active=False))
    assert _names() == _names("user:sam") == set()
    save()
    assert _names() == set()
    save(_row(2))  # A later save keeps it removed.
    assert _names() == {"tide_connector_provider"}


def test_the_installer_brings_back_only_what_gets_its_key_again(save, monkeypatch):
    monkeypatch.setenv("NULLION_CONNECTOR_GATEWAY", "acme")
    monkeypatch.setenv("ACME_API_KEY", "made-up")
    monkeypatch.setenv("BRINE_API_KEY", "made-up")
    save()
    connections.save_installer_connections(["brine"], path=connections._CONNECTIONS_PATH)
    assert _names() == {"brine_connector_provider"}
    connections.save_installer_connections(["acme"], path=connections._CONNECTIONS_PATH)
    assert _names() == {"brine_connector_provider", "acme_connector_provider"}


def test_a_gateway_found_in_the_environment_survives_other_changes(save, monkeypatch):
    monkeypatch.setenv("NULLION_CONNECTOR_GATEWAY", "acme")
    monkeypatch.setenv("ACME_API_KEY", "made-up")
    listed = [row.to_dict() for row in connections.load_connection_registry().connections]
    save(*listed, _row(1))
    assert _names() == {"acme_connector_provider", "tide_connector_provider"}


def test_people_hear_only_of_connections_they_can_use(save):
    save(_row(1, "one_connector_provider", display_name="Private ledger"),
         _row(2, "two_connector_provider", display_name="Family photos", credential_scope="shared"),
         _row(3, "three_connector_provider", display_name="Sam notes", workspace_id="workspace_sam"))

    def shown(workspace):
        # The person's workspace sits on an inner registry, as it does in a chat.
        tools = SimpleNamespace(_delegate=SimpleNamespace(_workspace_id=workspace))
        rows = connector_prompt_context.connectors_for_tools(
            connector_prompt_context.active_connector_provider_context_snapshot(), tools)
        assert rows == [row for row in rows if row["provider_id"] in {
            entry["provider_id"] for entry in turn_context_policy._connectors_of_this_person(tools)}]
        return {row["display_name"] for row in rows}

    assert shown("workspace_admin") == {"Private ledger", "Family photos"}
    assert shown("workspace_sam") == {"Family photos", "Sam notes"}


@pytest.mark.parametrize("message", ["Look into Ledgerly, Photonest and Samnotes", "Ledgerly、Photonest、Samnotes を確認"])
def test_a_name_in_a_message_is_an_app_only_for_people_who_can_use_it(save, message):
    from nullion import chat_operator

    save(_row(1, "one_connector_provider", display_name="Ledgerly", provider_profile="https://one.example/mcp"),
         _row(2, "two_connector_provider", display_name="Photonest", credential_scope="shared",
              provider_profile="https://two.example/mcp"),
         _row(3, "three_connector_provider", display_name="Samnotes", workspace_id="workspace_sam",
              provider_profile="https://three.example/mcp"))
    connector_prompt_context.active_connector_provider_context_snapshot()

    def named(workspace):
        tools = SimpleNamespace(_delegate=SimpleNamespace(_workspace_id=workspace))
        hint = (connector_prompt_context.possible_app_names_hint(message, tools) or "").lower()
        return {name for name in ("ledgerly", "photonest", "samnotes") if name in hint}

    assert named("workspace_admin") == {"ledgerly", "photonest"}
    assert named("workspace_sam") == {"photonest", "samnotes"}

    save(_row(1, "one_connector_provider"))
    connector_prompt_context.active_connector_provider_context_snapshot()
    owner, member = (SimpleNamespace(_workspace_id=name) for name in ("workspace_admin", "workspace_sam"))
    assert "connector_request" in chat_operator._active_connector_structured_tools_for_retry(owner)
    assert chat_operator._active_connector_structured_tools_for_retry(member) == ()


def test_a_member_never_gets_the_private_mailbox_of_the_admin(save, monkeypatch):
    monkeypatch.setattr(connections, "connection_has_runtime_credentials", lambda connection: True)
    private = _row(1, "imap_smtp_provider")
    save(private)
    assert connections.infer_email_plugin_provider(principal_id="web:operator") == "imap_smtp_provider"
    assert connections.infer_email_plugin_provider(principal_id="user:sam") is None
    save({**private, "credential_scope": "shared"}, _row(2, "custom_api_provider", workspace_id="workspace_sam"))
    assert connections.infer_email_plugin_provider(principal_id="user:sam") == "custom_api_provider"


def test_the_send_question_names_the_account_that_sends(save):
    save(_row(1, "read_connector_provider", permission_mode="read"), _row(2, "send_connector_provider"))
    fact = extract_boundary_facts(ToolInvocation("i", "email_send", "web:operator", {
        "to": ["a@example.com"], "subject": "Hello", "body": "Hi"}))[0]
    assert fact.target == "send_connector_provider:send"


def test_a_member_cannot_list_the_calendar_of_the_admin(save, monkeypatch):
    monkeypatch.setattr(connections, "principal_has_admin_access", lambda principal: principal == "web:operator")
    registry = ToolRegistry()
    registry.mark_plugin_installed("calendar_plugin")
    register_calendar_plugin(registry, calendar_lister=lambda *_: [{"id": "1", "summary": "Private"}])
    window = {"start": "2027-01-04T00:00:00Z", "end": "2027-01-05T00:00:00Z"}
    assert registry.invoke(ToolInvocation("a", "calendar_list", "web:operator", window)).status == "completed"
    refused = registry.invoke(ToolInvocation("b", "calendar_list", "user:sam", window))
    assert refused.status == "failed" and "Private" not in str(refused.output)


def test_the_messaging_service_gets_the_tool_with_the_first_connection(save, monkeypatch, tmp_path):
    from nullion import runtime_config
    from nullion.config import NullionSettings

    monkeypatch.delenv("NULLION_CONNECTOR_ACCESS_ENABLED", raising=False)
    registry = ToolRegistry(plugin_registration_allowed=True, filesystem_allowed_roots=[tmp_path])
    registry._access_builder = lambda *_args, **_kwargs: None
    runtime = SimpleNamespace(checkpoint_path=tmp_path / "runtime.db")

    def refresh():
        runtime_config.refresh_access_tool_registry(registry, NullionSettings(), runtime=runtime, messaging=True)
        return registry.can_invoke_tool("connector_request")

    assert refresh() is False
    save(_row(1))
    assert refresh() is True


@pytest.mark.parametrize("private", [True, False])
def test_only_a_private_chat_hears_which_connections_there_are(save, tmp_path, monkeypatch, private):
    from nullion import chat_operator
    from nullion.conversation_history_tools import with_conversation_history_tool
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry

    save(_row(1, "one_connector_provider", display_name="Ledgerly", provider_profile="https://one.example/mcp"))
    connector_prompt_context.active_connector_provider_context_snapshot()
    runtime = bootstrap_persistent_runtime(tmp_path / "chat.db")
    monkeypatch.setattr(chat_operator, "_load_settings_if_available", lambda: None)
    registry = with_conversation_history_tool(ToolRegistry(), runtime=runtime, conversation_id="telegram:1" if private else "slack:C1:user:U1",
                                              workspace_id="workspace_admin", personal_data_allowed=private)
    tools = SimpleNamespace(_delegate=registry, list_specs=registry.list_specs, list_tool_definitions=registry.list_tool_definitions)
    # The list for a private chat comes first, so a kept text would show here too.
    other = with_conversation_history_tool(ToolRegistry(), runtime=runtime, conversation_id="telegram:1", workspace_id="workspace_admin")
    assert "Ledgerly" in chat_operator._chat_capability_inventory_prompt(runtime, tool_registry=other)
    texts = (chat_operator._chat_capability_inventory_prompt(runtime, tool_registry=tools) or "",
             connector_prompt_context.possible_app_names_hint("Ledgerly を確認", tools) or "",
             connector_prompt_context.connected_services_note(tools) or "")
    assert ["ledgerly" in text.lower() for text in texts] == [private] * 3
    # A connection that the person names can still be used there.
    assert [row["display_name"] for row in turn_context_policy._connectors_of_this_person(tools)] == ["Ledgerly"]

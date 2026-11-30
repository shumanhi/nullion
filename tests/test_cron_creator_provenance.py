from nullion import crons, users
from nullion.scheduler_context_compaction import compact_list_crons_output_for_context
from nullion.tools import ToolInvocation, ToolRegistry, register_cron_tools


def test_cron_creator_follows_authenticated_actor_and_survives_moves(tmp_path, monkeypatch):
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    registry = ToolRegistry()
    register_cron_tools(registry)
    monkeypatch.setattr(users, "_USERS_PATH", tmp_path / "users.json")
    users.save_user_registry(users.UserRegistry(True, [
        users.NullionUser("member", "Membre", workspace_id="workspace_member"),
    ]))

    def create(identity, name, workspace=None):
        args = {"name": name, "schedule": "0 9 * * *", "task": "Fixture", "enabled": False}
        if workspace:
            args["workspace_id"] = workspace
        receipt = registry.invoke(ToolInvocation(name, "create_cron", identity, args))
        assert receipt.status == "completed", receipt
        return crons.get_cron(receipt.output["id"])

    admin = create("telegram_chat", "Administrateur", "workspace_member")
    member = create("user:member", "Ajuste mensual")
    legacy = crons.add_cron("Importado", "0 9 * * *", "Fixture", enabled=False)
    assert (admin.creator_user_id, member.creator_user_id, legacy.creator_user_id) == ("admin", "member", None)
    moved = crons.update_cron(member.id, workspace_id="workspace_admin", creator_user_id="admin")
    assert moved.creator_user_id == "member"
    moved.creator_user_id = "admin"
    crons.save_crons([moved])
    assert crons.get_cron(member.id).creator_user_id == "member"

    def inventory(identity, **kwargs):
        return registry.invoke(ToolInvocation("list", "list_crons", identity, kwargs))

    denied = inventory("user:member", include_all_workspaces=True, creator_filter="other_users")
    assert denied.status == "denied" and denied.output == {"reason": "workspace_access_denied"}
    visible = inventory("user:member", creator_filter="other_users")
    assert [row["id"] for row in visible.output["crons"]] == [admin.id]
    all_workspaces = inventory("web:operator", include_all_workspaces=True, creator_filter="other_users")
    assert [row["id"] for row in all_workspaces.output["crons"]] == [member.id]
    assert all_workspaces.output["creator_attribution"] == {
        "filter": "other_users", "jobs_in_scope": 3, "unknown_creator_count": 1,
    }
    no_matches = inventory("web:operator", workspace_id="workspace_member", creator_filter="other_users")
    assert no_matches.status == "completed" and no_matches.output["matched_count"] == 0
    compact = compact_list_crons_output_for_context(no_matches.output)
    assert compact["inventory_scope"]["workspace_id"] == "workspace_member"
    assert compact["creator_attribution"]["filter"] == "other_users"


def test_unreadable_cron_inventory_cannot_verify_empty_creator_lookup(tmp_path, monkeypatch):
    db = tmp_path / "runtime.db"
    db.write_bytes(b"unreadable scheduler database fixture")
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", db)
    registry = ToolRegistry()
    register_cron_tools(registry)
    for creator_filter in ("all", "other_users"):
        result = registry.invoke(ToolInvocation("list", "list_crons", "web:operator", {
            "include_all_workspaces": True, "creator_filter": creator_filter,
        }))
        assert result.status == "failed"
        assert result.output == {"reason": "cron_inventory_unavailable"}

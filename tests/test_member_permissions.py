"""Each member has their own permissions, and only the admin can give them."""

import json

import pytest

from nullion import users
from nullion.approvals import ApprovalStatus
from nullion.connections import connection_for_principal, workspace_id_for_principal
from nullion.policy import BoundaryKind, BoundaryPolicyRule, PolicyMode
from nullion.runtime import (
    approve_approval_request, list_active_permission_grants, reconcile_effectively_approved_pending_approvals,
)
from nullion.runtime_store import RuntimeStore
from nullion.tools import (
    ToolExecutor, ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
    create_plugin_tool_registry, register_workspace_plugin,
)

ADMIN_CHAT, ANA_CHAT, BEN_CHAT, OLD_CHAT = "100", "201", "202", "203"


@pytest.fixture(autouse=True)
def people(tmp_path, monkeypatch):
    path = tmp_path / "users.json"
    member = lambda name, chat, **extra: {  # noqa: E731
        "user_id": f"member_{name}", "display_name": name.title(), "role": "member",
        "workspace_id": f"workspace_{name}", "telegram_chat_id": chat, **extra}
    path.write_text(json.dumps({"multi_user_enabled": True, "users": [
        member("ana", ANA_CHAT), member("ben", BEN_CHAT, blocked_tools=["terminal_exec"]),
        member("old", OLD_CHAT, active=False)]}))
    monkeypatch.setattr(users, "_USERS_PATH", path)
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", ADMIN_CHAT)
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "missing.env"))
    return path


@pytest.mark.parametrize("principal,member", [
    ("telegram_chat", None), ("operator", None), ("web:any", None), ("workspace:workspace_admin", None),
    (f"telegram:{ADMIN_CHAT}", None), (f"telegram:{ADMIN_CHAT}:background:g", None), ("user:admin", None),
    ("user:member_ana", "user:member_ana"), (f"telegram:{ANA_CHAT}", "user:member_ana"),
    (f"telegram:{ANA_CHAT}:background:g", "user:member_ana"), ("workspace:workspace_ana", "user:member_ana"),
    ("telegram:999", "user:unknown"), ("slack:U9", "user:unknown"),
])
def test_every_kind_of_work_belongs_to_one_person(principal, member):
    assert users.member_principal(principal) == member


@pytest.mark.parametrize("principal", [f"telegram:{OLD_CHAT}", "user:member_old", "telegram:999", "user:gone",
                                       f"telegram:{OLD_CHAT}:background:g", "workspace:workspace_old"])
def test_inactive_or_unknown_people_have_no_access(principal, monkeypatch):
    from nullion import connections

    owned = connections.ProviderConnection("c", "workspace_admin", "mail", "Mail", credential_scope="shared")
    monkeypatch.setattr(connections, "load_connection_registry",
                        lambda **_: connections.ConnectionRegistry(connections=[owned]))
    assert users.tool_blocked_for_principal(principal, "file_read")
    if not principal.startswith("workspace:"):
        assert workspace_id_for_principal(principal) == users.NO_ACCESS_WORKSPACE_ID
    assert connection_for_principal("user:member_ana", "mail") is owned
    assert connection_for_principal(principal, "mail") is (owned if principal.startswith("workspace:") else None)


def test_turning_people_off_removes_everyone_elses_access(people):
    saved = json.loads(people.read_text())
    people.write_text(json.dumps({**saved, "multi_user_enabled": False}))
    assert users.tool_blocked_for_principal(f"telegram:{ANA_CHAT}", "file_read")
    assert not users.tool_blocked_for_principal("telegram_chat", "file_read")


def test_unreadable_people_list_stops_members_but_not_the_admin(people):
    people.write_text("not json")
    assert users.tool_blocked_for_principal("user:member_ana", "file_read")
    assert not users.tool_blocked_for_principal("telegram_chat", "file_read")


@pytest.mark.parametrize("principal", ["user:member_ben", f"telegram:{BEN_CHAT}", f"telegram:{BEN_CHAT}:background:g"])
def test_terminal_block_also_covers_jobs_and_background_work(principal):
    assert users.tool_blocked_for_principal(principal, "terminal_exec")
    assert not users.tool_blocked_for_principal(principal, "file_read")


def gated(store, ran):
    registry = ToolRegistry()
    registry.register(ToolSpec(name="sample_action", description="Sample", risk_level=ToolRiskLevel.HIGH,
                               side_effect_class=ToolSideEffectClass.WRITE, requires_approval=True, timeout_seconds=5),
                      lambda call: ran.append(call.principal_id) or ToolResult(
                          call.invocation_id, call.tool_name, "completed", {}))
    executor = ToolExecutor(store=store, registry=registry)
    return lambda principal: executor.invoke(ToolInvocation("i", "sample_action", principal, {}))


def test_a_permission_stays_with_the_person_it_was_given_to():
    store, ran = RuntimeStore(), []
    run = gated(store, ran)

    def allow(principal):
        approval_id = run(principal).output["approval_id"]
        approve_approval_request(store, approval_id, principal_id=principal,
                                 permissions=["tool:sample_action"], actor="operator")

    allow("telegram_chat")
    assert run(f"telegram:{ADMIN_CHAT}").status == run("web:1").status == "completed"
    assert run("user:member_ana").output["requires_approval"] is True
    allow("user:member_ana")
    assert run("user:member_ana").status == run(f"telegram:{ANA_CHAT}").status == "completed"
    assert run("user:member_ben").output["requires_approval"] is True
    assert {grant.principal_id for grant in list_active_permission_grants(store, principal_id="user:member_ana")
            } == {"user:member_ana"}


def test_the_admins_permission_does_not_settle_a_members_request():
    store, ran = RuntimeStore(), []
    run = gated(store, ran)
    waiting = run("user:member_ana").output["approval_id"]
    own = run("telegram_chat").output["approval_id"]
    approve_approval_request(store, own, principal_id="telegram_chat",
                             permissions=["tool:sample_action"], actor="operator")
    reconcile_effectively_approved_pending_approvals(store)
    assert store.get_approval_request(waiting).status is ApprovalStatus.PENDING


def rule(kind, selector, mode=PolicyMode.ALLOW):
    from datetime import UTC, datetime

    return BoundaryPolicyRule(rule_id=f"{kind}{selector}{mode}", principal_id="global:operator", kind=kind, mode=mode,
                              selector=selector, created_by="operator", created_at=datetime.now(UTC))


def test_members_use_only_their_own_files_until_the_admin_allows_one(tmp_path, monkeypatch):
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    home = tmp_path / "home"
    home.mkdir()
    private, second = home / "private.txt", home / "second.txt"
    private.write_text("admin only")
    second.write_text("second")
    own = tmp_path / "workspaces/workspace_ana/files/own.txt"
    own.parent.mkdir(parents=True)
    own.write_text("ana's file")
    store = RuntimeStore()
    # The admin's own remembered permission must not open the file for a member.
    store.add_boundary_policy_rule(rule(BoundaryKind.FILESYSTEM_ACCESS, str(private)))
    registry = create_plugin_tool_registry(workspace_root=home, allowed_roots=[home])
    register_workspace_plugin(registry, workspace_root=home, allowed_roots=[home])
    executor = ToolExecutor(store=store, registry=registry)

    def read(principal, path):
        return executor.invoke(ToolInvocation("i", "file_read", principal, {"path": str(path)}))

    assert read("telegram_chat", private).status == "completed"
    for principal in ("user:member_ana", f"telegram:{ANA_CHAT}", f"telegram:{ANA_CHAT}:background:g"):
        assert read(principal, own).status == "completed"
        refused = read(principal, private)
        assert refused.output["requires_approval"] is True and "admin only" not in str(refused.output)
    listed = executor.invoke(ToolInvocation("i", "workspace_summary", "user:member_ana", {}))
    assert "own.txt" in str(listed.output) and "private.txt" not in str(listed.output)

    approve_approval_request(store, refused.output["approval_id"], principal_id="user:member_ana", permissions=[],
                             boundary_kind=BoundaryKind.FILESYSTEM_ACCESS, actor="operator",
                             boundary_always_allow_selector=str(private))
    assert read("user:member_ana", private).status == "completed"
    assert read("user:member_ana", second).output["requires_approval"] is True
    assert read("user:member_ben", private).output["requires_approval"] is True


def test_shared_web_access_and_the_admins_limits_apply_to_members():
    from nullion.policy import boundary_rules_for_principal

    rules = [rule(BoundaryKind.OUTBOUND_NETWORK, "*"), rule(BoundaryKind.ACCOUNT_ACCESS, "mail"),
             rule(BoundaryKind.ACCOUNT_ACCESS, "bank", PolicyMode.DENY)]
    seen = lambda who, kind: [row.selector for row in boundary_rules_for_principal(rules, who, kind)]  # noqa: E731
    assert seen("user:member_ana", BoundaryKind.OUTBOUND_NETWORK) == ["*"]
    assert seen("user:member_ana", BoundaryKind.ACCOUNT_ACCESS) == ["bank"]
    assert seen("telegram_chat", BoundaryKind.ACCOUNT_ACCESS) == ["mail", "bank"]


def test_member_replies_attach_only_their_own_files(tmp_path, monkeypatch):
    from nullion.messaging_adapters import _is_deliverable_messaging_attachment

    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    own = tmp_path / "workspaces/workspace_ana/artifacts/a.pdf"
    other = tmp_path / "workspaces/workspace_admin/artifacts/b.pdf"
    loose = tmp_path / "c.pdf"
    for path in (own, other, loose):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"%PDF-1.4\n")
    can = lambda path: _is_deliverable_messaging_attachment(  # noqa: E731
        path, principal_id="user:member_ana", own_files=frozenset({loose.resolve()}))
    assert can(own) and not can(other) and not can(loose)


def job(workspace, channel="", target=""):
    from nullion.crons import CronJob

    return CronJob(id="job-1", name="Report", schedule="0 9 * * *", task="Send it", workspace_id=workspace,
                   delivery_channel=channel, delivery_target=target)


def route(saved):
    from nullion.cron_delivery import (
        cron_conversation_id, cron_delivery_target, cron_principal_id, effective_cron_delivery_channel)

    channel = effective_cron_delivery_channel(saved)
    target = cron_delivery_target(saved, channel)
    return target, cron_principal_id(saved, cron_conversation_id(saved, channel, target))


@pytest.mark.parametrize("channel,target", [("web", ""), ("web", "web:operator"), ("telegram", ADMIN_CHAT),
                                            ("telegram", BEN_CHAT), ("slack", "U1"), ("telegram", ""), ("", "")])
def test_a_members_job_has_its_owners_permissions_and_chat(channel, target):
    assert route(job("workspace_ana", channel, target)) == (ANA_CHAT, "user:member_ana")


@pytest.mark.parametrize("workspace", ["workspace_old", "workspace_removed"])
@pytest.mark.parametrize("channel,target", [("web", "web:operator"), ("telegram", ADMIN_CHAT), ("telegram", ""), ("", "")])
@pytest.mark.parametrize("registry", ["as saved", "nobody left", "unreadable", "half saved"])
def test_a_job_without_an_active_owner_has_no_access(people, workspace, channel, target, registry):
    if registry == "nobody left":
        people.write_text(json.dumps({"multi_user_enabled": False, "users": []}))
    elif registry != "as saved":
        people.write_text("[]" if registry == "unreadable" else people.read_text()[:40])
    destination, principal = route(job(workspace, channel, target))
    assert destination == "" and users.tool_blocked_for_principal(principal, "file_read")


def test_an_unreadable_people_list_leaves_only_the_admin(people):
    people.write_text("not json")
    for principal in (f"telegram:{ANA_CHAT}", "slack:U9", "workspace:workspace_ana", "user:member_ana"):
        assert users.tool_blocked_for_principal(principal, "file_read")
    for principal in (f"telegram:{ADMIN_CHAT}", "telegram_chat", "web:operator"):
        assert not users.tool_blocked_for_principal(principal, "file_read")


@pytest.mark.parametrize("channel,target,conversation", [
    ("web", "", "web:operator"), ("web", "web:calendar", "web:calendar"),
    ("telegram", ADMIN_CHAT, f"telegram:{ADMIN_CHAT}"), ("telegram", "", f"telegram:{ADMIN_CHAT}"),
    ("", "", f"telegram:{ADMIN_CHAT}")])
def test_the_admins_own_jobs_keep_their_identity(channel, target, conversation):
    assert route(job("workspace_admin", channel, target))[1] == conversation


def test_the_admins_job_stays_the_admins_when_it_reports_elsewhere():
    for target in (ANA_CHAT, "999"):
        destination, principal = route(job("workspace_admin", "telegram", target))
        assert destination == target and users.member_principal(principal) is None
        assert workspace_id_for_principal(principal) == "workspace_admin"


def test_the_admin_is_recognised_by_settings_alone(people, caplog, monkeypatch):
    saved = json.loads(people.read_text())
    saved["users"].append({"user_id": "admin", "display_name": "Admin", "role": "admin"})
    people.write_text(json.dumps(saved))
    assert users.member_principal(f"telegram:{ADMIN_CHAT}") is None
    from nullion import config

    def unavailable(*args, **kwargs):
        raise OSError("unavailable")

    monkeypatch.setattr(config, "load_settings", unavailable)
    assert users.member_principal(f"telegram:{ADMIN_CHAT}") == "user:unknown"
    assert "not recognised" in caplog.text


def test_saving_the_people_list_never_leaves_half_a_file(people, monkeypatch):
    before = people.read_text()

    def fail(self, target):
        raise OSError("disk problem")

    with monkeypatch.context() as patch:
        patch.setattr(type(people), "replace", fail)
        with pytest.raises(OSError):
            users.save_user_registry(users.load_user_registry())
    assert people.read_text() == before and list(people.parent.glob("users.json*")) == [people]
    users.save_user_registry(users.load_user_registry())
    assert users.member_principal(f"telegram:{ANA_CHAT}") == "user:member_ana"


@pytest.fixture
def scheduler(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import register_cron_tools

    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    bootstrap_persistent_runtime(tmp_path / "runtime.db")
    registry = create_plugin_tool_registry(workspace_root=tmp_path, allowed_roots=[tmp_path])
    register_cron_tools(registry)
    return lambda principal, tool, **arguments: registry.invoke(ToolInvocation("i", tool, principal, arguments))


SAVED = {"name": "Report", "schedule": "0 9 * * *", "task": "Send it"}


@pytest.mark.parametrize("destination", [
    {"delivery_channel": "web"}, {"delivery_channel": "web", "delivery_target": "web:operator"},
    {"delivery_channel": "telegram", "delivery_target": ADMIN_CHAT}, {"delivery_target": ADMIN_CHAT}])
def test_a_member_cannot_point_a_job_at_someone_else(scheduler, destination):
    from nullion.crons import load_crons

    refused = scheduler("user:member_ana", "create_cron", **SAVED, **destination)
    assert refused.output["reason"] == "delivery_destination_denied" and load_crons() == []
    made = scheduler("user:member_ana", "create_cron", **SAVED)
    assert made.status == "completed", made
    changed = scheduler("user:member_ana", "update_cron", id=made.output["id"], **destination)
    assert changed.output["reason"] == "delivery_destination_denied"
    saved, = load_crons()
    assert (saved.workspace_id, saved.delivery_channel, saved.delivery_target) == ("workspace_ana", "telegram", ANA_CHAT)


def test_the_admin_can_still_choose_any_destination(scheduler):
    made = scheduler("telegram_chat", "create_cron", **SAVED, delivery_channel="web", delivery_target="web:operator")
    assert made.status == "completed" and made.output["delivery_target"] == "web:operator"
    changed = scheduler("telegram_chat", "update_cron", id=made.output["id"],
                        delivery_channel="telegram", delivery_target=ANA_CHAT)
    assert changed.status == "completed", changed


@pytest.mark.parametrize("kind,shared", [(BoundaryKind.OUTBOUND_NETWORK, True), (BoundaryKind.FILESYSTEM_ACCESS, False)])
def test_the_request_says_who_a_yes_counts_for(kind, shared):
    from nullion.approvals import create_approval_request
    from nullion.member_approvals import requester_line

    line = requester_line(create_approval_request(
        requested_by="user:member_ana", action="allow_boundary", resource="x", request_kind="boundary_policy",
        context={"boundary_kind": kind.value}))
    assert line.startswith("Ana ") and ("everyone" in line) is shared and ("only to them" in line) is not shared


@pytest.mark.parametrize("workspace,conversation,owner", [
    ("workspace_ana", "web:operator", "user:member_ana"), ("workspace_ana", f"telegram:{ADMIN_CHAT}", "user:member_ana"),
    ("workspace_admin", f"telegram:{ANA_CHAT}", "telegram_chat"), ("workspace_admin", "web:operator", "web:operator")])
def test_a_partial_report_is_saved_with_the_jobs_owner(workspace, conversation, owner):
    from nullion.artifacts import artifact_root_for_principal
    from nullion.cron_delivery import _save_interrupted_cron_report

    saved = _save_interrupted_cron_report(job(workspace), conversation, "Findings", ".md")
    assert str(artifact_root_for_principal(owner)) in str(saved)

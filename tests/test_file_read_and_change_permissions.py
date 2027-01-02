"""A yes to reading a file never changes it, and a yes to changing never reads it. Older permissions still cover both."""
from dataclasses import replace

import pytest

from nullion.policy import BoundaryKind
from nullion.runtime import revoke_related_boundary_permission
from nullion.runtime_persistence import load_runtime_store
from tests.test_strict_security_level import LEVELS, nullion  # noqa: F401

READ, CHANGE = "file_read", "file_write"


def call(nullion, tool, path, request="turn-1"):  # noqa: F811
    return nullion.run(tool, {"path": str(path), **({"content": "new"} if tool == CHANGE else {})}, request=request)


@pytest.fixture
def outside(tmp_path):
    path = tmp_path / "outside.txt"
    path.write_text("old")
    return path


@pytest.mark.parametrize("saved", [LEVELS[0], LEVELS[2], {}])
@pytest.mark.parametrize("mode", ["once", "always"])
@pytest.mark.parametrize("first, second", [(READ, CHANGE), (CHANGE, READ)])
def test_each_kind_of_access_needs_its_own_yes(nullion, outside, saved, mode, first, second):  # noqa: F811
    nullion.set(**saved)
    nullion.answer(call(nullion, first, outside), mode)
    asked = call(nullion, second, outside)
    nullion.card(asked)
    assert outside.read_text() == "old"
    # A card that no saved yes covers stays open.
    assert nullion.runtime.reconcile_effectively_approved_pending_approvals() == []
    # Neither question used up or replaced the other yes.
    nullion.answer(asked, mode)
    for tool in (READ, CHANGE):
        assert call(nullion, tool, outside).status == "completed"
    if mode == "once":
        for tool in (READ, CHANGE):
            nullion.card(call(nullion, tool, outside, "turn-2"))


@pytest.mark.parametrize("saved", [LEVELS[0], {}])
def test_a_permission_saved_before_still_covers_both(nullion, outside, saved):  # noqa: F811
    """No job stops after the update. Loading and saving leaves the old permission as it was."""
    nullion.set(**saved)
    nullion.answer(call(nullion, READ, outside), "always")
    store = nullion.runtime.store
    rule, = store.list_boundary_policy_rules()
    store.add_boundary_policy_rule(replace(rule, operation=None))
    nullion.runtime.checkpoint(force=True)
    nullion.runtime.store = load_runtime_store(nullion.runtime.checkpoint_path)
    for tool in (READ, CHANGE):
        assert call(nullion, tool, outside).status == "completed"
    assert outside.read_text() == "new"
    assert [row.operation for row in nullion.runtime.store.list_boundary_policy_rules()] == [None]


def test_taking_back_one_leaves_the_other_and_asks_again(nullion, outside):  # noqa: F811
    nullion.set(**LEVELS[0])
    for tool in (READ, CHANGE):
        nullion.answer(call(nullion, tool, outside), "always")
    store = nullion.runtime.store
    read, = [rule for rule in store.list_boundary_policy_rules() if rule.operation == "read"]
    assert revoke_related_boundary_permission(store, permission_kind="boundary-rule", permission_id=read.rule_id) == 1
    assert call(nullion, CHANGE, outside).status == "completed"
    nullion.card(call(nullion, READ, outside))


@pytest.mark.parametrize("taken", ["write", "delete", "metadata_write"])
def test_taking_back_any_yes_to_changing_stops_the_changes(nullion, outside, taken):  # noqa: F811
    """`rm` and `chmod` save a yes of their own. Each of them covers writing, so they go together."""
    nullion.set(**LEVELS[0])
    for tool in (CHANGE, READ):
        nullion.answer(call(nullion, tool, outside), "always")
    store = nullion.runtime.store
    written, = [rule for rule in store.list_boundary_policy_rules() if rule.operation == "write"]
    rows = {"write": written.rule_id, "delete": "rm", "metadata_write": "chmod"}
    for operation in ("delete", "metadata_write"):
        store.add_boundary_policy_rule(replace(written, rule_id=rows[operation], operation=operation))
    assert revoke_related_boundary_permission(
        store, permission_kind="boundary-rule", permission_id=rows[taken]) == 3
    nullion.card(call(nullion, CHANGE, outside))
    assert outside.read_text() == "old" and call(nullion, READ, outside).status == "completed"


def test_on_strict_a_yes_to_deleting_is_no_yes_to_changing(nullion):  # noqa: F811
    nullion.set(approval_strictness="strict", sentinel_risk_level=3)
    target = nullion.folder / "a.txt"
    target.write_text("old")
    nullion.answer(call(nullion, CHANGE, target), "always")
    store = nullion.runtime.store
    rule, = store.list_boundary_policy_rules()
    store.add_boundary_policy_rule(replace(rule, operation="delete"))
    nullion.runtime.checkpoint(force=True)  # A decision reads the saved permissions.
    asked = call(nullion, CHANGE, target, "turn-2")
    nullion.card(asked)
    nullion.answer(asked, "always")  # Counts beside the yes to deleting.
    assert call(nullion, CHANGE, target, "turn-3").status == "completed"
    assert sorted(row.operation for row in nullion.runtime.store.list_boundary_policy_rules()) == ["change", "delete"]


def test_a_folder_rule_and_a_no_stay_as_they_are(nullion, outside):  # noqa: F811
    from datetime import UTC, datetime

    from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode

    nullion.set(**LEVELS[0])
    rule = BoundaryPolicyRule("folder", OPERATOR_PERMISSION_PRINCIPAL, BoundaryKind.FILESYSTEM_ACCESS, PolicyMode.ALLOW,
                              f"{outside.parent}/*", "operator", datetime.now(UTC))
    nullion.runtime.store.add_boundary_policy_rule(rule)
    for tool in (READ, CHANGE):
        assert call(nullion, tool, outside).status == "completed"
    nullion.runtime.store.add_boundary_policy_rule(replace(rule, rule_id="no", mode=PolicyMode.DENY, selector=str(outside)))
    for tool in (READ, CHANGE):
        assert call(nullion, tool, outside).output["reason"] == "boundary_denied"

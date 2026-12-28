"""A typed address opens sending only, and starting a saved job asks nothing about its accounts."""
import pytest

from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence

READ, ACCOUNT_WRITE = ToolSideEffectClass.READ, ToolSideEffectClass.ACCOUNT_WRITE


def plan(capabilities, names, message, address=False):
    registry = ToolRegistry()
    for name, effect, tags in (
        ("email_search", READ, ("connector", "account_read")), ("connector_request", READ, ("connector",)),
        ("email_send", ACCOUNT_WRITE, ("connector", "account_write")),
        ("run_cron", ToolSideEffectClass.WRITE, ("scheduler",)), ("list_crons", READ, ("scheduler",)),
    ):
        registry.register(
            ToolSpec(name, name, ToolRiskLevel.LOW, effect, effect is ACCOUNT_WRITE, 5, capability_tags=tags),
            lambda call: ToolResult(call.invocation_id, call.tool_name, "completed", {}))
    evidence = TurnToolEvidence(current_user_message=message, submitted_user_message=message,
                                has_email_address_target=address)
    result, scoped = ScopedTurnToolRegistry(registry, evidence=evidence).apply_scope_request(ToolInvocation(
        "plan", "request_tool_scope", "owner", {"capabilities": capabilities, "tool_names": names,
        "required_tool_names": names[:1], "required_outcomes": [{"id": "x", "kind": "action", "description": "x"}]}))
    return result.output, {spec.name for spec in scoped.list_specs()}


def test_a_typed_address_is_enough_to_plan_the_send():
    output, _ = plan(["connector"], ["email_send"], "計画を a@example.test に送って", address=True)
    assert not output["connector_source_evidence_required"] and not output["source_selection_required"]


@pytest.mark.parametrize("extra", ["email_search", "connector_request"])
def test_a_typed_address_opens_no_account_read(extra):
    output, visible = plan(["connector"], ["email_send", extra], "Envía el plan a a@example.test", address=True)
    assert output["connector_source_evidence_required"] and extra not in visible


def test_starting_a_job_asks_nothing_about_its_mail_and_opens_none_of_it():
    output, visible = plan(["scheduler_run"], ["run_cron", "email_search"], "Lance le rapport du soir")
    assert not output["connector_source_evidence_required"]
    assert "run_cron" in visible and "email_search" not in visible

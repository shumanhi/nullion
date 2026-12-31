"""Recover incomplete scope proposals through the existing source decision owner."""
import json
from types import SimpleNamespace
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from hypothesis import example, given, settings, strategies as st
import pytest
from pytest import MonkeyPatch

from nullion import turn_context_policy
from nullion.agent_orchestrator import AgentOrchestrator
from nullion.approvals import create_permission_grant
from nullion.policy import BoundaryKind, BoundaryPolicyRule, OPERATOR_PERMISSION_PRINCIPAL, PolicyMode
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolResult
from nullion.turn_context_policy import ScopedTurnToolRegistry, build_turn_tool_evidence
from tests.test_account_source_resolution import registry
from tests.workflow_provider_protocol import workflow_provider_reply


def scope_recovery_case(monkeypatch, prompt, route, decision, submitted=True, mode="off", premature=False):
    reads = []
    monkeypatch.setenv("NULLION_CODE_MODE", mode)
    monkeypatch.setattr(turn_context_policy, "_active_connector_provider_context", lambda: [{
        "provider_id": "fixture", "display_name": "Connected account",
        "active_app_ids": ["google-calendar", "google-mail"],
        "structured_tools": ["calendar_list", "email_search"],
    }])
    tools = registry()
    spec = tools.get_spec(route)
    tools.unregister(route)

    def read(invocation):
        reads.append(invocation.tool_name)
        output = (
            {"events": [{"id": "captured-event", "summary": "Verified meeting",
                         "start": "2026-12-15T10:00:00-05:00"}]}
            if invocation.tool_name == "calendar_list"
            else {"messages": [{"id": "captured-message", "subject": "Verified message"}]}
        )
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", output)

    tools.register(spec, read)
    evidence = build_turn_tool_evidence(user_message=prompt, conversation_result=None)
    scoped = ScopedTurnToolRegistry(tools, evidence=replace(
        evidence, submitted_user_message=prompt if submitted else None))

    class Provider:
        source_checks = 0
        proposed_scope = False
        code_calls = 0
        native_reads = 0
        prematurely_finished = False

        def create(self, **kwargs):
            names = {tool["name"] for tool in kwargs.get("tools", ())}
            if names == {"resolve_account_source_choice"}:
                self.source_checks += 1
                if decision == "unavailable":
                    return {"stop_reason": "max_tokens", "content": [],
                            "completion": {"status": "incomplete"}}
                selected = [route] if decision == "selected" else []
                if decision == "invalid":
                    selected = ["email_send"]
                return {"stop_reason": "tool_use", "content": [{
                    "type": "tool_use", "id": "selected-source",
                    "name": "resolve_account_source_choice",
                    "input": {"selected_read_tools": selected},
                }]}
            if (reply := workflow_provider_reply(kwargs, completion=True)) is not None:
                return reply
            if not names:
                return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "{}"}]}
            if not self.proposed_scope:
                self.proposed_scope = True
                return {"stop_reason": "tool_use", "content": [{
                    "type": "tool_use", "id": "missing-source-evidence",
                    "name": "request_tool_scope",
                    "input": {"capabilities": ["connector"], "tool_names": [route]},
                }]}
            if premature and submitted and decision == "selected" and not self.prematurely_finished:
                self.prematurely_finished = True
                return {"stop_reason": "end_turn", "content": [{
                    "type": "text", "text": "The lookup is finished; an invented meeting is tomorrow.",
                }]}
            if route in names and not reads:
                self.native_reads += 1
                arguments = {"start": "2026-12-14T00:00:00-05:00", "end": "2026-12-21T00:00:00-05:00"} if route == "calendar_list" else {"query": "newer_than:7d", "limit": 5}
                return {"stop_reason": "tool_use", "content": [{
                    "type": "tool_use", "id": "read-source", "name": route,
                    "input": arguments,
                }]}
            code_tool = next((tool for tool in kwargs.get("tools", ()) if tool["name"] == "code_mode"), None)
            if code_tool and not reads:
                offered = code_tool["input_schema"]["properties"]["tool_names"]["items"].get("enum", ())
                if route in offered:
                    self.code_calls += 1
                    arguments = {"start": "2026-12-14T00:00:00-05:00", "end": "2026-12-21T00:00:00-05:00"} if route == "calendar_list" else {"query": "newer_than:7d", "limit": 5}
                    return {"stop_reason": "tool_use", "content": [{
                        "type": "tool_use", "id": "read-through-code", "name": "code_mode",
                        "input": {"tool_names": [route], "code": f"call_tool({route!r}, {arguments!r})['output']"},
                    }]}
            return {"stop_reason": "end_turn", "content": [{
                "type": "text", "text": (
                    "Verified meeting — December 15, 10:00 AM." if reads and route == "calendar_list"
                    else "Verified message." if reads else "Lookup pending."
                ),
            }]}

    provider = Provider()
    return SimpleNamespace(provider=provider, reads=reads, scoped=scoped, tools=tools, handler=read)


@settings(max_examples=16, deadline=None)
@example(prompt="Revisa mi calendario", route="calendar_list", decision="selected", submitted=True, mode="off", premature=True)
@example(prompt="私のメールを確認してください", route="email_search", decision="selected", submitted=True, mode="on", premature=True)
@example(prompt="Selected source", route="calendar_list", decision="selected", submitted=False, mode="off", premature=False)
@given(
    prompt=st.text(alphabet=st.characters(whitelist_categories=("L", "N", "Zs")),
                   min_size=1, max_size=60).filter(lambda text: bool(text.strip())),
    route=st.sampled_from(("calendar_list", "email_search")),
    decision=st.sampled_from(("selected", "ambiguous", "unavailable", "invalid")),
    submitted=st.booleans(),
    mode=st.sampled_from(("off", "on")),
    premature=st.booleans(),
)
def test_missing_quote_reuses_source_owner_without_granting_unverified_reads(prompt, route, decision, submitted, mode, premature):
    with TemporaryDirectory() as directory, MonkeyPatch.context() as monkeypatch:
        monkeypatch.setenv("NULLION_HOME", directory)
        monkeypatch.setenv("NULLION_ENV_FILE", str(Path(directory) / "missing.env"))
        runtime = bootstrap_persistent_runtime(Path(directory) / "runtime.db")
        runtime.store.add_permission_grant(create_permission_grant(
            approval_id="fixture", principal_id=OPERATOR_PERMISSION_PRINCIPAL,
            permission="tool:" + route, granted_by="fixture", granted_at=datetime.now(UTC)))
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            "fixture", OPERATOR_PERMISSION_PRINCIPAL, BoundaryKind.ACCOUNT_ACCESS,
            PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
        case = scope_recovery_case(monkeypatch, prompt, route, decision, submitted, mode, premature)
        result = AgentOrchestrator(model_client=case.provider).run_turn(
            conversation_id="web:missing-quote", principal_id=OPERATOR_PERMISSION_PRINCIPAL,
            user_message=prompt, conversation_history=[], tool_registry=case.scoped,
            policy_store=runtime.store, approval_store=runtime.store, max_iterations=6,
        )
        assert case.provider.source_checks == int(submitted)
        assert case.reads == ([route] if decision == "selected" and submitted else []), [
            (row.tool_name, row.status, row.output, row.error) for row in result.tool_results
        ]
        if decision == "selected" and submitted:
            recovered = next(row.output for row in result.tool_results
                             if row.tool_name == "request_tool_scope")
            assert recovered["recovered_source_choice"] is True
            assert recovered["source_evidence_verified"] is True
            assert route in recovered["required_tool_names"]
            assert "invented meeting" not in result.final_text
        assert not any(row.tool_name == "email_send" for row in result.tool_results)


@pytest.mark.parametrize("known_elsewhere", [True, False])
@pytest.mark.parametrize("decision", ["selected", "ambiguous"])
def test_words_of_another_chat_never_open_an_account_by_themselves(monkeypatch, tmp_path, decision, known_elsewhere):
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "missing.env"))
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    runtime.store.add_permission_grant(create_permission_grant(
        approval_id="fixture", principal_id=OPERATOR_PERMISSION_PRINCIPAL,
        permission="tool:calendar_list", granted_by="fixture", granted_at=datetime.now(UTC)))
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        "fixture", OPERATOR_PERMISSION_PRINCIPAL, BoundaryKind.ACCOUNT_ACCESS,
        PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    earlier, current = "Was steht morgen im Kalender?", "Und am Freitag?"
    case = scope_recovery_case(monkeypatch, current, "calendar_list", decision)
    scoped = ScopedTurnToolRegistry(case.tools, evidence=replace(
        build_turn_tool_evidence(user_message=current, conversation_result=None), submitted_user_message=current,
        other_chat_requests=(earlier,) if known_elsewhere else ()))
    checks = []

    class Quotes:
        """A weaker model that quotes the request of the other chat for the account."""
        def create(self, **kwargs):
            if {row["name"] for row in kwargs.get("tools", ())} == {"resolve_account_source_choice"}:
                checks.append(json.loads(kwargs["messages"][0]["content"][0]["text"]))
            reply = case.provider.create(**kwargs)
            for block in reply["content"]:
                if block.get("id") == "missing-source-evidence":
                    block["input"].update(source_user_requested=True, source_evidence=earlier)
            return reply

    AgentOrchestrator(model_client=Quotes()).run_turn(
        conversation_id="web:other", principal_id=OPERATOR_PERMISSION_PRINCIPAL, user_message=current,
        conversation_history=[], tool_registry=scoped, policy_store=runtime.store, approval_store=runtime.store,
        max_iterations=6)
    assert [(row["current_request"], row.get("earlier_request_in_another_chat")) for row in checks] == [
        (current, earlier if known_elsewhere else None)]
    assert case.reads == (["calendar_list"] if decision == "selected" else [])


@given(st.lists(st.sampled_from(["email_search", "calendar_list", "email_send", None]), max_size=5),
       st.booleans(), st.booleans())
@example(["email_search"], False, True)
@example(["calendar_list", "email_search"], True, False)
def test_plan_preserves_offered_routes_and_only_reports_isolated_failure(selected, truncated, recovered):
    from nullion.source_selection import selected_read_sources, only_failed_source_check

    def create(**kwargs):
        import json
        payload = json.loads(kwargs["messages"][0]["content"][0]["text"])
        assert payload["route_descriptions"] == ({r: r for r in routes} if recovered else {})
        items = kwargs["tools"][0]["input_schema"]["properties"]["selected_read_tools"]["items"]
        assert items["enum"] == sorted(routes)
        return {"completion": {"status": "incomplete" if truncated else "completed"},
                "content": [{"type": "tool_use", "name": "resolve_account_source_choice",
                             "input": {"selected_read_tools": selected, "other": 1}}]}

    routes = ["email_search", "calendar_list"] if recovered else ["email_search"]
    actual = selected_read_sources(SimpleNamespace(create=create), "予定とメール", [{"read_tools": routes}],
                                   registry=registry() if recovered else None)
    expected = None if truncated or not set(selected).issubset(routes) else tuple(dict.fromkeys(selected))
    assert actual == expected
    failure = {"tool_name": "request_tool_scope", "status": "failed",
               "output": {"reason": "source_choice_check_unavailable", "executed": False}}
    results = [failure]
    if recovered:
        results.append({"tool_name": "email_search", "status": "completed"})
    assert only_failed_source_check(results) == (not recovered)
    assert not only_failed_source_check([{**failure, "output": {}}])

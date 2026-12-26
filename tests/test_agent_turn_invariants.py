"""Cross-workflow invariants for fresh, interrupted, and scheduled turns."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st
from langgraph.graph import END

from nullion.agent_orchestrator import (
    _agent_turn_route_after_model,
    _agent_turn_route_after_step,
    _compiled_agent_turn_graph,
)
from nullion.agent_turn.approvals import _restore_suspended_receipts
from nullion.agent_turn.execution import _ToolBatch
from nullion.agent_turn.model_step import _complete_after_timeout, _model_transition
from nullion.agent_turn.planning import _bind_task_files
from nullion.agent_turn.policy import _tool_invocation_signature
from nullion.agent_turn.request import _ModelRequest
from nullion.agent_turn.selection import _receipts_for_calls, _approved_selection_messages
from nullion.agent_turn.state import TurnResult, _serialize_pending_tool_calls
from nullion.agent_turn.telemetry import _failure_metrics, _tool_source_domain
from nullion.approval_context import FLOW_TRIGGER_CONTEXT_KEY
from nullion.tools import (
    ToolInvocation,
    ToolRegistry,
    ToolResult,
    ToolRiskLevel,
    ToolSideEffectClass,
    ToolSpec,
    pending_tool_approval_matches,
)

LABELS = st.sampled_from(["три", "٣", "Ⅲ", "丙", "🫒", "নমুনা", "x", ""])
TOKEN = st.text(alphabet="0123456789abxyz_漢ع", min_size=1, max_size=10)
rounds = st.integers(0, 10_000)


@given(LABELS, st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_one_route_owns_each_transition(prompt, stop, completion, tools, pending):
    state = dict(
        user_message=prompt,
        stop_reason="tool_use" if tools else "end_turn",
        result=TurnResult("u", prompt) if stop else None,
        completion_recovery_pending=completion,
        pending_tool_batch=[{"name": "opaque"}] if pending else [],
    )
    assert _agent_turn_route_after_step(state) == (END if stop else "tools" if pending else "model")
    assert _agent_turn_route_after_model(state) == (
        END if stop else "model" if completion else "tools" if tools else "finalize"
    )
    if not stop:
        assert _agent_turn_route_after_model({**state, "message_only_reply_repair": "pending"}) == "finalize"
    assert _compiled_agent_turn_graph() is _compiled_agent_turn_graph()


@given(
    rounds,
    TOKEN,
    LABELS,
    st.sampled_from(["current", "before", "ambiguous", "duplicate", "different", "malformed", "other", "flag"]),
)
def test_one_batch_identity_is_required_to_pair_a_receipt(iteration, key, value, variant):
    args = {"value": value, "strict": True}
    call = {"type": "tool_use", "id": key, "name": "opaque", "input": args}
    record = ToolResult("native", "opaque", "completed", {"value": value})
    info = {"model_iteration": iteration, "tool_use_id": key, "arguments": dict(args)}
    calls, records, metadata = [call], [record], {"native": info}
    if variant == "before":
        info["model_iteration"] -= 1
    if variant == "ambiguous":
        records.append(replace(record, invocation_id="sibling"))
        metadata["sibling"] = dict(info)
    if variant == "duplicate":
        calls.append(dict(call))
    if variant == "different":
        info["arguments"]["value"] += "٢"
    if variant == "malformed":
        call["id"] = [key]
    if variant == "other":
        call["name"] = "opaque_other"
    if variant == "flag":
        info["arguments"]["strict"] = 1
    assert _receipts_for_calls(calls, records, metadata, iteration) == (
        {key: record} if variant == "current" else {}
    )


@given(st.permutations(("before", "grant", "after")), rounds, LABELS)
def test_approval_can_pair_prior_siblings_only(order, turn, value):
    import json

    calls = [{"type": "tool_use", "name": "opaque", "id": k, "input": {"v": value}} for k in order]
    rows = [ToolResult(k, "opaque", "completed", {"value": value}) for k in order]
    state = {
        "messages": [{"role": "assistant", "content": calls}],
        "tool_results": rows,
        "pending_approval_invocations": {"grant": {"invocation_id": "grant"}},
        "invocation_metadata": {
            k: {"tool_use_id": k, "arguments": {"v": value}, "model_iteration": turn} for k in order
        },
    }
    selected = calls[order.index("grant")]
    messages = _approved_selection_messages(state, selected)
    assert messages[-1]["content"] == [selected]
    blocks = {row["tool_use_id"]: row["content"][0]["text"] for row in messages[-2]["content"]}
    assert set(blocks) == {"before", "after"}
    for key, block in blocks.items():
        if order.index(key) < order.index("grant"):
            assert '"skipped"' not in block
        else:
            assert json.loads(block)["executed"] is False


@given(
    TOKEN,
    st.sampled_from(
        ["none", "name", "arguments", "owner", "trigger", "step", "turn", "approval", "files", "bound"]
    ),
)
def test_shared_approval_identity_is_principal_trigger_action_and_attachment_bound(key, change):
    flow = {"conversation_id": "web:c", "mission_id": "m", "mission_step_id": "s", "conversation_turn_id": "t"}
    inv = ToolInvocation("native", "email_send", "web:a", {"key": key}, flow_context=dict(flow))
    files = {"sha256": key}
    saved = SimpleNamespace(
        requested_by=inv.principal_id,
        status="pending",
        action="use_tool",
        resource=inv.tool_name,
        approval_id="p",
        context={
            "tool_name": inv.tool_name,
            "approval_invocation_id": inv.invocation_id,
            "tool_arguments": dict(inv.arguments),
            "reviewed_email_files": files,
            FLOW_TRIGGER_CONTEXT_KEY: flow,
        },
    )
    store = SimpleNamespace(get_suspended_turn=lambda _: SimpleNamespace(conversation_id="web:c", mission_id="m"))
    if change == "name":
        inv = replace(inv, tool_name="opaque")
    if change == "arguments":
        inv = replace(inv, arguments={"key": key + "1"})
    if change == "owner":
        saved.requested_by = "web:b"
    if change == "trigger":
        inv.flow_context["conversation_id"] = "web:d"
    if change == "step":
        inv.flow_context["mission_step_id"] = "s2"
    if change == "turn":
        inv.flow_context["conversation_turn_id"] = "t2"
    if change == "approval":
        saved.status = "denied"
    if change == "files":
        files = {"sha256": key + "1"}
    if change == "bound":
        inv = replace(inv, invocation_id="later")
    assert pending_tool_approval_matches(saved, inv, store=store, reviewed_email_files=files) == (change == "none")


@given(TOKEN, LABELS, st.sampled_from(["completed", "failed", "denied"]), st.booleans(), st.booleans())
def test_resume_restores_only_durable_actions_under_current_registry(key, label, status, write, proof):
    registry = ToolRegistry()
    effect = ToolSideEffectClass.ACCOUNT_WRITE if write else ToolSideEffectClass.READ
    registry.register(
        ToolSpec("opaque", "opaque", ToolRiskLevel.LOW, effect, False, 5),
        lambda _: pytest.fail("restore executed a tool"),
    )
    args = {"subject": key, "label": label}
    receipt = {"type": "action_receipt", "action": "created", "summary": "更新", "object_type": "opaque"}
    result = ToolResult("a", "opaque", status, {"action_receipt": receipt} if proof else {})
    pending = _serialize_pending_tool_calls(
        [result], {"a": {"arguments": args, "model_iteration": 2, "tool_use_id": "u"}}
    )
    state = {
        "tool_registry": registry,
        "invocation_metadata": {},
        "principal_id": "a",
        "conversation_id": "c",
        "tool_results": [],
    }
    _restore_suspended_receipts(state, pending, None)
    signature = _tool_invocation_signature(tool_name="opaque", tool_input=args)
    restored = state.get("completed_action_results", {})
    assert (signature in restored) == (write and proof)
    assert bool(state["pending_tool_receipts"]) == (status == "completed")
    assert len(state["tool_results"]) == 1


@given(rounds, st.integers(1, 40))
def test_timeout_continuation_preserves_consumed_round_and_model_usage(n, used):
    # Only the result of the scheduled recovery planner is substituted. The
    # model step must return the same current counters through the graph merge.
    state = {"iterations": n, "work_usage": {"model_calls": used}}
    turn = _ModelRequest(state, None, None, None, None, n, n + 5)
    marker = {"scheduled_artifact_recovery": {"iteration_limit": n + 3}}
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("nullion.agent_turn.model_step._scheduled_artifact_recovery_update", lambda _: marker)
        resume = _complete_after_timeout(SimpleNamespace(turn=turn))
    transition = _model_transition({"turn": {"iterations": n - 1}, "delta": {}}, resume)
    assert transition["route"] == "prepare"
    for key in ("turn", "delta"):
        assert transition[key]["iterations"] == n
        assert transition[key]["work_usage"]["model_calls"] == used
        assert (
            transition[key]["scheduled_artifact_recovery"]["iteration_limit"] - transition[key]["iterations"] == 3
        )


@given(st.lists(TOKEN, unique=True, max_size=7))
def test_receipt_projection_is_reused_only_until_new_evidence(keys):
    checkpoint = SimpleNamespace(revision=1, outcomes={"q": {"required": True, "kind": "fact"}})
    state = dict(
        workflow_checkpoint=checkpoint,
        principal_id="a",
        conversation_id="c",
        user_message="資料",
        cleanup_scope="scope",
        tool_registry=ToolRegistry(),
        completed_invocation_signatures=keys.copy(),
        completed_read_results=dict.fromkeys(keys),
        completed_action_results={"changed": True},
    )
    observations = []
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            "nullion.workflow_recovery.observe_state",
            lambda state: observations.append(len(state["tool_results"])),
        )
        patch.setattr("nullion.request_outcomes.pending", lambda _: True)
        batch = _ToolBatch(state, [])
        for k in keys:
            assert batch.outcomes_pending() and batch.outcomes_pending()
            batch.results.append(ToolResult(k, "opaque", "completed", {}))
        assert batch.outcomes_pending()
        checkpoint.revision += 1
        assert batch.outcomes_pending()
        assert observations == list(range(len(keys) + 1)) + [len(keys)]
        batch.invalidate_reads()
        assert not batch.read_signatures and not state["completed_read_results"]
        assert state["completed_action_results"] == {"changed": True}


@given(st.sampled_from(["html", "htm", "csv", "txt"]), st.booleans(), st.booleans())
def test_missing_wrong_and_valid_output_files_are_independent(kind, explicit, provided):
    from nullion.task_queue import TaskResult

    with TemporaryDirectory() as directory:
        path = Path(directory) / ("output." + kind)
        if provided:
            path.write_text(
                "<html><body><p>資料 42</p></body></html>" if kind in {"html", "htm"} else "A,B\n🍋,42\n"
            )
        task = SimpleNamespace(
            task_id="t",
            allowed_tools=["file_write"],
            metadata={
                "requires_artifact_delivery": True,
                **({"required_artifact_kind": "html"} if explicit else {}),
            },
        )
        result = TaskResult(
            "t", "success", output="資料", artifacts=[str(path), str(path), str(path.with_suffix(".missing"))]
        )
        bound = _bind_task_files(task, result)
        accepted = provided and (not explicit or kind in ("html", "htm"))
        assert (bound.status == "success") is accepted
        assert bound.artifacts == ([str(path)] if accepted else [])


@given(TOKEN, st.lists(TOKEN, max_size=6), st.sampled_from(["failed", "completed", "denied"]))
def test_metrics_do_not_persist_raw_arguments_url_credentials_or_provider_failures(key, errors, status):
    secret = "private." + key
    url = f"https://owner:{secret}@EXAMPLE.test:444/private/{secret}?key={secret}"
    result = ToolResult("a", "opaque", status, {"reason": secret, "validation": errors}, error=secret)
    assert _tool_source_domain({"source": {"source_url": url}}) == "example.test"
    assert _tool_source_domain({"url": "https://[invalid"}) is None
    metrics = _failure_metrics(result)
    assert secret not in repr(metrics)
    if status == "completed":
        assert metrics == {}
    else:
        assert metrics["validation_count"] == len(errors) and metrics["failure_reason"] == "other"


@given(
    st.sampled_from(["source", "invocation", None, "tool"]),
    st.sampled_from(["source_empty", "source_error", "source_timeout", "opaque"]),
    st.sampled_from(["live", "reused", "blocked", "unexecuted", "partial", "terminal"]),
)
def test_failed_page_retry_depends_on_observed_source_failure(scope, reason, mode):
    from nullion.agent_turn.policy import _tool_source_failure_urls

    url = "https://example.com/42"
    page = {"requested_url": url, "status": "failed", "failure_scope": scope, "failure_reason": reason}
    output = {"result_kind": "browser_page_collection", "pages": [page]}
    if mode == "reused":
        page["reused_from"] = "r1"
    if mode == "blocked":
        output["goal_status"] = "blocked"
    if mode == "terminal":
        output["terminal_user_action_required"] = True
    if mode == "unexecuted":
        output["executed"] = False
    if mode == "partial":
        output["pages"].append({"status": "completed", "requested_url": "https://example.org/三"})
    result = ToolResult("t", "browser_read_pages", "failed", output)
    can_retry = mode == "live" and (scope in ("source", "invocation") or (scope is None and reason != "opaque"))
    assert _tool_source_failure_urls(result) == ((url,) if can_retry else ())


@given(st.integers(), st.lists(st.integers(), min_size=1, max_size=3, unique=True))
def test_completed_batch_keeps_good_items_and_failed_record_ids(value, missing):
    from nullion.agent_turn.context import _project_tool_output_for_repair

    data = {"items": [{"value": value}], "errors": [{"record_id": str(i), "error": "欠損"} for i in missing]}
    packet = _project_tool_output_for_repair("opaque_batch", data)
    assert packet["items"] == data["items"] and packet["errors"] == data["errors"]


@given(st.integers(80, 180), TOKEN, TOKEN, st.sampled_from(["visible", "blocked", "unpaired", "disabled"]))
def test_native_projection_keeps_the_control_behind_a_rendered_selection(n, label, value, mode):
    from nullion.agent_turn.context import _compact_browser_snapshot_for_model_context
    from nullion.code_mode import _project_browser_snapshot

    controls = [{"tag": "button", "visible": True, "text": str(i), "element_id": "n" + str(i)} for i in range(n)]
    target = {
        "tag": "select",
        "role": "combobox",
        "element_id": "party",
        "label": label,
        "visible": False,
        "disabled": mode == "disabled",
    }
    if mode in {"visible", "disabled"}:
        target["selected_option_text"] = value
    if mode == "blocked":
        target["disabled"] = True
    controls.append(target)
    source = {
        "snapshot": {"elements": controls},
        "native_interaction": {"action_tools": {"select": "browser_select_combobox"}},
    }
    first = _compact_browser_snapshot_for_model_context(source)
    second = _project_browser_snapshot({**source, "snapshot": first}, budget=2500)["snapshot"]
    for view in [first, second]:
        chosen = [element for element in view["elements"] if element["element_id"] == "party"]
        if mode == "visible":
            assert len(chosen) == 1
            assert chosen[0]["source_pointer"] == f"/snapshot/elements/{n}"
            assert chosen[0]["selected_option_text"] == value and "value" not in chosen[0]
        else:
            assert not chosen
    assert "source_pointer" not in target
    from nullion.request_outcomes import _live_browser_continuations

    registry = SimpleNamespace(
        list_specs=lambda: [SimpleNamespace(name="browser_select_combobox")],
        get_spec=lambda name: SimpleNamespace(name=name),
    )
    output = {"session_id": "abc", "snapshot": source["snapshot"]}
    handoff = _live_browser_continuations([ToolResult("t", "browser_snapshot", "completed", output)], registry)
    if mode == "visible":
        assert handoff[0]["controls"][0]["element_id"] == "party"
    else:
        assert not handoff


@given(st.booleans(), st.booleans(), TOKEN)
def test_tool_batch_hands_the_same_receipts_to_all_graph_exits(failed, retire, identity):
    from nullion.agent_turn.execution import _ToolCall

    registry = ToolRegistry()
    state = dict(
        principal_id="操作", conversation_id="abc", user_message="依頼", cleanup_scope="s", tool_registry=registry
    )
    batch = _ToolBatch(state, [])
    call = _ToolCall(identity, "opaque", {})
    call.result = ToolResult(identity, "opaque", "failed", {"reason": "unknown_tool"})
    batch.results.append(call.result)
    batch.artifacts.append("output.csv")
    receipt = ToolResult("scope", "request_tool_scope", "completed", {"available_tools": ["opaque", "sibling"]})
    batch.recovered_scope(call, (ToolRegistry(), receipt, "web"), retire=retire)
    handed = []

    def inspect(frame, **kwargs):
        handed.append((frame, kwargs))
        return {"result": "end"}

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("nullion.agent_turn.execution._complete_agent_turn", inspect)
        result = (batch.failed if failed else batch.complete)("確認")
    [(frame, options)] = handed
    assert (options.get("response_fulfilled") is False) == failed
    assert len(batch.blocks) == 1 and batch.blocks[0]["tool_use_id"] == identity
    assert result["tool_recovery_scopes_attempted"] == ["web"]
    assert result["tool_registry"] is frame["tool_registry"] is batch.registry
    assert result["tool_results"] == frame["tool_results"] == batch.results
    assert result["artifacts"] == frame["artifacts"] == ["output.csv"]
    assert "sibling" in batch.results[-1].output["available_tools"]
    assert ("opaque" in batch.results[-1].output["available_tools"]) != retire


@given(st.sampled_from(["web", "telegram", "slack", "discord"]), st.booleans())
def test_real_turn_releases_its_scope_exactly_once_including_publication_error(surface, crash):
    from nullion.agent_orchestrator import AgentOrchestrator

    calls, cleaned = [], []
    registry = ToolRegistry()
    registry.register_cleanup_hook(cleaned.append)

    def submit(**kwargs):
        calls.append(kwargs)
        return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "承知しました。"}]}

    agent = AgentOrchestrator(model_client=SimpleNamespace(create=submit))

    def run():
        return agent.run_turn(
            conversation_id=surface + ":42",
            principal_id="op",
            user_message="記録",
            conversation_history=[],
            tool_registry=registry,
            policy_store=None,
            approval_store=None,
        )

    if crash:

        def fail(*args, **kwargs):
            raise RuntimeError("publication failure")

        with pytest.MonkeyPatch.context() as patch:
            patch.setattr("nullion.completion_pipeline.publish_completion", fail)
            with pytest.raises(RuntimeError, match="publication failure"):
                run()
    else:
        assert "承知" in run().final_text
    assert len(calls) == 1 and len(cleaned) == 1 and cleaned[0]


@given(st.sets(st.sampled_from(["a", "b", "c"])), st.sets(st.sampled_from(["a", "b", "c"])))
def test_recovery_preserves_extension_discovery_and_restricted_scope(allowed, blocked):
    from nullion.agent_turn.recovery import _BlockedToolRegistry

    called = []

    class Registry:
        source_artifact_extensions = {".csv", ".txt"}

        def get_spec(self, name):
            return SimpleNamespace(name=name, side_effect_class=ToolSideEffectClass.WRITE)

        def artifact_production_tools(self, extensions):
            return tuple(sorted(allowed))

        def prepare_artifact_production(self, extensions):
            called.append(extensions)
            return Registry()

    registry = _BlockedToolRegistry(Registry(), blocked)
    assert registry.source_artifact_extensions == Registry.source_artifact_extensions
    result = registry.prepare_artifact_production([".csv"])
    assert set(result.artifact_production_tools([".csv"])) == allowed - blocked
    assert len(called) == int(bool(allowed - blocked))
    for tool in blocked:
        with pytest.raises(KeyError):
            result.get_spec(tool)


@given(st.integers(0, 3), st.sampled_from(["die", "cancel", "ask", "partial"]), TOKEN)
def test_mission_stops_before_later_actions_and_preserves_useful_work(complete, mode, label):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.missions import MissionRecord, MissionStep, MissionStatus, MissionContinuationPolicy
    from nullion.runtime_store import RuntimeStore

    store = RuntimeStore()
    mission = MissionRecord(
        "m",
        "web:一",
        label,
        label,
        MissionStatus.PENDING,
        MissionContinuationPolicy.AUTO_FINISH,
        steps=tuple(MissionStep(str(i), label, "pending", "execute") for i in range(complete + 2)),
    )
    ran = []
    with TemporaryDirectory() as directory:
        path = Path(directory) / "r.txt"
        path.write_text(label)

        def step(**kwargs):
            i = len(ran)
            ran.append(i)
            if i < complete:
                return TurnResult(str(i), f"答え{i}", artifacts=[str(path)] if i == 0 else [])
            if mode == "die":
                raise TimeoutError()
            if mode == "cancel":
                store.cancel_mission("m")
            return TurnResult(
                str(i),
                "選択\n1. 一\n2. 二",
                response_fulfilled=False,
                response_presentation={"needs_input": mode == "ask", "options": ["一", "二"]},
            )

        actor = AgentOrchestrator(model_client=object())
        actor.run_turn = step
        result = actor.run_mission(
            mission=mission,
            conversation_id="web:一",
            principal_id="web:一",
            conversation_history=[],
            tool_registry=ToolRegistry(),
            policy_store=store,
            approval_store=store,
            runtime_store=store,
        )
        assert len(ran) == complete + 1
        assert result.completed_steps == complete
        if mode == "ask":
            assert result.status == "waiting_user" and result.response_presentation["options"] == ["一", "二"]
            assert "1. 一" in result.final_summary
            assert store.get_mission("m").status == MissionStatus.WAITING_USER
        elif mode == "cancel":
            assert result.status == "cancelled" and not result.artifacts
        else:
            assert result.status == "failed"
            for i in range(complete):
                assert f"答え{i}" in result.final_summary
            assert list(result.artifacts) == ([str(path.resolve())] if complete else [])


@given(
    TOKEN,
    st.integers(0, 5),
    st.integers(0, 3),
    st.sampled_from(["same", "request", "file", "source", "failed_capture"]),
)
def test_late_failures_never_reassign_an_answer_to_another_request(label, n, before, changed):
    from nullion.agent_turn.completion import _preserved_source_answer_on_failure
    from tests.test_source_failure_preservation import source_state, prepare_state

    state = source_state()
    state["user_message"] = label
    state["tool_results"].extend(ToolResult(f"prior{i}", "read", "failed", {}) for i in range(before))
    prepare_state(state)
    if changed == "failed_capture":
        from nullion.browser_verified_records import verified_page_capture

        page = verified_page_capture(
            page_url="https://example.test/current",
            capture_time=55,
            context=["比較"],
            fields=["title"],
            rows=[{"title": "追加情報"}],
        )
        state["tool_results"].append(
            ToolResult("later", "browser_read_pages", "failed", {"verified_pages": [page]})
        )
    if changed == "file":
        state["artifacts"] = ["different.pdf"]
    if changed == "request":
        state["user_message"] = label + "他"
    if changed == "source":
        state["tool_results"].append(ToolResult("new", "read", "completed", {"value": 7}))
    state["tool_results"].extend(ToolResult(str(i), "attempt", "failed", {}) for i in range(n))
    kept = _preserved_source_answer_on_failure(state, "不足")
    assert bool(kept and kept[1].get("source_answer_preserved")) == (changed == "same")
    if changed == "failed_capture":
        assert kept and "追加情報" in kept[0]
    if changed == "same":
        assert "71 USD" in kept[0] and kept[1]["fulfillment_satisfied"] is False


@given(st.integers(1, 6), st.integers(1, 6), st.integers(1, 12), TOKEN)
def test_listing_uses_one_schema_and_keeps_distinct_selected_rows(groups, repetitions, requested, name):
    from nullion.agent_turn.state import _ListingSelection
    from nullion.agent_turn.listings import _listing_selection_model_input, _selected_listing_rows
    from jsonschema import Draft202012Validator

    choices = [(n, f"{name}{n}", n // repetitions) for n in range(groups * repetitions)]
    listing = _ListingSelection((), (), 12, choices, {}, True)
    ids = list(range(1, min(len(choices), 12) + 1))
    data = {"ids": ids, "requested_count": requested}
    spec = _listing_selection_model_input({}, listing)["tools"][0]
    Draft202012Validator(spec["input_schema"]).validate(data)
    response = {"content": [{"type": "tool_use", "name": spec["name"], "input": data}]}
    rows, count = _selected_listing_rows(listing, response)
    assert count == requested
    assert [n for n, _ in rows] == list(range(0, len(ids), repetitions))[:requested]


@given(TOKEN, st.integers(0, 3), st.integers(1, 4))
def test_timeout_with_missing_file_preserves_the_bound_findings_once(label, before, after):
    from tests.test_source_failure_preservation import source_state, prepare_state
    from nullion.agent_turn.completion import _complete_agent_turn

    state = source_state()
    state.update(
        user_message=label,
        tool_flow_context={"requires_artifact_delivery": True, "required_artifact_extensions": [".pdf"]},
    )
    state["tool_results"].extend(ToolResult(f"early{i}", "attempt", "failed", {}) for i in range(before))
    prepare_state(state)
    state["tool_results"].extend(ToolResult(f"late{i}", "attempt", "failed", {}) for i in range(after))
    result = _complete_agent_turn(state, final_text="未完", response_fulfilled=False, model_timed_out=True)[
        "result"
    ]
    assert result.final_text.count("Option A · 71 USD") == 1
    assert result.final_text.count("The requested file could not be attached.") == 1
    assert not result.artifacts and result.response_fulfilled is False


@given(TOKEN, st.integers(1, 5), st.sampled_from(["timeout", "limit", "exhausted", "available"]))
def test_conflicting_link_review_never_borrows_another_call(label, allowance, stop):
    from tests.test_complete_request_repairs import calendar_result
    from nullion.agent_turn.completion import _complete_agent_turn
    from nullion.tools import ToolRegistry

    target = "https://hotel.test/?a=2026-12-13&b=2026-12-14"
    calls = []

    def create(**kwargs):
        calls.append(kwargs)
        return {"content": []}

    used = allowance - int(stop != "exhausted")
    state = {
        "user_message": label,
        "conversation_id": "web:limit",
        "principal_id": "web:limit",
        "orchestrator": SimpleNamespace(model_client=SimpleNamespace(create=create)),
        "tool_results": [calendar_result()],
        "tool_registry": ToolRegistry(),
        "artifacts": [],
        "work_usage": {"model_calls": used},
        "tool_flow_context": {"execution_model_call_budget": {"limit": allowance, "baseline": 0}},
    }
    result = _complete_agent_turn(
        state,
        final_text="予約 2026-11-21\n" + target,
        preparation_applied=True,
        model_timed_out=stop == "timeout",
        reached_iteration_limit=stop == "limit",
    )["result"]
    assert target not in result.final_text and "2026-11-21" in result.final_text
    assert len(calls) == int(stop == "available")
    assert result.work_usage["model_calls"] == used + len(calls)


@settings(deadline=None)
@given(
    st.integers(min_value=0, max_value=18),
    st.sampled_from(["pdf", "HTM", "csv"]),
    st.sampled_from(["run", "mutate", "read"]),
    st.booleans(),
)
def test_wrapped_tool_metadata_and_observed_scope_have_one_owner(depth, extension, action, succeeded):
    from nullion.agent_turn.artifacts import _required_attachment_extensions_from_turn_state
    from nullion.agent_turn.policy import (
        _scheduler_action_contract,
        _scope_required_tool_names,
        _latest_scope_available_tool_names,
        _completion_review_scope_contract,
    )
    from nullion.tools import native_tool_metadata

    class Layer:
        def get_spec(self, name):
            raise KeyError(name)

        def invoke(self, invocation):
            pytest.fail("A metadata lookup granted execution")

    spec = SimpleNamespace(name="読み取る")
    base = SimpleNamespace(get_spec=lambda name: spec, scheduled_source_scope={"available_tools": ["元"]})
    reg = base
    for i in range(depth):
        layer = Layer()
        setattr(layer, "_registry" if i % 2 else "_delegate", reg)
        reg = layer
    base._delegate = reg
    assert native_tool_metadata(reg, spec.name) is spec
    del base.get_spec
    assert native_tool_metadata(reg, spec.name) is None
    receipts = [
        ToolResult(
            "a",
            "request_tool_scope",
            "completed",
            {
                "available_tools": ["元"],
                "required_tool_names": ["必須"],
                "capabilities": ["scheduler_mutate"],
                "artifact_extensions": [".png"],
            },
        ),
        ToolResult(
            "b",
            "request_tool_scope",
            "completed" if succeeded else "failed",
            {
                "available_tools": [],
                "required_tool_names": [],
                "scheduler_action": action,
                "required_artifact_extensions": extension,
            },
        ),
        ToolResult("c", "request_tool_scope", "completed", {"outcome_updates": []}),
    ]
    assert _scope_required_tool_names(reg, iter(receipts)) == (set() if succeeded else {"必須"})
    assert _latest_scope_available_tool_names(receipts) == (set() if succeeded else {"元"})
    assert _scheduler_action_contract(reg, iter(receipts)) == (
        ("" if action == "read" else action) if succeeded else "mutate"
    )
    assert isinstance(_completion_review_scope_contract(reg, ()), dict)
    expected = ".html" if extension == "HTM" else "." + extension
    state = {"tool_results": receipts, "tool_flow_context": {"artifact_extensions": ".PNG"}}
    assert _required_attachment_extensions_from_turn_state(state) == (
        (".png", expected) if succeeded else (".png",)
    )


@given(st.booleans(), st.booleans(), st.booleans(), TOKEN)
def test_package_selection_cannot_redeclare_files_or_mutate_the_original_call(new, repeated, needed, title):
    from nullion.agent_turn.execution import _package_scope_arguments
    from copy import deepcopy

    row = {"kind": "artifact", "id": title, "required": needed}
    declarations = [row] * (1 + int(repeated)) + [{"kind": "action", "id": title + "別"}]
    arguments = {"required_outcomes": declarations, "outcome_updates": [{"id": title}]}
    original = deepcopy(arguments)
    workflow = SimpleNamespace(outcomes={} if new else {title: {}})
    result = _package_scope_arguments(arguments, workflow)
    assert arguments == original
    if new and needed and not repeated:
        assert result == {"required_outcomes": declarations[-1:], "outcome_updates": []}
    else:
        assert result == original


@given(
    st.sampled_from(["telegram:1", "web:一", "discord:2", "slack:3"]),
    st.booleans(),
    st.booleans(),
    st.booleans(),
    st.sampled_from([None, [], ["本", "会議"], ("資料", "Envoyer")]),
)
def test_resumed_choices_retain_the_origin_and_numeric_labels(owner, waiting, complete, superseded, choices):
    from nullion.approval_resume import update_resumed_task_frame
    from nullion.chat_operator import _planner_clarification_frame
    from nullion.runtime_store import RuntimeStore
    from nullion.task_frames import TaskFrameStatus
    from nullion.turn_dispatch_choices import recorded_choice_label, turn_choice_fields

    store = RuntimeStore()
    frame = replace(
        _planner_clarification_frame(
            conversation_id=owner,
            branch_id="b",
            turn_id="t",
            original_message="正",
            question="相談",
            requested_attachment_extensions=[],
        ),
        status=TaskFrameStatus.WAITING_APPROVAL,
    )
    store.add_task_frame(frame)
    store.set_active_task_frame_id(owner, frame.frame_id)
    suspension = SimpleNamespace(
        conversation_id=owner, resume_token={"conversation_turn_id": "z" if superseded else "t"}
    )
    update_resumed_task_frame(store, suspension, needs_input=waiting, complete=complete)
    expected = (
        TaskFrameStatus.WAITING_APPROVAL
        if superseded
        else TaskFrameStatus.WAITING_INPUT
        if waiting
        else TaskFrameStatus.COMPLETED
        if complete
        else TaskFrameStatus.ACTIVE
    )
    assert store.get_task_frame(frame.frame_id).status == expected
    assert bool(store.get_active_task_frame_id(owner)) == (expected != TaskFrameStatus.COMPLETED)
    pending = {"operation": "select", "metadata": ["A"]}
    fields = turn_choice_fields({"needs_input": waiting, "numbered_choices": choices, "pending_request": pending},
                                "\n".join(f"{at}. {label}" for at, label in enumerate(choices or (), 1)))
    pending["metadata"].clear()
    assert fields["pending_request"]["metadata"] == ["A"]
    assert recorded_choice_label(fields, 2) == (choices[1] if choices else None)
    hidden = turn_choice_fields({"numbered_choices": choices, "choice_settings": [{}, {}],
                                 "pending_request": {"research_stop_option": 2, "browser_confirmation": {"url": "u"}}}, "1. 別\n2. もの\n3. Autre")
    assert "numbered_choices" not in hidden and "choice_settings" not in hidden
    assert bool(hidden["pending_request"]) == (choices is None)
    secret = "Use token=sk-" + "abcdefghijklmnopqrstuvwxyz1234567890ABCD"
    masked = turn_choice_fields({"numbered_choices": [secret, "Stop"], "choice_settings": [{"a": 1}, {}]},
                                f"1. {secret}\n2. Stop")
    assert masked["numbered_choices"][0] != secret and masked["choice_settings"] == [{"a": 1}, {}]
    assert bool(fields.get("needs_input")) == waiting


@given(st.sampled_from(('a', '番号', 'رقم')), st.booleans())
def test_mission_collector_replaces_only_same_tool_invocation(identifier, same_tool):
    from nullion.agent_orchestrator import _collect_step_result

    old = ToolResult(identifier, 'a', 'approval_required', {})
    new = ToolResult(identifier, 'a' if same_tool else 'b', 'completed', {})
    prior = TurnResult('1', None, tool_results=[old])
    progress = prior.tool_results
    result = TurnResult('2', None, tool_results=[new])
    _collect_step_result(prior, result)
    _collect_step_result(prior, result)
    assert progress is prior.tool_results
    assert progress == ([new] if same_tool else [old, new])


@given(st.sampled_from(('a', '承認', 'موافقة')), st.sampled_from(('changed', 'unavailable', 'missing')))
def test_selected_approval_cannot_switch_to_another_mission_checkpoint(selected, mode):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.missions import MissionStatus

    reads = []
    def lookup(key):
        reads.append(key)
        return SimpleNamespace(approval_id=key, mission_id='m', resume_token={}, pending_step_idx=0)

    store = SimpleNamespace(
        get_suspended_turn=lookup,
        get_mission=lambda key: None if mode == 'missing' else SimpleNamespace(
            waiting_on=selected + '2', status=MissionStatus.WAITING_APPROVAL),
        get_approval_request=lambda key: None,
    )
    result = AgentOrchestrator(model_client=None)._resume_mission_approval(
        selected, 'web:c', 'p', None if mode == 'unavailable' else store, ToolRegistry(), 10)
    assert reads == ([] if mode == 'unavailable' else [selected])
    assert result.approval_checkpoint_error == 'invalid'


@given(TOKEN, st.integers(1, 4))
def test_resuming_the_same_file_error_does_not_claim_findings(label, failures):
    from nullion.agent_turn.completion import _preserved_source_answer_on_failure
    from nullion.execution_outcome import prepare_answer

    results = [ToolResult(str(i), 'web_fetch', 'failed', {}) for i in range(failures)]
    state = dict(user_message='調査', tool_results=results, artifacts=[],
                 tool_flow_context={'requires_artifact_delivery': True, 'required_artifact_extensions': ['.pdf']},
                 completion_prepared_answer=prepare_answer('調査', label, results, finalized=True))
    reply, presentation = _preserved_source_answer_on_failure(state, label)
    assert reply == presentation["source_answer_terminal_failure"] == label
    for failure in (None, "بديل"):
        state["completion_prepared_answer"] = prepare_answer("調査", reply, results, finalized=True)
        reply, _ = _preserved_source_answer_on_failure(state, failure)
        assert reply == label

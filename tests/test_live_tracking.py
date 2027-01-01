"""Contracts for bounded observation plans and transactional live tracking."""

from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace

import pytest

from nullion.live_tracking import (
    LiveTrackerStore,
    LiveTrackerEngine,
    Observation,
    evaluate_structured,
    evaluate_semantic,
    validate_plan,
    public_tracker,
    utcnow,
    MAX_INTERVAL,
)
from nullion.tools import (
    ToolRegistry,
    ToolSpec,
    ToolRiskLevel,
    ToolSideEffectClass,
    ToolResult,
    ToolInvocation,
)


@pytest.fixture
def fixture(tmp_path, monkeypatch):
    from nullion.runtime import bootstrap_persistent_runtime

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    registry = ToolRegistry()
    readings = []

    def read(inv):
        readings.append(inv)
        return ToolResult(
            inv.invocation_id, inv.tool_name, "completed", {"reading": 23}
        )

    registry.register(
        ToolSpec(
            "sensor_read",
            "Read sensor",
            ToolRiskLevel.LOW,
            ToolSideEffectClass.READ,
            False,
            2,
        ),
        read,
    )
    store = LiveTrackerStore(tmp_path / "runtime.db")
    return SimpleNamespace(
        runtime=runtime, registry=registry, store=store, readings=readings
    )


def matcher(op="greater_than", value=20):
    return {
        "kind": "structured",
        "conditions": [
            {
                "step": 0,
                "pointer": "/reading",
                "op": op,
                "value": value,
                "label": "Reading",
            }
        ],
        "summary": "The sensor condition is met.",
    }




def create(f, *, now=None, **overrides):
    now = now or utcnow()
    kwargs = dict(
        name="Sensor watch",
        principal_id="web:alpha",
        conversation_id="web:alpha",
        workspace_id="workspace_admin",
        probe=[{"tool_name": "sensor_read", "arguments": {}}],
        matcher=matcher(),
        interval_seconds=5,
        expires_at=now + timedelta(seconds=90),
        request_key="create-a",
        now=now,
    )
    kwargs.update(overrides)
    return f.store.create(**kwargs)


@pytest.mark.parametrize(
    "op,value,reading,expected",
    [
        ("equals", 23, 23, "matched"),
        ("equals", False, 0, "no_match"),
        ("equals", 23, 23.0, "no_match"),
        ("in", [0, True], False, "no_match"),
        ("not_in", [], False, "matched"),
        ("not_equals", 23, 23, "no_match"),
        ("greater_than", 20, 23, "matched"),
        ("less_than", 20, 23, "no_match"),
        ("in", [20, 23], 23, "matched"),
        ("not_in", [None, ""], 23, "matched"),
        ("exists", None, None, "no_match"),
        ("exists", None, 0, "matched"),
        ("greater_than", 20, "23", "unknown"),
        ("not_equals", None, "pending", "matched"),
    ],
)
def test_structured_comparisons_are_typed(op, value, reading, expected):
    result = evaluate_structured(matcher(op, value), [{"reading": reading}], None)
    assert result.status == expected
    if expected == "matched" and reading is not None and not isinstance(reading, bool):
        assert str(reading) in result.summary


@pytest.mark.parametrize("pointer,expected", [
    ("/temp~1室/~0値/0", "matched"),
    ("/temp~1室/~0値/1", "no_match"),
    ("/temp~1室/~0値/2", "unknown"),
    ("/temp~1室/~0値/-", "unknown"),
    ("/temp~1室/~0値/0/0", "unknown"),
    ("/temp~1室/~2値/0", "unknown"),
])
def test_structured_tracker_reads_exact_fields_from_a_source(pointer, expected):
    condition = matcher("equals", "空き")
    condition["conditions"][0]["pointer"] = pointer
    reading = {"temp/室": {"~値": ["空き", None]}}
    assert evaluate_structured(condition, [reading], None).status == expected


def test_missing_field_is_unknown_and_changed_records_initial_baseline():
    assert (
        evaluate_structured(matcher("not_equals", "pending"), [{}], None).status
        == "unknown"
    )
    assert evaluate_structured(matcher("exists"), [{}], None).status == "unknown"
    first = evaluate_structured(matcher("changed"), [{"reading": 12}], None)
    assert first.status == "no_match" and first.baseline == [12]
    changed = evaluate_structured(matcher("changed"), [{"reading": 13}], first.baseline)
    assert changed.status == "matched"


@pytest.mark.parametrize(
    "side,delegated",
    [
        (ToolSideEffectClass.WRITE, ()),
        (ToolSideEffectClass.DANGEROUS_EXEC, ()),
        (ToolSideEffectClass.READ, ("other",)),
    ],
)
def test_probe_cannot_repeat_writes_execution_or_delegated_gateways(
    fixture, side, delegated
):
    fixture.registry.register(
        ToolSpec(
            "unsafe",
            "Other tool",
            ToolRiskLevel.HIGH,
            side,
            True,
            2,
            delegated_tools=delegated,
        ),
        lambda inv: None,
    )
    with pytest.raises(ValueError, match="read-only"):
        validate_plan(
            [{"tool_name": "unsafe", "arguments": {}}], matcher(), fixture.registry
        )


def test_store_idempotency_workspace_boundary_and_checkpoint_restart(fixture):
    a = create(fixture)
    duplicate = create(fixture, name="Different retry name")
    assert duplicate["id"] == a["id"]
    assert fixture.store.get(a["id"], "workspace_other") is None
    assert fixture.store.stop(a["id"], "workspace_other") is None
    assert fixture.store.list("workspace_other") == []
    fixture.runtime.checkpoint(force=True)
    reopened = LiveTrackerStore(fixture.store.path)
    assert reopened.get(a["id"])["probe"] == a["probe"]
    assert "probe" not in public_tracker(a) and "principal_id" not in public_tracker(a)


@pytest.mark.parametrize(
    "field,value",
    [
        ("interval_seconds", True),
        ("interval_seconds", 1),
        ("interval_seconds", MAX_INTERVAL + 1),
        ("notify_on_expiry", "yes"),
        ("expires_at", datetime.now(timezone.utc) - timedelta(seconds=1)),
    ],
)
def test_invalid_windows_and_cadence_are_rejected(fixture, field, value):
    with pytest.raises(ValueError):
        create(fixture, **{field: value})


def test_delete_removes_tracker_lifecycle_state_and_ignores_stale_workers(fixture):
    store = fixture.store
    now = utcnow()
    job = create(fixture, now=now)
    ident = job["id"]
    expired = now + timedelta(seconds=91)
    store.expire(expired)
    notice = store.claim_notice(expired)
    assert notice and notice["tracker_id"] == ident
    renewed = store.restart(ident, job["workspace_id"], job["conversation_id"], 90, "retry-window", now=expired)
    assert store.confirm_start_receipt(ident, renewed["expires_at"])
    leased, token = store.claim(1, now=expired)
    assert leased["id"] == ident
    neighbor = create(fixture, now=expired, name="Keep watch", request_key="neighbor")

    assert store.delete(ident, "workspace_other") is None
    assert store.get(ident) is not None
    assert store.delete(ident, job["workspace_id"], deletion_key="approved-call") == {"id": ident, "name": job["name"]}
    assert store.delete(ident, job["workspace_id"]) is None
    assert not store.finish(ident, token, Observation("matched", "Stale check"), now=expired)
    store.finish_notice(notice, True, now=expired)

    reopened = LiveTrackerStore(store.path)
    assert reopened.get(ident) is None
    assert reopened.delete(ident, job["workspace_id"], deletion_key="approved-call") == {"id": ident}
    assert reopened.delete(ident, job["workspace_id"], deletion_key="another-call") is None
    assert reopened.delete(ident, "workspace_other", deletion_key="approved-call") is None
    assert reopened.get(neighbor["id"]) == neighbor
    with reopened.connection() as db:
        for table in ("live_tracker_choices", "live_tracker_restarts", "live_tracker_notifications"):
            assert db.execute(f"SELECT 1 FROM {table} WHERE tracker_id=?", (ident,)).fetchone() is None
    with pytest.raises(ValueError, match="was deleted"):
        create(fixture, now=expired)
    assert create(fixture, now=expired, request_key="new-request")["id"] != ident


@pytest.mark.parametrize(("mode", "threshold"), [("allow_all", 4), ("risk_based", 6)])
def test_chat_tracker_delete_always_requires_exact_consent_and_replays_receipt(fixture, mode, threshold):
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.live_tracking_tools import register_live_tracker_tools
    from nullion.policy import SentinelPolicy
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolExecutor, ToolInvocation

    store = fixture.store
    job = create(fixture)
    fixture.registry.live_tracker_store_path = store.path
    register_live_tracker_tools(fixture.registry)
    policy = SentinelPolicy.from_values(mode=mode, risk_threshold=threshold)
    executor = ToolExecutor(store=fixture.runtime.store, registry=fixture.registry, sentinel_policy=policy)
    invocation = ToolInvocation("delete-exact", "delete_live_tracker", job["principal_id"], {"id": job["id"]})
    pending = executor.invoke(invocation)
    assert pending.status == "denied" and pending.output["reason"] == "approval_required"
    assert store.get(job["id"]) is not None
    approve_request_with_mode(fixture.runtime, pending.output["approval_id"], mode="once", source="test")
    completed = executor.invoke(invocation)
    assert completed.status == "completed"
    assert store.get(job["id"]) is None
    fixture.runtime.checkpoint(force=True)

    reopened = bootstrap_persistent_runtime(fixture.runtime.checkpoint_path)
    executor = ToolExecutor(store=reopened.store, registry=fixture.registry, sentinel_policy=policy)
    replay = executor.invoke(invocation)
    assert replay.status == "completed" and replay.output["action_receipt"]["object_id"] == job["id"]
    assert replay.output["action_receipt"] == completed.output["action_receipt"]
    stale = executor.invoke(ToolInvocation("new-invocation", invocation.tool_name, invocation.principal_id, invocation.arguments))
    assert stale.status == "failed" and stale.output["reason"] == "live_tracker_not_found"


def test_a_yes_to_a_tracker_that_is_already_gone_says_so(fixture):
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.approval_display import approved_action_message
    from nullion.live_tracking_tools import register_live_tracker_tools
    from nullion.tools import ToolExecutor, ToolInvocation

    job = create(fixture)
    fixture.registry.live_tracker_store_path = fixture.store.path
    register_live_tracker_tools(fixture.registry)
    executor = ToolExecutor(store=fixture.runtime.store, registry=fixture.registry)
    calls = [ToolInvocation(key, "delete_live_tracker", job["principal_id"], {"id": job["id"]}) for key in ("a", "b")]
    cards = [executor.invoke(call).output["approval_id"] for call in calls]
    for card in cards:
        approve_request_with_mode(fixture.runtime, card, mode="once", source="test")
    first, second = map(executor.invoke, calls)
    assert "TRACKER DELETED: " + job["name"] in approved_action_message(first)
    assert second.status == "completed" and second.output["already_deleted"] is True
    assert "action_receipt" not in second.output or second.output["action_receipt"].get("action") != "deleted"
    assert "TRACKER ALREADY DELETED: " + job["name"] in approved_action_message(second)


def test_the_first_delete_card_pauses_its_request(fixture):
    """A card made by the tool names no chat. The request went on without waiting and asked a second time."""
    from nullion.agent_turn.approvals import _ensure_runtime_approval_for_required_result
    from nullion.live_tracking_tools import register_live_tracker_tools
    from nullion.tools import ToolExecutor, ToolInvocation

    job, store = create(fixture), fixture.runtime.store
    fixture.registry.live_tracker_store_path = fixture.store.path
    register_live_tracker_tools(fixture.registry)
    flow = {"conversation_id": "telegram:1", "conversation_turn_id": "turn-1"}
    call = ToolInvocation("call-1", "delete_live_tracker", job["principal_id"], {"id": job["id"]}, flow_context=flow)
    refused = ToolExecutor(store=store, registry=fixture.registry).invoke(call)
    waits = lambda asked: _ensure_runtime_approval_for_required_result(
        store, invocation=asked, result=refused, tool_registry=fixture.registry)
    other = ToolInvocation("call-2", call.tool_name, call.principal_id, call.arguments, flow_context=flow)
    stranger = ToolInvocation("call-1", call.tool_name, "telegram:999", call.arguments, flow_context=flow)
    assert waits(other) is None and waits(stranger) is None
    assert waits(call) == refused.output["approval_id"]
    assert len(store.list_approval_requests()) == 1


def test_capacity_leases_survive_worker_restart_and_only_one_result_can_finish(fixture):
    a = create(fixture)
    create(fixture, request_key="b")
    job, token = fixture.store.claim(1)
    restarted = LiveTrackerStore(fixture.store.path)
    assert restarted.claim(1) is None
    assert (
        restarted.finish(job["id"], "wrong-token", Observation("matched", "Wrong"))
        is False
    )
    assert (
        restarted.finish(job["id"], token, Observation("matched", "Reading 23")) is True
    )
    assert (
        restarted.finish(job["id"], token, Observation("matched", "Duplicate")) is False
    )
    one = restarted.claim_notice()
    assert one and restarted.claim_notice() is None
    restarted.finish_notice(one, True)
    assert restarted.claim_notice() is None


def test_stop_during_check_suppresses_late_match_and_can_resume_before_deadline(
    fixture,
):
    a = create(fixture)
    job, token = fixture.store.claim(4)
    fixture.store.stop(a["id"], "workspace_admin")
    assert not fixture.store.finish(
        a["id"], token, Observation("matched", "Late result")
    )
    assert fixture.store.claim_notice() is None
    resumed = fixture.store.resume(a["id"], "workspace_admin")
    assert resumed["expires_at"] == a["expires_at"] and resumed["state"] == "active"


def test_expiry_never_delivers_late_match_or_resumes_expired_job(fixture):
    now = utcnow()
    a = create(fixture, now=now)
    job, token = fixture.store.claim(1, now)
    future = now + timedelta(seconds=91)
    assert not fixture.store.finish(
        a["id"], token, Observation("matched", "Late"), future
    )
    fixture.store.expire(future)
    assert fixture.store.get(a["id"])["state"] == "expired"
    notice = fixture.store.claim_notice(future)
    assert (
        notice["kind"] == "expired"
        and "No matching result was confirmed" in notice["text"]
    )
    fixture.store.finish_notice(notice, True, future)
    fixture.store.expire(future)
    assert fixture.store.claim_notice(future) is None
    with pytest.raises(ValueError):
        fixture.store.resume(a["id"], "workspace_admin", future)


def test_three_unverified_checks_pause_without_claiming_no_match(fixture):
    now = utcnow()
    a = create(fixture, now=now)
    for index in range(3):
        now += timedelta(seconds=20)
        job, token = fixture.store.claim(4, now)
        assert fixture.store.finish(a["id"], token, Observation("unknown"), now)
    job = fixture.store.get(a["id"])
    assert job["state"] == "blocked" and job["checks"] == 3
    notice = fixture.store.claim_notice(now)
    assert (
        "The last three checks" in notice["text"]
        and "Reason**" in notice["text"] and "What you can do**" in notice["text"]
        and "Tracking is paused" in notice["text"]
        and notice["kind"] == "blocked"
    )
    fixture.store.expire(datetime.fromisoformat(a["expires_at"]) + timedelta(seconds=1))
    fixture.store.finish_notice(notice, True, now)
    assert fixture.store.claim_notice(now) is None


def test_failed_delivery_retries_same_notice_until_deadline_then_stops(fixture):
    now = utcnow()
    a = create(fixture, now=now)
    job, token = fixture.store.claim(4, now)
    fixture.store.finish(a["id"], token, Observation("matched", "Reading 23"), now)
    notice = fixture.store.claim_notice(now)
    fixture.store.finish_notice(notice, False, now)
    assert fixture.store.claim_notice(now) is None
    again = fixture.store.claim_notice(now + timedelta(seconds=16))
    assert again["id"] == notice["id"]
    assert fixture.store.claim_notice(now + timedelta(seconds=61)) is None


def test_delete_during_notification_readiness_drops_the_claimed_alert(fixture):
    now = utcnow()
    job = create(fixture, now=now)
    leased, token = fixture.store.claim(1, now=now)
    assert fixture.store.finish(leased["id"], token, Observation("matched", "Reading 23"), now)
    notice = fixture.store.claim_notice(now)
    sent = []

    def readiness(tracker):
        assert fixture.store.delete(tracker["id"], tracker["workspace_id"])
        return True

    engine = LiveTrackerEngine(fixture.store, registry=fixture.registry, runtime_store=fixture.runtime.store,
        deliver=lambda *args: sent.append(args), ready_to_deliver=readiness)
    engine._send(notice)
    assert fixture.store.get(job["id"]) is None
    assert sent == []


def test_delete_serializes_with_already_started_alert_delivery(fixture):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    now = utcnow()
    store = fixture.store
    job = create(fixture, now=now)
    _, token = store.claim(1, now=now)
    assert store.finish(job["id"], token, Observation("matched", "Reading 23"), now)
    notice = store.claim_notice(now)
    entered = Event()
    release = Event()
    attempted = Event()
    order = []

    def deliver(*args):
        entered.set()
        assert release.wait(2)
        order.append("sent")
        return True

    other_process_store = LiveTrackerStore(store.path)

    def remove():
        attempted.set()
        deleted = other_process_store.delete(job["id"], job["workspace_id"])
        order.append("deleted")
        return deleted

    engine = LiveTrackerEngine(store, registry=fixture.registry, runtime_store=fixture.runtime.store, deliver=deliver)
    with ThreadPoolExecutor(max_workers=2) as workers:
        sending = workers.submit(engine._send, notice)
        assert entered.wait(2)
        try:
            deletion = workers.submit(remove)
            assert attempted.wait(2)
            with pytest.raises(TimeoutError):
                deletion.result(timeout=0.05)
        finally:
            release.set()
        sending.result(timeout=2)
        assert deletion.result(timeout=2)["id"] == job["id"]

    assert order == ["sent", "deleted"]
    assert store.get(job["id"]) is None


def test_engine_reuses_read_plan_without_agent_or_model_calls(fixture, monkeypatch):
    import time

    f = fixture
    now = utcnow()
    a = create(f, now=now, matcher=matcher("equals", 99))

    class Model:
        def create(self, **kw):
            time.sleep(0.4)
            pytest.fail("Structured live polling must never call the model")

    engine = LiveTrackerEngine(
        f.store,
        registry=f.registry,
        runtime_store=f.runtime.store,
        deliver=lambda *a: True,
        model_client=Model(),
    )
    elapsed = []
    for index in range(4):
        now += timedelta(seconds=6)
        monkeypatch.setattr("nullion.live_tracking.utcnow", lambda: now)
        job, token = f.store.claim(4, now)
        start = time.perf_counter()
        engine.check_once(job, token)
        elapsed.append(time.perf_counter() - start)
    assert len(f.readings) == 4 and f.store.get(a["id"])["checks"] == 4
    assert all(inv.flow_context["flow_kind"] == "live_tracker" for inv in f.readings)
    assert sum(elapsed) / len(elapsed) < 0.2 and max(elapsed) < 0.35, elapsed


@pytest.mark.parametrize(
    "payload",
    [
        {
            "status": "matched",
            "summary": "Wrong",
            "evidence": [{"step": 0, "pointer": "/missing", "value": 23}],
        },
        {
            "status": "matched",
            "summary": "Wrong",
            "evidence": [{"step": 0, "pointer": "/reading", "value": 99}],
        },
        {"status": "matched", "summary": "Wrong", "evidence": []},
    ],
)
def test_semantic_match_requires_exact_current_tool_evidence(payload):
    model = SimpleNamespace(
        create=lambda **kw: {"content": [{"type": "text", "text": json.dumps(payload)}]}
    )
    assert (
        evaluate_semantic(
            {"kind": "semantic", "instruction": "Watch the requested condition"},
            [{"reading": 23}],
            model,
        ).status
        == "unknown"
    )


def test_tracking_scope_choices_are_typed_and_do_not_expand_read_discovery(fixture):
    from nullion.live_tracking_tools import register_live_tracker_tools
    from nullion.turn_context_policy import (
        ScopedTurnToolRegistry,
        TurnToolEvidence,
        TurnToolScopeDecision,
    )

    register_live_tracker_tools(fixture.registry)
    fixture.registry.register(
        ToolSpec(
            "create_cron",
            "Recurring work",
            ToolRiskLevel.LOW,
            ToolSideEffectClass.WRITE,
            False,
            2,
        ),
        lambda inv: None,
    )
    scoped = ScopedTurnToolRegistry(fixture.registry, evidence=TurnToolEvidence())
    _, read_scope = scoped.apply_scope_request(
        ToolInvocation(
            "read",
            "request_tool_scope",
            "web:alpha",
            {"capabilities": ["live_tracking"]},
        )
    )
    assert read_scope.can_invoke_tool("list_live_trackers")
    assert not read_scope.can_invoke_tool("stop_live_tracker")
    _, live = scoped.apply_scope_request(
        ToolInvocation(
            "live",
            "request_tool_scope",
            "web:alpha",
            {
                "capabilities": ["live_tracking"],
                "tool_names": ["create_live_tracker"],
                "tracking_mode": "live",
            },
        )
    )
    assert live.can_invoke_tool("create_live_tracker") and not live.can_invoke_tool(
        "create_cron"
    )
    _, clarify = scoped.apply_scope_request(
        ToolInvocation(
            "clarify",
            "request_tool_scope",
            "web:alpha",
            {"capabilities": ["live_tracking"], "tracking_mode": "clarify"},
        )
    )
    assert not clarify.can_invoke_tool(
        "create_live_tracker"
    ) and not clarify.can_invoke_tool("create_cron")


def test_delivery_expiry_visible_and_pruning_preserves_active(fixture):
    now = utcnow()
    a = create(fixture, now=now)
    job, token = fixture.store.claim(4, now)
    fixture.store.finish(a["id"], token, Observation("matched", "Reading 23"), now)
    assert fixture.store.claim_notice(now + timedelta(seconds=61)) is None
    assert fixture.store.get(a["id"])["notification_status"] == "undelivered"
    fixture.store.prune(now + timedelta(days=8))
    assert fixture.store.get(a["id"]) is None
    current = create(fixture, request_key="new")
    assert (
        fixture.store.list("workspace_admin", query="SENSOR")[0]["id"] == current["id"]
    )
    assert fixture.store.list("workspace_admin", query="not present") == []


@pytest.mark.parametrize("capacity", [0, 17, True, "2", None])
def test_invalid_parallel_settings(fixture, capacity):
    with pytest.raises(ValueError):
        fixture.store.set_capacity(capacity)


def test_released_or_expired_claim_is_recoverable(fixture):
    now = utcnow()
    a = create(fixture, now=now, expires_at=now + timedelta(seconds=300))
    job, token = fixture.store.claim(1, now)
    fixture.store.release_claim(a["id"], "wrong")
    assert fixture.store.claim(1, now) is None
    fixture.store.release_claim(a["id"], token)
    job, new = fixture.store.claim(1, now)
    assert new != token
    restarted = LiveTrackerStore(fixture.store.path)
    assert restarted.claim(1, now + timedelta(seconds=121))
    assert not fixture.store.finish(a["id"], new, Observation("matched", "Stale"), now)


def test_thread_start_failure_releases_capacity(fixture, monkeypatch):
    a = create(fixture)
    engine = LiveTrackerEngine(
        fixture.store,
        registry=fixture.registry,
        runtime_store=fixture.runtime.store,
        deliver=lambda *a: True,
    )
    monkeypatch.setattr(
        "threading.Thread.start",
        lambda self: (_ for _ in ()).throw(RuntimeError("No worker")),
    )
    engine.tick()
    assert engine._running == {} and fixture.store.claim(1) is not None


def test_required_action_receipt_is_presented_without_extra_model_call():
    from nullion.response_sanitizer import sanitize_user_visible_reply
    from nullion.tools import _action_receipt

    receipt = _action_receipt(
        action="created",
        object_type="observation",
        object_id="a",
        object_name="Sensor",
        summary="Sensor watch is active, checking every 15 seconds for 1 hour.",
        delivery_required=True,
    )
    result = ToolResult(
        "x", "observation_start", "completed", {"action_receipt": receipt}
    )
    for draft in ["Processed.", "完了しました。", "Listo."]:
        actual = sanitize_user_visible_reply(
            user_message="Observe this", reply=draft, tool_results=[result]
        )
        assert receipt["summary"] in actual
    browser = ToolResult(
        "browser", "browser_navigate", "completed", {"url": "https://example.com"}
    )
    assert receipt["summary"] in sanitize_user_visible_reply(
        user_message="Observe", reply="Done.", tool_results=[browser, result]
    )
    from nullion.response_sanitizer import _required_action_receipt_reply

    assert (
        _required_action_receipt_reply(
            "Could not stop.",
            [result, ToolResult("stop", "observation_stop", "failed", {})],
        )
        is None
    )


def test_source_access_pauses_and_resume_keeps_original_deadline(fixture):
    a = create(fixture)
    job, token = fixture.store.claim(4)
    fixture.store.finish(a["id"], token, Observation("source_access"))
    notice = fixture.store.claim_notice()
    assert "needs your approval" in notice["text"]
    resumed = fixture.store.resume(a["id"], "workspace_admin")
    assert resumed["expires_at"] == a[
        "expires_at"
    ] and not fixture.store.notice_is_current(notice)


def test_oversize_semantic_observation_does_not_call_model():
    model = SimpleNamespace(
        create=lambda **kw: pytest.fail("Do not truncate evidence JSON")
    )
    assert (
        evaluate_semantic(
            {"kind": "semantic", "instruction": "Observe"},
            [{"body": "x" * 60000}],
            model,
        ).status
        == "unknown"
    )


def test_prepared_condition_must_bind_to_exact_source_and_output_shape():
    from nullion.live_tracking import validate_prepared_observations

    plan = [{"tool_name": "sensor_read", "arguments": {"target": "birch"}}]
    signature = json.dumps(plan[0], ensure_ascii=False, sort_keys=True)
    observations = {signature: {"reading": 23}}
    validate_prepared_observations(plan, matcher(), observations)
    wrong = matcher()
    wrong["conditions"][0]["pointer"] = "/output/reading"
    with pytest.raises(ValueError, match="pointer"):
        validate_prepared_observations(plan, wrong, observations)
    with pytest.raises(ValueError, match="exact probe"):
        validate_prepared_observations(plan, matcher(), {})


@pytest.mark.parametrize("timeout", [0, -1, 31, float("nan")])
def test_unbounded_or_slow_sources_cannot_be_live_probes(fixture, timeout):
    fixture.registry.register(
        ToolSpec(
            "unbounded",
            "Source",
            ToolRiskLevel.LOW,
            ToolSideEffectClass.READ,
            False,
            timeout,
        ),
        lambda inv: None,
    )
    with pytest.raises(ValueError):
        validate_plan(
            [{"tool_name": "unbounded", "arguments": {}}], matcher(), fixture.registry
        )


def test_explicit_live_plan_replaces_prior_recurring_scope(fixture):
    from nullion.live_tracking_tools import register_live_tracker_tools
    from nullion.turn_context_policy import (
        ScopedTurnToolRegistry,
        TurnToolScopeDecision,
        TurnToolEvidence,
    )

    register_live_tracker_tools(fixture.registry)
    scoped = ScopedTurnToolRegistry(
        fixture.registry,
        evidence=TurnToolEvidence(context_linked=True),
        tool_scope_decision=TurnToolScopeDecision(
            scheduler_action="mutate",
            scheduler_effect_actions=("mutate",),
            requested_tool_names=("create_cron",),
            required_tool_names=("create_cron",),
            valid=True,
        ),
    )
    _, live = scoped.apply_scope_request(
        ToolInvocation(
            "switch",
            "request_tool_scope",
            "web:alpha",
            {
                "capabilities": ["live_tracking"],
                "tracking_mode": "live",
                "tool_names": ["create_live_tracker", "sensor_read"],
            },
        )
    )
    assert live.can_invoke_tool("create_live_tracker") and live.can_invoke_tool(
        "sensor_read"
    )
    assert live.turn_tool_scope_decision.scheduler_action == "none"
    assert "create_cron" not in live.turn_tool_scope_decision.required_tool_names


def test_distinct_named_trackers_in_one_structured_request_do_not_collapse(fixture):
    from nullion.live_tracking_tools import register_live_tracker_tools

    register_live_tracker_tools(fixture.registry)
    fixture.registry.live_tracker_store_path = fixture.store.path
    args = {
        "name": "Birch",
        "duration_seconds": 90,
        "interval_seconds": 5,
        "probe": [{"tool_name": "sensor_read", "arguments": {}}],
        "matcher": matcher(),
    }
    first = fixture.registry.invoke(
        ToolInvocation(
            "one", "create_live_tracker", "web:alpha", args, capsule_id="request-one"
        )
    )
    second = fixture.registry.invoke(
        ToolInvocation(
            "two",
            "create_live_tracker",
            "web:alpha",
            {**args, "name": "Willow"},
            capsule_id="request-one",
        )
    )
    retry = fixture.registry.invoke(
        ToolInvocation(
            "retry", "create_live_tracker", "web:alpha", args, capsule_id="request-one"
        )
    )
    assert first.status == second.status == retry.status == "completed"
    assert first.output["id"] == retry.output["id"] != second.output["id"]
    assert len(fixture.store.list("workspace_admin")) == 2


def test_live_probe_resolves_current_runtime_after_chat_refresh(fixture):
    from nullion.runtime_store import RuntimeStore

    f = fixture
    a = create(f)
    old = f.runtime.store
    engine = LiveTrackerEngine(
        f.store,
        registry=f.registry,
        runtime_store=lambda: f.runtime.store,
        deliver=lambda *a: True,
    )
    f.runtime.store = RuntimeStore()
    job, token = f.store.claim(4)
    engine.check_once(job, token)
    assert f.store.get(a["id"])["state"] == "matched"
    assert any(
        e.event_type == "tool.invocation.completed"
        for e in f.runtime.store.list_events()
    )
    assert not any(
        e.event_type == "tool.invocation.completed" for e in old.list_events()
    )


@pytest.mark.parametrize(
    "field,value", [("duration_seconds", 0), ("interval_seconds", MAX_INTERVAL + 1)]
)
def test_unsupported_live_options_ask_numbered_questions_without_starting(
    fixture, field, value
):
    from nullion.live_tracking_tools import register_live_tracker_tools

    register_live_tracker_tools(fixture.registry)
    fixture.registry.live_tracker_store_path = fixture.store.path
    args = {
        "name": "Birch",
        "duration_seconds": 90,
        "interval_seconds": 5,
        "probe": [{"tool_name": "sensor_read", "arguments": {}}],
        "matcher": matcher(),
        field: value,
    }
    result = fixture.registry.invoke(
        ToolInvocation("invalid", "create_live_tracker", "web:alpha", args)
    )
    assert (
        result.status == "failed"
        and result.output["reason"] == "live_tracking_needs_details"
    )
    assert (
        "1." in result.output["clarification"]
        and "2." in result.output["clarification"]
    )
    assert fixture.store.list("workspace_admin") == []


def test_crashed_worker_is_reclaimed_quickly_and_heartbeat_keeps_slow_reads_owned(
    fixture,
):
    from nullion.live_tracking import LEASE_SECONDS

    assert LEASE_SECONDS <= 15
    now = utcnow()
    a = create(fixture, now=now)
    job, token = fixture.store.claim(1, now)
    assert fixture.store.renew(a["id"], token, now + timedelta(seconds=10))
    assert fixture.store.claim(1, now + timedelta(seconds=16)) is None
    reclaimed = fixture.store.claim(1, now + timedelta(seconds=26))
    assert reclaimed and reclaimed[1] != token
    assert not fixture.store.finish(
        a["id"],
        token,
        Observation("matched", "Late old worker"),
        now + timedelta(seconds=26),
    )


def test_worker_start_is_idempotent_and_stop_can_be_followed_by_restart(fixture):
    engine = LiveTrackerEngine(
        fixture.store,
        registry=fixture.registry,
        runtime_store=fixture.runtime.store,
        deliver=lambda *a: True,
    )
    engine.start()
    first = engine._thread
    engine.start()
    assert engine._thread is first
    engine.stop()
    assert not first.is_alive()
    try:
        engine.start()
        assert engine._thread is not first and engine._thread.is_alive()
    finally:
        engine.stop()


def test_observation_plan_never_repeats_artifact_producers_disguised_as_reads(fixture):
    fixture.registry.register(
        ToolSpec(
            "capture_read",
            "Image capture",
            ToolRiskLevel.LOW,
            ToolSideEffectClass.READ,
            False,
            2,
            source_artifact_extensions=(".png",),
        ),
        lambda inv: None,
    )
    with pytest.raises(ValueError):
        validate_plan(
            [{"tool_name": "capture_read", "arguments": {}}],
            matcher(),
            fixture.registry,
        )


def test_all_required_receipts_are_visible_and_newer_state_supersedes_creation():
    from nullion.tools import _action_receipt
    from nullion.response_sanitizer import _required_action_receipt_reply

    def result(ident, name, summary, required=True):
        return ToolResult(
            ident,
            "action",
            "completed",
            {
                "action_receipt": _action_receipt(
                    action="updated",
                    object_type="observation",
                    object_id=ident,
                    object_name=name,
                    summary=summary,
                    delivery_required=required,
                )
            },
        )

    first = result("a", "Birch", "Birch is active.")
    second = result("b", "Willow", "Willow is active.")
    assert (
        _required_action_receipt_reply("完了しました。", [first, second])
        == "完了しました。\n\nBirch is active.\n\nWillow is active."
    )
    stopped = result("a", "Birch", "Birch is stopped.")
    assert (
        _required_action_receipt_reply("Done.", [first, second, stopped])
        == "Done.\n\nWillow is active.\n\nBirch is stopped."
    )
    other = result("c", "Report", "Report saved.", False)
    rendered = _required_action_receipt_reply("The report is attached.", [first, other])
    assert "The report is attached." in rendered and "Birch is active." in rendered


def test_tracker_reuses_verified_session_context_without_exposing_it(fixture):
    from nullion.live_tracking_tools import register_live_tracker_tools

    f = fixture
    register_live_tracker_tools(f.registry)
    f.registry.live_tracker_store_path = f.store.path
    source = f.registry.get_spec("sensor_read")
    source.input_schema = {"type": "object", "properties": {"session_id": {"type": "string"}}}
    probe = [{"tool_name": "sensor_read", "arguments": {}}]
    context = {
        "conversation_id": "web:alpha",
        "browser_session_scope": "setup-turn",
        "browser_session_owner": "conversation:web:alpha",
        "prepared_observations": {
            json.dumps(probe[0], sort_keys=True): {"reading": 23, "session_id": "physical-tab-a"}
        },
    }
    result = f.registry.invoke(ToolInvocation("create", "create_live_tracker", "web:alpha", {
        "name": "状態", "duration_seconds": 90, "probe": probe, "matcher": matcher("greater_than", 99),
        "probe_contexts": [{"browser_session_id": "untrusted-tab"}],
    }, capsule_id="setup-capsule", flow_context=context))
    assert result.status == "completed", result
    job = f.store.get(result.output["id"])
    engine = LiveTrackerEngine(f.store, registry=f.registry, runtime_store=f.runtime.store, deliver=lambda *a: True)
    for _ in range(2):
        claimed = f.store.claim(1)
        if claimed is None:
            with f.store.connection() as db:
                db.execute("UPDATE live_trackers SET next_check_at='' WHERE id=?", (job["id"],))
            claimed = f.store.claim(1)
        engine.check_once(*claimed)
    assert len(f.readings) == 2
    assert all(i.flow_context["browser_session_id"] == "physical-tab-a" for i in f.readings)
    assert all(i.flow_context["browser_session_scope"] == "setup-turn" for i in f.readings)
    assert "physical-tab-a" not in json.dumps(public_tracker(job))


@pytest.mark.parametrize("option,seconds", [(1,3600),(2,7200),(3,14400),(4,0)])
def test_expiry_choices_are_bounded_atomic_and_repeatable(fixture, option, seconds):
    now = utcnow()
    a = create(fixture, now=now)
    end = now + timedelta(seconds=91)
    fixture.store.expire(end)
    expired = fixture.store.get(a["id"])
    offer = expired["extension_offer_id"]
    notice = fixture.store.claim_notice(end)
    assert all(f"{n}." in notice["text"] for n in (1,2,3,4))
    fixture.store.finish_notice(notice, True, end)
    job, changed = fixture.store.choose_extension(offer, option, "workspace_admin", "web:alpha", end)
    assert changed
    assert job["state"] == ("active" if seconds else "stopped")
    assert job["probe"] == a["probe"] and job["matcher"] == a["matcher"]
    assert job["interval_seconds"] == a["interval_seconds"]
    if seconds:
        assert datetime.fromisoformat(job["expires_at"]) == end + timedelta(seconds=seconds)
        assert fixture.store.claim(1, end) is not None, "SQL deadline must update with payload"
    again, changed = fixture.store.choose_extension(offer, option, "workspace_admin", "web:alpha", end + timedelta(seconds=1))
    assert not changed and again["expires_at"] == job["expires_at"]
    if seconds:
        fixture.store.expire(end + timedelta(seconds=seconds + 1))
        second = fixture.store.claim_notice(end + timedelta(seconds=seconds + 1))
        assert second and second["id"] != notice["id"] and second["kind"] == "expired"


def test_expiry_choices_enforce_chat_workspace_age_and_cancellation(fixture):
    now = utcnow()
    a = create(fixture, now=now)
    end = now + timedelta(seconds=91)
    fixture.store.expire(end)
    offer = fixture.store.get(a["id"])["extension_offer_id"]
    for workspace, chat in [("workspace_other", "web:alpha"),("workspace_admin", "web:other")]:
        with pytest.raises(ValueError):
            fixture.store.choose_extension(offer, 1, workspace, chat, end)
    with pytest.raises(ValueError, match="expired"):
        fixture.store.choose_extension(offer, 1, "workspace_admin", "web:alpha", end + timedelta(hours=25))
    fixture.store.stop(a["id"], "workspace_admin")
    with pytest.raises(ValueError, match="no longer current"):
        fixture.store.choose_extension(offer, 1, "workspace_admin", "web:alpha", end)


def test_blocked_tracker_also_notifies_at_expiry(fixture):
    now = utcnow()
    a = create(fixture, now=now)
    for i in range(3):
        job, token = fixture.store.claim(1, now + timedelta(seconds=i*12))
        fixture.store.finish(a["id"], token, Observation("unknown"), now + timedelta(seconds=i*12))
    fixture.store.expire(now + timedelta(seconds=91))
    with fixture.store.connection() as db:
        notices = [dict(row) for row in db.execute("SELECT * FROM live_tracker_notifications WHERE kind='expired'")]
    assert len(notices) == 1 and "paused" in notices[0]["text"]


def test_extension_concurrent_replies_only_add_one_window(fixture):
    from concurrent.futures import ThreadPoolExecutor
    now=utcnow()
    job=create(fixture,now=now)
    end=now+timedelta(seconds=91)
    fixture.store.expire(end)
    ident=fixture.store.get(job["id"])["extension_offer_id"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=list(pool.map(lambda _: fixture.store.choose_extension(ident,2,"workspace_admin","web:alpha",end), range(2)))
    assert sum(changed for _,changed in results)==1
    assert {j["expires_at"] for j,_ in results}=={(end+timedelta(hours=2)).isoformat()}


def test_setup_ack_is_durable_and_generation_bound(fixture):
    now=utcnow()
    job=create(fixture,now=now,require_start_receipt=True)
    assert fixture.store.confirm_start_receipt(job["id"],job["expires_at"])
    assert not LiveTrackerStore(fixture.store.path).get(job["id"])["require_start_receipt"]
    end=now+timedelta(seconds=91)
    fixture.store.expire(end)
    ident=fixture.store.get(job["id"])["extension_offer_id"]
    extended,_=fixture.store.choose_extension(ident,1,"workspace_admin","web:alpha",end)
    assert extended["require_start_receipt"]
    assert not fixture.store.confirm_start_receipt(job["id"],job["expires_at"])
    assert fixture.store.confirm_start_receipt(job["id"],extended["expires_at"])


def test_storage_busy_detects_sqlite_codes_not_error_prose(tmp_path):
    import sqlite3
    from nullion.live_tracking_choices import is_storage_busy
    path=tmp_path/"busy.db"
    first=sqlite3.connect(path)
    first.execute("CREATE TABLE value (n INTEGER)")
    first.execute("BEGIN IMMEDIATE")
    second=sqlite3.connect(path,timeout=0)
    try:
        with pytest.raises(sqlite3.OperationalError) as captured:
            second.execute("BEGIN IMMEDIATE")
        assert is_storage_busy(captured.value)
        assert not is_storage_busy(sqlite3.OperationalError("database is locked"))
        assert not is_storage_busy(ValueError("database is locked"))
    finally:
        first.rollback();first.close();second.close()


@pytest.mark.parametrize('condition', ['Watch the board', 'تابع اللوحة', 'ボードを確認', 'Vigila el tablero'])
def test_all_admitted_observations_fit_semantic_packet_without_truncation(condition):
    from nullion.live_tracking import MAX_PROBE_OUTPUT_CHARS, validate_prepared_observations
    outputs = [{'body': 'a' * (MAX_PROBE_OUTPUT_CHARS - 20)} for _ in range(3)]
    plan = [{'tool_name': f'read_{i}', 'arguments': {}} for i in range(3)]
    prepared = {json.dumps(step, ensure_ascii=False, sort_keys=True): out for step, out in zip(plan, outputs)}
    match = {'kind': 'semantic', 'instruction': condition}
    validate_prepared_observations(plan, match, prepared)
    calls = []
    def decide(**kw):
        packet = json.loads(kw['messages'][0]['content'][0]['text'])
        assert packet['observations'] == outputs
        calls.append(kw)
        return {'content': [{'type': 'text', 'text': '{"status":"no_match"}'}]}
    assert evaluate_semantic(match, outputs, SimpleNamespace(create=decide)).status == 'no_match'
    assert len(calls) == 1


def test_setup_rejects_over_budget_source_before_creating_a_tracker():
    from nullion.live_tracking import validate_prepared_observations
    plan = [{'tool_name': 'read', 'arguments': {}}]
    prepared = {json.dumps(plan[0], sort_keys=True): {'body': 'x' * 18000}}
    with pytest.raises(ValueError, match='too large'):
        validate_prepared_observations(plan, {'kind': 'semantic', 'instruction': '観測'}, prepared)


@pytest.mark.parametrize('payload,reason', [
    ({'status':'unknown','reason':'missing_data'}, 'missing_data'),
    ({'status':'unknown','reason':'stale_data'}, 'stale_data'),
    ({'status':'unknown','reason':'ambiguous_data'}, 'ambiguous_data'),
    ({'status':'unknown','reason':'UNTRUSTED SECRET'}, 'condition_unknown'),
    ({'status':'wrong'}, 'evaluation_invalid'),
    ({'status':'matched', 'evidence':[]}, 'evidence_invalid'),
])
def test_evaluator_preserves_typed_cause_without_echoing_provider_prose(payload, reason):
    out = evaluate_semantic({'kind':'semantic','instruction':'観測'}, [{'value':1}],
        SimpleNamespace(create=lambda **kw: {'content':[{'type':'text','text':json.dumps(payload)}]}))
    assert out.status == 'unknown' and out.reason == reason
    from nullion.live_tracking import observation_problem
    problem = observation_problem(out)
    assert problem['message'] and problem['remedy']
    assert 'UNTRUSTED' not in json.dumps(problem)


def test_evaluator_timeout_has_a_specific_repair_message():
    from nullion.model_clients import ModelClientTimeoutError
    def timeout(**kw):
        raise ModelClientTimeoutError('not public')
    out = evaluate_semantic({'kind':'semantic','instruction':'観測'}, [{}], SimpleNamespace(create=timeout))
    assert out.reason == 'evaluation_timeout'


def test_pause_notice_explains_size_limit_and_survives_delivery_delay(fixture):
    now = utcnow()
    a = create(fixture, now=now, expires_at=now+timedelta(minutes=30))
    for _ in range(3):
        job, token = fixture.store.claim(1, now)
        fixture.store.finish(a['id'], token, Observation('unknown', reason='observation_too_large',
            diagnostics={'observed_chars':21000,'limit_chars':18000,'tool_name':'sensor_read','step':0}), now)
        now = datetime.fromisoformat(fixture.store.get(a['id'])['next_check_at'])
    job = fixture.store.get(a['id'])
    assert job['state'] == 'blocked' and job['checks'] == 3
    assert public_tracker(job)['last_problem']['code'] == 'observation_too_large'
    notice = fixture.store.claim_notice(now+timedelta(minutes=6))
    assert notice['kind'] == 'blocked'
    assert job['last_problem']['observed_chars'] == 21000 and job['last_problem']['limit_chars'] == 18000
    assert 'more text than one check can read' in notice['text']
    assert 'What you can do**' in notice['text'] and 'smaller part of the page' in notice['text']
    assert fixture.store.claim(1, now+timedelta(minutes=6)) is None
    fixture.store.resume(a['id'], 'workspace_admin', now+timedelta(minutes=6))
    assert fixture.store.get(a['id'])['last_problem'] is None
    assert not fixture.store.notice_is_current(notice, now+timedelta(minutes=6))


def test_retry_backoff_does_not_poll_faster_than_requested(fixture):
    now=utcnow()
    a=create(fixture,now=now,interval_seconds=300,expires_at=now+timedelta(hours=1))
    for _ in range(3):
        job,token=fixture.store.claim(1,now)
        fixture.store.finish(a['id'],token,Observation('unknown'),now)
        due=datetime.fromisoformat(fixture.store.get(a['id'])['next_check_at'])
        assert (due-now).total_seconds() >= 300
        now=due


@pytest.mark.parametrize('kind,pointer,value,status',[
    ('quote','/content','"slot": "B7"','matched'),
    ('quote','/content','"slot": "C9"','unknown'),
    ('quote','/content','   ','unknown'),
    ('quote','/content/slot','B7','unknown'),
    ('value','/content','B7','unknown'),
    ('unsupported','/content','B7','unknown'),
])
def test_semantic_quotes_are_verified_against_the_original_string(kind,pointer,value,status):
    payload={'status':'matched','summary':'Platform B7 is assigned.',
             'evidence':[{'step':0,'pointer':pointer,'kind':kind,'value':value}]}
    out=evaluate_semantic({'kind':'semantic','instruction':'確認'},
        [{'content':json.dumps({'slot':'B7','details':'x'*14000})}],
        SimpleNamespace(create=lambda **kw:{'content':[{'type':'text','text':json.dumps(payload)}]}))
    assert out.status==status


def test_browser_transport_failure_metadata_survives_through_tracker_pause(fixture):
    from urllib.error import URLError
    from nullion.plugins.browser_plugin.browser_tools import _browser_failure_output
    failure=_browser_failure_output(URLError(ConnectionRefusedError(61,'not public')))
    assert failure=={'failure_reason':'browser_connection_unavailable'}
    assert _browser_failure_output(TimeoutError())=={'failure_reason':'source_timeout','failure_scope':'invocation'}
    assert _browser_failure_output(RuntimeError('Connection refused'))=={'failure_reason':'source_error'}
    f=fixture
    f.registry._handlers['sensor_read']=lambda inv: ToolResult(inv.invocation_id,inv.tool_name,'failed',failure,'private raw endpoint')
    a=create(f)
    engine=LiveTrackerEngine(f.store,registry=f.registry,runtime_store=f.runtime.store,deliver=lambda *args:True)
    now=utcnow()
    for _ in range(3):
        job,token=f.store.claim(1,now)
        outcome=engine._observe({'job':job})['outcome']
        f.store.finish(a['id'],token,outcome,now)
        now=datetime.fromisoformat(f.store.get(a['id'])['next_check_at'])
    notice=f.store.claim_notice(now)
    assert 'browser could not be reached' in notice['text'] and 'reconnect the browser' in notice['text']
    assert 'private raw endpoint' not in notice['text'] and 'not public' not in notice['text']


def test_identical_live_notice_copy_keeps_distinct_durable_delivery_ids(tmp_path):
    from nullion.chat_store import ChatStore
    store=ChatStore(tmp_path/'chat.db',key_path=tmp_path/'chat.key')
    for ident in ['one:expired','two:expired','two:expired']:
        store.save_message('web:notice-test','bot','観測期間が終了しました',metadata={
            'source':'live_tracker','live_notice_id':ident,'live_tracker_extension_choice':ident+':extension'})
    rows=store.load_messages('web:notice-test')
    assert [r['metadata']['live_notice_id'] for r in rows]==['one:expired','two:expired']


def test_semantic_evaluator_profiles_without_mutating_chat_client():
    from dataclasses import dataclass
    from nullion.live_tracking import EVALUATION_TIMEOUT_SECONDS, EVALUATION_MAX_TOKENS
    calls = []
    @dataclass
    class Model:
        reasoning_effort: str = 'high'
        model: str = 'only-configured-model'
        def create(self, **kw):
            calls.append((self.reasoning_effort, self.model, kw))
            if self.reasoning_effort == 'high' or kw['max_tokens'] < 1024:
                return {'completion': {'status':'incomplete','reason':'max_output_tokens',
                                      'usage':{'output_tokens':450,'reasoning_tokens':450}}, 'content':[]}
            return {'content':[{'type':'text','text':'{"status":"no_match"}'}]}
    client=Model()
    for _ in range(4):
        out=evaluate_semantic({'kind':'semantic','instruction':'観測'}, [{'slots':[]}],client)
        assert out.status=='no_match'
        assert out.diagnostics['evaluation_elapsed_ms']>=0
    assert client.reasoning_effort=='high'
    assert len(calls)==4
    assert all(effort=='low' and name==client.model and kw['timeout']==EVALUATION_TIMEOUT_SECONDS
               and kw['max_tokens']==EVALUATION_MAX_TOKENS for effort,name,kw in calls)


@pytest.mark.parametrize('status', ['no_match','matched'])
def test_truncated_evaluator_never_accepts_even_valid_partial_json(status):
    response={'content':[{'type':'text','text':json.dumps({'status':status,
              'summary':'Ready', 'evidence':[{'step':0,'pointer':'/slot','value':'B7'}]})}],
              'completion':{'status':'incomplete','reason':'max_output_tokens',
                            'usage':{'output_tokens':2048,'reasoning_tokens':2030}}}
    out=evaluate_semantic({'kind':'semantic','instruction':'確認'}, [{'slot':'B7'}],
                          SimpleNamespace(create=lambda **kw: response))
    assert out.status=='unknown' and out.reason=='evaluation_truncated'
    assert out.diagnostics['reasoning_tokens']==2030
    from nullion.live_tracking import observation_problem
    assert 'was cut off' in observation_problem(out)['message']


def test_evaluator_timings_persist_for_success_and_failure(fixture):
    a=create(fixture)
    job,token=fixture.store.claim(1)
    outcome=Observation('no_match',diagnostics={'evaluation_elapsed_ms':11001,'timeout_seconds':30,'max_tokens':2048})
    fixture.store.finish(a['id'],token,outcome)
    saved=fixture.store.get(a['id'])
    assert saved['last_evaluation']['evaluation_elapsed_ms']==11001
    assert saved['last_evaluation']['status']=='no_match' and saved['last_problem'] is None


def test_engine_reuses_evaluator_authentication_state(fixture):
    from dataclasses import dataclass
    @dataclass
    class Provider:
        reasoning_effort:str='high'
        refresh_generation:int=0
        def create(self, **kw):
            self.refresh_generation+=1
            return {'content':[{'type':'text','text':'{"status":"no_match"}'}]}
    parent=Provider()
    engine=LiveTrackerEngine(fixture.store,registry=fixture.registry,runtime_store=fixture.runtime.store,
                             deliver=lambda *args: True,model_client=parent)
    for _ in range(3):
        assert evaluate_semantic({'kind':'semantic','instruction':'監視'},[{}],engine.model_client).status=='no_match'
    assert engine.model_client.refresh_generation==3
    assert engine.model_client.reasoning_effort=='low'
    assert parent.refresh_generation==0 and parent.reasoning_effort=='high'


@pytest.mark.parametrize('adapter', ['chat','messages'])
def test_other_adapters_preserve_truncation_metadata(adapter):
    from nullion.model_clients import OpenAIChatCompletionsModelClient, AnthropicMessagesModelClient
    if adapter=='messages':
        response=SimpleNamespace(stop_reason='max_tokens',content=[SimpleNamespace(type='text',text='{"status":"no_match"}')])
        output=AnthropicMessagesModelClient._parse_response(response)
    else:
        choice=SimpleNamespace(finish_reason='length',message=SimpleNamespace(content='{"status":"no_match"}',tool_calls=[]))
        transport=SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=lambda **kw: SimpleNamespace(choices=[choice]))))
        client=OpenAIChatCompletionsModelClient(client=transport,model='example')
        output=client.create(messages=[],tools=[])
    assert output['completion']=={'status':'incomplete','reason':'max_output_tokens'}
    out=evaluate_semantic({'kind':'semantic','instruction':'監視'},[{}],SimpleNamespace(create=lambda **kw: output))
    assert out.status=='unknown' and out.reason=='evaluation_truncated'


@pytest.mark.parametrize('kind',['chat','messages'])
def test_evaluator_preserves_clients_without_explicit_reasoning(kind):
    from nullion.model_clients import OpenAIChatCompletionsModelClient, AnthropicMessagesModelClient
    calls=[]
    def create(**kw):
        calls.append(kw)
        assert 'reasoning_effort' not in kw and 'thinking' not in kw
        if kind=='chat':
            return SimpleNamespace(choices=[SimpleNamespace(finish_reason='stop',message=SimpleNamespace(content='{"status":"no_match"}',tool_calls=[]))])
        return SimpleNamespace(stop_reason='end_turn',content=[SimpleNamespace(type='text',text='{"status":"no_match"}')])
    transport=SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=create)),
                              messages=SimpleNamespace(create=create))
    cls=OpenAIChatCompletionsModelClient if kind=='chat' else AnthropicMessagesModelClient
    client=cls(client=transport,model='legacy-model')
    assert evaluate_semantic({'kind':'semantic','instruction':'確認'},[{}],client).status=='no_match'
    assert len(calls)==1 and client.reasoning_effort is None


@pytest.mark.parametrize('scope,complete,truncated,expected', [
    ('section-a', True, True, 'no_match'),
    ('section-a', False, True, 'unknown'),
    ('section-missing', True, False, 'unknown'),
    (None, True, False, 'no_match'),
    (None, True, True, 'unknown'),
    ('omitted', True, False, 'unknown'),
])
def test_collection_negative_requires_verified_complete_scope(scope, complete, truncated, expected):
    output = {'result_kind': 'browser_item_collection', 'coverage': {
        'scope_found': True, 'truncated': truncated,
        'sections': [{'id': 'section-a', 'heading': '進展', 'complete': complete}]},
        'items': [{'title': '既知の記事', 'section_id': 'section-a'}]}
    decision = {'status': 'no_match'}
    if scope != 'omitted': decision['checked_scopes'] = [{'step': 0, 'section_id': scope}]
    class Model:
        def create(self, **kwargs):
            assert 'Section headings apply' in kwargs['system']
            return {'content': [{'type': 'text', 'text': json.dumps(decision)}]}
    result = evaluate_semantic({'instruction': '新しい記事'}, [output], Model())
    assert result.status == expected
    if expected == 'unknown': assert result.reason == 'coverage_incomplete'
    assert result.diagnostics['source_coverage'][0]['coverage']['sections'][0]['heading'] == '進展'


def test_collection_scope_cannot_be_forged_or_borrowed_from_another_step():
    output = {'result_kind': 'browser_item_collection', 'coverage': {
        'scope_found': True, 'truncated': True, 'sections': [
            {'id': 'section-a', 'heading': '進展', 'complete': True}]}}
    from nullion.live_tracking import _negative_scope_is_complete
    for scopes in [None, [], [{'step': True, 'section_id': 'section-a'}],
                   [{'step': 1, 'section_id': 'section-a'}], [{'step': 0}],
                   [{'step': 0, 'section_id': 'invented'}]]:
        assert not _negative_scope_is_complete([output], {'checked_scopes': scopes})


@pytest.mark.parametrize('status,expected', [('unknown','failed'),('no_match','completed')])
def test_semantic_setup_rejects_unusable_prepared_source(fixture,status,expected):
    from nullion.live_tracking_tools import register_live_tracker_tools
    f=fixture
    class Model:
        def create(self, **kwargs):
            return {'content':[{'type':'text','text':json.dumps({'status':status,'reason':'missing_data'})}]}
    register_live_tracker_tools(f.registry)
    register_live_tracker_tools(f.registry,model_client_getter=lambda:Model())
    assert f.registry.get_spec('create_live_tracker').timeout_seconds > 30
    f.registry.live_tracker_store_path=f.store.path
    probe=[{'tool_name':'sensor_read','arguments':{}}]
    context={'conversation_id':'web:alpha','prepared_observations':{
        json.dumps(probe[0],sort_keys=True):{'reading':23}}}
    result=f.registry.invoke(ToolInvocation('prepare','create_live_tracker','web:alpha',{
        'name':'観測','duration_seconds':90,'probe':probe,
        'matcher':{'kind':'semantic','history_mode':'records','instruction':'必要な値を通知'}},flow_context=context))
    assert result.status==expected
    assert len(f.store.list('workspace_admin'))==(1 if status=='no_match' else 0)
    if status=='unknown':
        assert result.output['validation']['code']=='semantic_condition_unresolved'
        assert result.output['validation']['problem']['code']=='missing_data'


@pytest.mark.parametrize('history_mode,truncated,verdict,expected,model_calls', [
    ('records', True, 'matched', 'failed', 0),
    ('snapshot', True, 'no_match', 'failed', 0),
    ('records', False, 'no_match', 'completed', 1),
    (None, True, 'no_match', 'completed', 0),
])
def test_tracker_admission_checks_collection_coverage_before_semantic_evaluation(
    fixture, history_mode, truncated, verdict, expected, model_calls,
):
    from nullion.live_tracking import observation_preparation
    from nullion.live_tracking_tools import register_live_tracker_tools

    f = fixture
    page_url = 'https://example.test/記事/1'
    step = {'tool_name': 'sensor_read', 'arguments': {}}
    output = {
        'result_kind': 'browser_item_collection',
        'items': [{'url': page_url}],
        'coverage': {'scope_found': True, 'candidate_count': 204 if truncated else 1,
                     'returned_count': 1, 'truncated': truncated},
        'source_record_collections': [{'path': ['items'], 'change_identity_fields': ['url']}],
        'observation_readiness': {'verified': True},
    }
    calls = []

    def evaluator():
        calls.append(True)
        answer = json.dumps({'status': verdict, 'summary': '記事',
            'checked_scopes': [{'step': 0, 'section_id': None}],
            'evidence': [{'step': 0, 'pointer': '/items/0/url', 'value': page_url}]})
        return SimpleNamespace(create=lambda **_: {'content': [{'type': 'text', 'text': answer}]})

    register_live_tracker_tools(f.registry, model_client_getter=evaluator)
    f.registry.live_tracker_store_path = f.store.path
    condition = ({'kind': 'semantic', 'history_mode': history_mode, 'instruction': '記事の変更を通知'}
                 if history_mode is not None else {'kind': 'structured', 'summary': '記事',
                    'conditions': [{'step': 0, 'pointer': '/items/0/url', 'op': 'equals', 'value': page_url}]})
    signature = json.dumps(step, sort_keys=True)
    context = {'conversation_id': 'web:coverage', 'prepared_observations': {signature: output},
               'observation_preparations': {signature: observation_preparation(step, output)}}
    result = f.registry.invoke(ToolInvocation('coverage', 'create_live_tracker', 'web:coverage', {
        'name': '記事の観測', 'duration_seconds': 90, 'probe': [step], 'matcher': condition,
    }, flow_context=context))

    assert result.status == expected and len(calls) == model_calls
    jobs = f.store.list('workspace_admin')
    if expected == 'failed':
        assert jobs == [] and result.output['ready_prepared_probes'] == []
        assert result.output['validation'] == {'code': 'incomplete_observation', 'coverage_gaps': [
            {'step': 0, 'truncated': True, 'returned_count': 1, 'candidate_count': 204},
        ]}
    else:
        job, = jobs
        assert job['probe'] == [step]
        assert job['observation_baseline_set'] is (history_mode == 'records')


@pytest.mark.parametrize('mode', ['records', 'snapshot', 'current'])
@pytest.mark.parametrize('batched', [False, True])
def test_document_tracking_requires_an_observation_history_mode(mode, batched):
    from nullion.live_tracking import LiveTrackerPlanError, validate_prepared_observations

    url = 'https://example.test/結果'
    step = {'tool_name': 'browser_read_pages' if batched else 'browser_extract_text', 'arguments': {}}
    if batched:
        output = {'result_kind': 'browser_page_collection',
                  'pages': [{'status': 'completed', 'page_url': url}],
                  'documents': [{'url': url, 'text': '合計 10', 'captured_at': 100.0,
                                 'atomic_text_capture': True, 'truncated': False}]}
    else:
        output = {'result_kind': 'browser_rendered_text', 'page_url': url, 'text': '合計 10', 'length': 5}
    prepared = {json.dumps(step, ensure_ascii=False, sort_keys=True, default=str): output}
    matcher = {'kind': 'semantic', 'history_mode': mode, 'instruction': '変化を知らせて。'}
    if mode == 'records':
        with pytest.raises(LiveTrackerPlanError) as error:
            validate_prepared_observations([step], matcher, prepared)
        assert error.value.validation['code'] == 'document_history_mode_required'
    else:
        validate_prepared_observations([step], matcher, prepared)


@pytest.mark.parametrize('readiness,valid', [('新しい記事', False), ('記事一覧', True)])
def test_tracker_readiness_uses_the_collection_landmark(readiness, valid):
    from nullion.live_tracking import LiveTrackerPlanError, validate_prepared_observations

    step = {'tool_name': 'browser_extract_items', 'arguments': {'ready_text': readiness}}
    output = {'result_kind': 'browser_item_collection',
              'items': [{'title': '新しい記事', 'url': 'https://source.test/item'}],
              'coverage': {'scope_found': True, 'truncated': False}, 'observation_readiness': {'verified': True}}
    prepared = {json.dumps(step, ensure_ascii=False, sort_keys=True): output}
    matcher = {'kind': 'semantic', 'instruction': '新着を通知する', 'history_mode': 'records'}
    if valid:
        validate_prepared_observations([step], matcher, prepared)
    else:
        with pytest.raises(LiveTrackerPlanError) as error:
            validate_prepared_observations([step], matcher, prepared)
        assert error.value.validation['code'] == 'record_dependent_readiness'

def test_restart_saved_setup_is_bounded_scoped_atomic_and_idempotent(fixture):
    f = fixture
    now = utcnow()
    job = create(f, now=now)
    end = datetime.fromisoformat(job['expires_at'])
    f.store.expire(end)
    before = f.store.get(job['id'])
    with pytest.raises(ValueError, match='original chat'):
        f.store.restart(job['id'], 'workspace_admin', 'web:other', 60, 'restart-a', now=end)
    for invalid in [None, True, 0, 10**100]:
        with pytest.raises(ValueError):
            f.store.restart(job['id'], 'workspace_admin', 'web:alpha', invalid, 'restart-a', now=end)
    restarted = f.store.restart(job['id'], 'workspace_admin', 'web:alpha', 60, 'restart-a', now=end)
    assert restarted['id'] == before['id'] and restarted['state'] == 'active'
    assert restarted['probe'] == before['probe'] and restarted['matcher'] == before['matcher']
    assert restarted['checks'] == before['checks'] and restarted['extension_count'] == 1
    assert f.store.extension_choice_committed(restarted)
    again = f.store.restart(job['id'], 'workspace_admin', 'web:alpha', 60, 'restart-a', now=end+timedelta(seconds=10))
    assert again['expires_at'] == restarted['expires_at'] and again['extension_count'] == 1
    # A later numeric continuation must not be checked against the earlier restart.
    f.store.expire(end+timedelta(seconds=61))
    expired = f.store.get(job['id'])
    extended, changed = f.store.choose_extension(expired['extension_offer_id'], 1, 'workspace_admin', 'web:alpha', now=end+timedelta(seconds=62))
    assert changed and f.store.extension_choice_committed(extended)
    assert 'window_restart_key' not in extended


def test_expiry_delivery_survives_an_offline_service_past_five_minutes(fixture):
    job = create(fixture)
    end = datetime.fromisoformat(job['expires_at'])
    fixture.store.expire(end)
    notice = fixture.store.claim_notice(end+timedelta(minutes=20))
    assert notice and notice['kind'] == 'expired'
    assert '1. Continue' in notice['text']
    fixture.store.finish_notice(notice, False, end+timedelta(minutes=20))
    retry = fixture.store.claim_notice(end+timedelta(minutes=21))
    assert retry['id'] == notice['id']
    fixture.store.finish_notice(retry, True, end+timedelta(minutes=21))
    assert fixture.store.claim_notice(end+timedelta(minutes=22)) is None
    assert fixture.store.get(job['id'])['notification_status'] == 'sent'


def test_expired_resume_returns_actionable_menu_instead_of_invalid_plan(fixture):
    from nullion.live_tracking_tools import register_live_tracker_tools, pending_tracking_clarification
    f = fixture
    register_live_tracker_tools(f.registry)
    f.registry.live_tracker_store_path = f.store.path
    past = utcnow()-timedelta(minutes=3)
    job = create(f, now=past)
    f.store.expire()
    result = f.registry.invoke(ToolInvocation('renew','resume_live_tracker','web:alpha',{'id':job['id']}))
    assert result.status == 'failed'
    assert result.output['reason'] == 'live_tracking_needs_details'
    assert result.output['extension_choice_id']
    assert '1. Continue' in pending_tracking_clarification([result])["clarification"]
    success = f.registry.invoke(ToolInvocation('renew2','resume_live_tracker','web:alpha',{'id':job['id'],'duration_seconds':60}))
    assert success.status == 'completed', success
    assert success.output['action_receipt']['action'] == 'extended'
    assert pending_tracking_clarification([result,success]) is None


def test_expired_tracker_without_expiry_alert_can_offer_numbered_renewal(fixture):
    past=utcnow()-timedelta(minutes=3)
    job=create(fixture,now=past,notify_on_expiry=False)
    fixture.store.expire()
    assert fixture.store.claim_notice() is None
    offer=fixture.store.renewal_offer(job['id'],'workspace_admin','web:alpha')
    assert fixture.store.renewal_offer(job['id'],'workspace_admin','web:alpha')['id']==offer['id']
    renewed,changed=fixture.store.choose_extension(offer['id'],2,'workspace_admin','web:alpha')
    assert changed and renewed['state']=='active' and renewed['notify_on_expiry'] is False


@pytest.mark.parametrize('field,value,code',[
    ('step',1,'invalid_observation_step'),('step',True,'invalid_observation_step'),
    ('pointer','text','invalid_observation_pointer'),('op','contains','invalid_comparison_operator'),
])
def test_condition_validation_identifies_the_exact_contract_field(fixture,field,value,code):
    from nullion.live_tracking import LiveTrackerPlanError
    condition=matcher();condition['conditions'][0][field]=value
    with pytest.raises(LiveTrackerPlanError) as caught:
        validate_plan([{'tool_name':'sensor_read','arguments':{}}],condition,fixture.registry)
    assert caught.value.validation['code']==code
    assert caught.value.validation['path']==f'/matcher/conditions/0/{field}'


def test_preparation_admission_reports_oversized_and_uses_unicode_polling_budget():
    from nullion.live_tracking import observation_preparation,MAX_PROBE_OUTPUT_CHARS,validate_prepared_observations,LiveTrackerPlanError
    step={'tool_name':'観測','arguments':{'region':'記事'}}
    key=json.dumps(step,sort_keys=True,ensure_ascii=False)
    output={'text':'観測'*4000}
    assert len(json.dumps(output))>MAX_PROBE_OUTPUT_CHARS
    assert observation_preparation(step,output)['status']=='ready'
    large={'text':'a'*10000,'record':{'text':'a'*10000}}
    receipt=observation_preparation(step,large)
    assert receipt['status']=='needs_narrower_source' and receipt['observed_chars']>receipt['limit_chars']
    with pytest.raises(LiveTrackerPlanError) as caught:
        validate_prepared_observations([step],{'kind':'semantic','instruction':'観測'}, {}, {key:receipt})
    assert caught.value.validation['code']=='observation_too_large'
    assert observation_preparation(step,{'value':float('nan')})['status']=='unsupported_source_output'



def test_article_probe_fits_without_dropping_any_records():
    import json
    from nullion.live_tracking import MAX_PROBE_OUTPUT_CHARS, observation_preparation

    records = [{'title': '記事' + 'a' * 85 + str(index),
                'canonical_url': 'https://example.test/news/category/long-title-' + str(index) + '-' + 'b' * 68,
                'section_heading': '観測されたニュース', 'source_index': index}
               for index in range(63)]
    payload = {'items': records}
    assert len(json.dumps(payload, ensure_ascii=False)) > MAX_PROBE_OUTPUT_CHARS
    receipt = observation_preparation({'tool_name': 'browser_extract_items', 'arguments': {}}, payload)
    assert receipt['status'] == 'ready'
    assert len(payload['items']) == 63


@pytest.mark.parametrize(
    'scope, item_count, total_count, explicit_readiness, expected_status',
    [
        ({'selector': '#記事 a'}, 1, 1, {}, 'ready'),
        ({'section_heading': '最新記事'}, 1, 1, {}, 'ready'),
        ({'selector': '#記事 a'}, 1, 2, {}, 'needs_source_readiness'),
        ({'section_heading': '最新記事'}, 0, 0, {}, 'needs_source_readiness'),
        ({}, 1, 1, {}, 'needs_source_readiness'),
        ({'section_heading': '最新記事'}, 0, 0, {'ready_selector': '#loaded'}, 'ready'),
    ],
)
def test_tracker_item_preparation_uses_verified_scoped_collection_or_landmark(
    scope, item_count, total_count, explicit_readiness, expected_status,
):
    from nullion.live_tracking import observation_preparation
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools

    calls = []
    page_url = 'https://example.test/記事'

    async def run_js(_session_id, script):
        if script == '() => location.href':
            return page_url
        return {
            'url': page_url,
            'items': [{'title': '最新記事', 'canonical_url': f'{page_url}/{i}'} for i in range(item_count)],
            'coverage': {'scope_found': True, 'truncated': item_count < total_count,
                         'candidate_count': total_count, 'returned_count': item_count},
        }

    async def wait_for(_session_id, selector, _url, _text, _timeout):
        calls.append(selector)

    tools = BrowserTools(backend=SimpleNamespace(run_js=run_js, wait_for=wait_for),
                         pool=BrowserSessionPool(), policy=BrowserPolicy())
    arguments = {**scope, **explicit_readiness, 'fields': ['title', 'canonical_url']}
    result = tools.browser_extract_items(ToolInvocation('articles', 'browser_extract_items', 'web:articles', arguments))
    assert result.status == 'completed', result.error
    receipt = observation_preparation({'tool_name': 'browser_extract_items', 'arguments': arguments}, result.output)
    assert receipt['status'] == expected_status
    assert calls == list(explicit_readiness.values())


def test_success_resets_only_matching_browser_precondition_failure_streak():
    from nullion.agent_turn.policy import _reset_repaired_precondition_streaks
    def key(tool,session,**other):return json.dumps({'tool_name':tool,'session_id':session,**other})
    repaired=key('browser_extract_items','one',repair_kind='repair_precondition')
    other=key('browser_extract_items','two',repair_kind='repair_precondition')
    transport=key('browser_extract_items','one',failure_scope='source')
    different=key('browser_extract_text','one',repair_kind='repair_precondition')
    state={repaired:1,other:1,transport:2,different:1,'[]':1}
    result=ToolResult('read','browser_extract_items','completed',{'session_id':'one'})
    assert _reset_repaired_precondition_streaks(state,result)=={k:v for k,v in state.items() if k!=repaired}
    for status,session in [('failed','one'),('completed','three'),('completed',None)]:
        assert _reset_repaired_precondition_streaks(state,ToolResult('read','browser_extract_items',status,{'session_id':session}))==state


def test_semantic_history_uses_declared_identity_and_survives_reordering_edits_and_empty_baseline():
    from nullion.live_tracking import observation_identity_history
    def output(rows):return {'records':rows,'source_record_collections':[{'path':['records'],'change_identity_fields':['識別子']}]}
    first,keys=observation_identity_history([output([{'識別子':'one','headline':'First'}])])
    assert first['available'] and first['records'][0]['status']=='baseline'
    second,more=observation_identity_history([output([{'識別子':'two'},{'識別子':'one','headline':'Edited'}])],keys,True)
    assert [r['status'] for r in second['records']]==['new','seen_before'] and keys[0] in more
    empty,keys=observation_identity_history([output([])])
    assert empty['available'] and empty['records']==[] and keys==()
    after,_=observation_identity_history([output([{'識別子':'first-after-empty'}])],keys,True)
    assert after['records'][0]['status']=='new'
    unavailable,_=observation_identity_history([{'source_record_collections':None}])
    assert not unavailable['available']


@pytest.mark.parametrize('truncated,rows,expected', [
    (False, [{'url': 'https://example.test/記事'}], 1),
    (False, [], 0),
    (True, [{'url': 'https://example.test/記事'}], None),
    (False, [{'title': '識別子がない'}], None),
])
def test_only_a_complete_prepared_collection_seeds_the_records_baseline(truncated, rows, expected):
    from nullion.live_tracking import observation_preparation, prepared_record_identity_keys

    scope = {'selector': '#記事 a', 'visible_link_count': 99, 'sample_text': ['見出し']}
    output = {
        'result_kind': 'browser_item_collection',
        'items': rows,
        'coverage': {'scope_found': True, 'candidate_count': 99 if truncated else len(rows),
                     'returned_count': len(rows), 'truncated': truncated, 'available_scopes': [scope]},
        'source_record_collections': [{'path': ['items'], 'change_identity_fields': ['url']}],
        'observation_readiness': {'verified': True},
    }
    step = {'tool_name': 'browser_extract_items', 'arguments': {'selector': scope['selector']}}
    receipt = observation_preparation(step, output)
    if truncated:
        assert receipt['collection_coverage'] == {
            'truncated': True, 'candidate_count': 99, 'returned_count': 1, 'available_scopes': [scope],
        }
    keys = prepared_record_identity_keys([output])
    assert (None if keys is None else len(keys)) == expected


def test_incomplete_tracker_reply_reports_observed_counts_without_internal_source_details():
    from nullion.response_fulfillment_contract import operation_failure_reply

    result = ToolResult('tracker', 'create_live_tracker', 'failed', {
        'validation_kind': 'live_tracker_invalid_plan', 'executed': False,
        'validation': {'code': 'incomplete_observation', 'coverage_gaps': [
            {'returned_count': 40, 'candidate_count': 204, 'available_scopes': [{'selector': '#内部'}]},
        ]},
    }, error='Private diagnostic')
    reply = operation_failure_reply([result], required_tool_names=['create_live_tracker'])
    assert '40 of 204 records' in reply and 'No new alert was created.' in reply
    assert '#内部' not in reply and 'Private diagnostic' not in reply


def test_projected_canonical_url_match_identity_does_not_change_with_record_order():
    from nullion.live_tracking import _semantic_match_keys
    url='https://example.test/news/article'
    first=_semantic_match_keys([{'step':0,'pointer':'/items/0/title','value':'Original'}],
        [{'result_kind':'browser_item_collection','items':[{'canonical_url':url,'title':'Original'}]}])
    reordered=_semantic_match_keys([{'step':0,'pointer':'/items/1/title','value':'Edited'}],
        [{'result_kind':'browser_item_collection','items':[{'canonical_url':'https://example.test/news/other'},{'canonical_url':url,'title':'Edited'}]}])
    assert first==reordered


@pytest.mark.parametrize('refresh,restart,lose_page,expected', [
    (None, False, False, ['navigate', 'read', 'navigate', 'read']),
    ('missing_saved_policy', False, False, ['navigate', 'read', 'navigate', 'read']),
    ('reuse', False, False, ['navigate', 'read', 'read']),
    ('navigate', False, False, ['navigate', 'read', 'navigate', 'read']),
    ('reuse', True, False, ['navigate', 'read', 'navigate', 'read']),
    ('reuse', False, True, ['navigate', 'read', 'navigate', 'read']),
])
def test_worker_bootstrap_refresh_restart_and_lost_page(fixture, refresh, restart, lose_page, expected):
    """Creator handles are process-local; a new worker has no creator page."""
    from nullion.live_tracking_tools import register_live_tracker_tools
    f = fixture
    calls = []
    worker_pages = {}
    def navigate(inv):
        session = inv.flow_context['browser_session_id']
        calls.append(('navigate', session, inv.arguments['url']))
        worker_pages[session] = len(calls)
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'page': inv.arguments['url']})
    def read(inv):
        session = inv.flow_context['browser_session_id']
        if session not in worker_pages:
            return ToolResult(inv.invocation_id, inv.tool_name, 'failed', {'observation_setup_required': True})
        assert session in worker_pages and session != 'creator-tab'
        calls.append(('read', session, worker_pages[session]))
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'reading': 23})
    f.registry.register(ToolSpec('source_open', 'Open source', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2), navigate)
    f.registry.register(ToolSpec('portable_read', 'Read source', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2,
        observation_setup_tools=('source_open',)), read)
    register_live_tracker_tools(f.registry)
    f.registry.live_tracker_store_path = f.store.path
    step = {'tool_name': 'portable_read', 'arguments': {}}
    prepared = {'reading': 23, 'session_id': 'creator-tab',
        'observation_setup': [{'tool_name': 'source_open', 'arguments': {'url': 'https://example.org/news'}}]}
    result = f.registry.invoke(ToolInvocation('create-portable', 'create_live_tracker', 'web:alpha', {
        'name': '状態', 'duration_seconds': 90, 'interval_seconds': 5, 'probe': [step],
        **({'source_refresh': refresh} if refresh not in {None, 'missing_saved_policy'} else {}),
        'matcher': matcher('greater_than', 99)}, capsule_id='portable', flow_context={
            'conversation_id': 'web:alpha', 'browser_session_id': 'creator-tab',
            'prepared_observations': {json.dumps(step, ensure_ascii=False, sort_keys=True): prepared}}))
    assert result.status == 'completed', result
    job = f.store.get(result.output['id'])
    expected_refresh = refresh if refresh not in {None, 'missing_saved_policy'} else 'navigate'
    assert job['probe_contexts'] == [{'observation_setup': prepared['observation_setup'], 'observation_refresh': expected_refresh}]
    if refresh == 'missing_saved_policy':
        # Older portable recipes may not have stored a refresh policy. A
        # missing value must not silently turn a static source into a live DOM.
        job['probe_contexts'][0].pop('observation_refresh')
        with f.store.connection() as db:
            db.execute('UPDATE live_trackers SET payload=? WHERE id=?', (json.dumps(job), job['id']))
    f.store.confirm_start_receipt(job['id'], job['expires_at'])
    engine = LiveTrackerEngine(f.store, registry=f.registry, runtime_store=f.runtime.store, deliver=lambda *a: True)
    for index in range(2):
        if index and (restart or lose_page):
            worker_pages.clear()
        if index and restart:
            engine = LiveTrackerEngine(f.store, registry=f.registry, runtime_store=f.runtime.store, deliver=lambda *a: True)
        with f.store.connection() as db:
            db.execute("UPDATE live_trackers SET next_check_at='' WHERE id=?", (job['id'],))
        engine.check_once(*f.store.claim(1))
    assert [c[0] for c in calls] == expected
    assert len({c[1] for c in calls}) == 1
    assert f.store.get(job['id'])['checks'] == 2


def test_terminal_tracker_releases_only_its_own_source_resources(fixture):
    f = fixture
    released = []
    f.registry.register_cleanup_hook(lambda scope: released.append(scope))
    job = create(f)
    other = create(f, request_key='unrelated', name='別の観測')
    engine = LiveTrackerEngine(f.store, registry=f.registry, runtime_store=f.runtime.store, deliver=lambda *a: True)
    engine._owned_sources.update((job['id'], other['id']))
    f.store.stop(job['id'], 'workspace_admin')
    engine._release_inactive_sources()
    assert released == ['live-tracker:' + job['id']]
    assert engine._owned_sources == {other['id']}
    engine.stop()
    assert released[-1] == 'live-tracker:' + other['id'] and not engine._owned_sources


def test_portable_reuse_keeps_two_sources_in_distinct_stable_sessions(fixture):
    from nullion.live_tracking_tools import register_live_tracker_tools
    f = fixture
    pages = {'unrelated': 'do-not-touch'}
    opened, read = [], []
    values = {'https://example.org/a': 23, 'https://example.org/b': 37}
    def open_source(inv):
        session = inv.flow_context['browser_session_id']
        pages[session] = inv.arguments['url']
        opened.append((session, inv.arguments['url']))
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {})
    def read_source(inv):
        session = inv.flow_context['browser_session_id']
        url = pages[session]
        read.append((session, url))
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'reading': values[url]})
    f.registry.register(ToolSpec('open_source', 'Open source', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2), open_source)
    f.registry.register(ToolSpec('pair_read', 'Read source', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2,
                                observation_setup_tools=('open_source',)), read_source)
    register_live_tracker_tools(f.registry)
    f.registry.live_tracker_store_path = f.store.path
    probe = [{'tool_name': 'pair_read', 'arguments': {'source': key}} for key in ('a', 'b')]
    prepared = {json.dumps(step, sort_keys=True): {'reading': values['https://example.org/' + key],
                'observation_setup': [{'tool_name': 'open_source', 'arguments': {'url': 'https://example.org/' + key}}]}
                for step, key in zip(probe, ('a', 'b'))}
    result = f.registry.invoke(ToolInvocation('create-pair', 'create_live_tracker', 'web:alpha', {
        'name': '比較', 'duration_seconds': 90, 'interval_seconds': 5, 'source_refresh': 'reuse',
        'probe': probe, 'matcher': matcher('greater_than', 99)}, flow_context={
            'conversation_id': 'web:alpha', 'prepared_observations': prepared}))
    assert result.status == 'completed', result
    job = f.store.get(result.output['id'])
    engine = LiveTrackerEngine(f.store, registry=f.registry, runtime_store=f.runtime.store, deliver=lambda *a: True)
    for _ in range(2):
        observed = engine._observe({'job': job})
        assert [row['reading'] for row in observed['outputs']] == [23, 37], observed
    assert len(opened) == 2 and len({session for session, _ in read}) == 2
    assert [url for _, url in read] == list(values) * 2
    assert pages['unrelated'] == 'do-not-touch'


def test_source_cleanup_db_contention_is_retried_without_aborting(fixture, monkeypatch):
    import sqlite3
    f = fixture
    engine = LiveTrackerEngine(f.store, registry=f.registry, runtime_store=f.runtime.store, deliver=lambda *a: True)
    engine._owned_sources.add('owned-job')
    monkeypatch.setattr(f.store, 'get', lambda ident: (_ for _ in ()).throw(sqlite3.OperationalError('database is locked')))
    engine._release_inactive_sources()
    assert engine._owned_sources == {'owned-job'}


@pytest.mark.parametrize('proposal,usable,repair_saved', [
    ({'scope_preserved': True, 'updates': {'selector': '#new'}}, True, True),
    ({'scope_preserved': True, 'updates': {'selector': '#new'}}, False, False),
    ({'scope_preserved': True, 'updates': {'selector': '#new', 'account': 'another'}}, True, False),
    ({'scope_preserved': True, 'updates': {'url': 'https://another.example'}}, True, False),
    ({'scope_preserved': False, 'updates': {'selector': '#new'}}, True, False),
])
def test_source_repair_is_read_only_and_saved_only_after_condition_verification(fixture, proposal, usable, repair_saved):
    f = fixture
    calls = []
    def read(inv):
        calls.append(inv)
        if inv.arguments['selector'] == '#old':
            return ToolResult(inv.invocation_id, inv.tool_name, 'failed', {
                'reason': 'tool_precondition_unmet', 'failure_reason': 'source_scope_missing',
                'recovery': {'kind': 'repair_precondition', 'retry_tool_name': inv.tool_name,
                    'required_tool_names': ['inspect_source']}}, 'The saved region is unavailable')
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'reading': 23} if usable else {'unusable': True})
    f.registry.register(ToolSpec('scoped_read', 'Read verified region', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2,
        input_schema={'type': 'object', 'properties': {'selector': {'type': 'string'}, 'account': {'type': 'string'}}, 'required': ['selector']},
        observation_repair_parameters=('selector',)), read)
    f.registry.register(ToolSpec('inspect_source', 'Inspect source', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2),
        lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'regions': ['#new']}))
    class Model:
        calls = 0
        def create(self, **kw):
            self.calls += 1
            assert kw['tools'] == [] and kw['timeout'] == 20
            packet = json.loads(kw['messages'][0]['content'][0]['text'])
            assert packet['condition'] == matcher('greater_than', 99)
            assert packet['inspections'][0]['evidence'] == {'regions': ['#new']}
            return {'content': [{'type': 'text', 'text': json.dumps(proposal)}], 'stop_reason': 'end_turn'}
    model = Model()
    job = create(f, probe=[{'tool_name': 'scoped_read', 'arguments': {'selector': '#old', 'account': 'original'}}], matcher=matcher('greater_than', 99))
    engine = LiveTrackerEngine(f.store, registry=f.registry, runtime_store=f.runtime.store, model_client=model, deliver=lambda *a: True)
    engine.check_once(*f.store.claim(1))
    saved = f.store.get(job['id'])
    assert model.calls == 1
    assert saved['probe'][0]['arguments'] == {'selector': '#new' if repair_saved else '#old', 'account': 'original'}
    assert saved['matcher'] == job['matcher'] and saved['probe_contexts'] == job['probe_contexts']
    assert all(i.principal_id == job['principal_id'] and i.flow_context['request_id'] == 'live-tracker:' + job['id'] for i in calls)
    if repair_saved:
        with f.store.connection() as db: db.execute("UPDATE live_trackers SET next_check_at='' WHERE id=?", (job['id'],))
        engine.check_once(*f.store.claim(1))
        assert model.calls == 1 and f.store.get(job['id'])['checks'] == 2
    else:
        assert saved['consecutive_errors'] == 1 and saved['last_problem']


def test_pause_diagnostics_keep_typed_repair_cause_without_provider_payload():
    from nullion.live_tracking import observation_problem
    problem = observation_problem(Observation('source_error', reason='source_scope_missing', diagnostics={
        'source_recovery': {'status': 'model_unavailable', 'raw_response': 'private account payload'}}))
    assert problem['source_recovery'] == {'status': 'model_unavailable'}
    assert 'the model could not be reached' in problem['message'] and 'Settings' in problem['remedy']
    assert 'private' not in json.dumps(problem)


@pytest.mark.parametrize('code', ['observation_too_large', 'semantic_condition_unresolved', 'unrepeatable_probe'])
def test_terminal_setup_failure_explains_source_without_leaking_records(code):
    from nullion.response_fulfillment_contract import operation_failure_reply
    result = ToolResult('failed-source', 'create_live_tracker', 'failed', {
        'validation_kind': 'live_tracker_invalid_plan', 'executed': False,
        'validation': {'code': code}, 'internal': 'private opaque source'}, 'private diagnostic')
    reply = operation_failure_reply([result], required_tool_names=['create_live_tracker'])
    assert 'No new alert was created.' in reply
    assert 'required step failed' not in reply and 'private' not in reply


@pytest.mark.parametrize('with_deadline', [False, True])
def test_active_tracker_resume_rejection_is_verified_unexecuted(fixture, with_deadline):
    from nullion.live_tracking_tools import register_live_tracker_tools
    f = fixture
    register_live_tracker_tools(f.registry)
    f.registry.live_tracker_store_path = f.store.path
    job = create(f)
    before = f.store.get(job['id'])
    args = {'id': job['id'], **({'expires_at': job['expires_at']} if with_deadline else {})}
    for attempt in range(2):
        result = f.registry.invoke(ToolInvocation(str(attempt), 'resume_live_tracker', 'web:alpha', args))
        assert result.status == 'failed'
        assert result.output['executed'] is False
        assert result.output['reason'] == 'live_tracker_state_conflict'
        assert result.output['tracker_state']['state'] == 'active'
        assert 'update_live_tracker' in result.output['recovery']['required_tool_names']
        assert f.store.get(job['id']) == before


@pytest.mark.parametrize('state', ['active', 'blocked'])
def test_tracker_problem_resume_guidance_follows_saved_state(fixture, state):
    job = create(fixture)
    original = {'code': 'missing_data', 'remedy': 'Repair the source, then resume it.'}
    job.update(state=state, last_problem=original)
    view = public_tracker(job)
    assert view['last_problem']['resume_required'] is (state != 'active')
    assert original['remedy'] == 'Repair the source, then resume it.'
    if state == 'active':
        assert 'does not need to be resumed' in view['last_problem']['remedy']
    else:
        assert view['last_problem']['remedy'] == original['remedy']


@pytest.mark.parametrize('legacy_ready', [True, False])
def test_session_bound_source_without_replay_recipe_is_rejected_before_creation(fixture, legacy_ready):
    from dataclasses import replace
    from nullion.live_tracking import observation_preparation
    from nullion.live_tracking_tools import register_live_tracker_tools
    f=fixture
    spec=f.registry.get_spec('sensor_read');handler=f.registry._handlers['sensor_read']
    f.registry.unregister('sensor_read')
    f.registry.register(replace(spec,observation_requires_setup=True),handler)
    register_live_tracker_tools(f.registry);f.registry.live_tracker_store_path=f.store.path
    step={'tool_name':'sensor_read','arguments':{}}
    signature = json.dumps(step, sort_keys=True)
    output = {'reading': 23, 'session_id': 'ephemeral'}
    receipt = observation_preparation(step, output, None if legacy_ready else f.registry)
    assert receipt['status'] == ('ready' if legacy_ready else 'needs_source_replay')
    result=f.registry.invoke(ToolInvocation('create-unsafe','create_live_tracker','web:alpha',{
        'name':'検証','duration_seconds':90,'interval_seconds':5,'probe':[step],'matcher':matcher()},
        flow_context={'prepared_observations': {signature: output} if legacy_ready else {},
                      'observation_preparations': {signature: receipt}}))
    assert result.status=='failed' and result.output['executed'] is False
    assert result.output['validation']['code']=='source_replay_required'
    assert result.output['ready_prepared_probes'] == []
    repair, = result.output['recovery']['argument_constraints']['repairable_preparations']
    assert repair['status'] == 'needs_source_replay' and repair['probe'] == step
    assert f.store.list('workspace_admin')==[]


def test_tracker_prepared_probe_ref_restores_same_request_native_binding(fixture):
    from nullion.agent_turn.resources import _restore_live_observation_preparations
    from nullion.live_tracking_tools import register_live_tracker_tools

    f = fixture
    register_live_tracker_tools(f.registry)
    f.registry.live_tracker_store_path = f.store.path
    step = {"tool_name": "sensor_read", "arguments": {}}
    receipt = f.registry.invoke(ToolInvocation("saved-read", "sensor_read", "web:alpha", {}))
    state = {"invocation_metadata": {"saved-read": {"observation_preparation": {
        "status": "ready", "probe_ref": "saved-read", "probe": step,
    }}}}
    _restore_live_observation_preparations(state, [receipt], f.registry)
    context = {key: state[key] for key in ("prepared_observations", "observation_preparations")}
    args = {
        "name": "温度を確認",
        "duration_seconds": 90,
        "interval_seconds": 5,
        "probe": [{"probe_ref": "saved-read"}],
        "matcher": matcher(),
    }
    created = f.registry.invoke(ToolInvocation("start", "create_live_tracker", "web:alpha", args,
        flow_context=context))
    assert created.status == "completed", created.error
    assert f.store.get(created.output["id"])["probe"] == [step]
    other = f.registry.invoke(ToolInvocation("foreign", "create_live_tracker", "web:other", args,
        flow_context={"prepared_observations": {}, "observation_preparations": {}}))
    assert other.status == "failed"
    assert other.output["validation"]["code"] == "unknown_prepared_probe"
    assert not other.output["executed"]


def test_live_probe_preparation_guides_discovery_to_a_dedicated_read(fixture):
    from nullion.live_tracking import observation_preparation
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence

    registry = fixture.registry
    content = ToolSpec("native_rows", "レコードを読む", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        observation_requires_setup=True)
    discovery = ToolSpec("discover", "画面を開く", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 20,
        delegated_tools=("native_rows",))
    navigation = ToolSpec("navigate", "画面を開く", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 10,
        continuation_tools=("native_rows",))
    for spec in (content, discovery, navigation):
        registry.register(spec, lambda invocation: None)
    for step, output in (
        ({"tool_name": "discover", "arguments": {}}, {"result_kind": "source_observations"}),
        ({"tool_name": "navigate", "arguments": {}}, {"result_kind": "browser_navigation"}),
    ):
        receipt = observation_preparation(step, output, registry)
        assert receipt["status"] == "needs_dedicated_read"
        assert receipt["source_read_tools"] == ["native_rows"]
        assert "probe_ref" not in receipt
    scoped = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(current_user_message="更新を確認"))
    _, selected = scoped.apply_scope_request(ToolInvocation("scope", "request_tool_scope", "web:alpha", {
        "tracking_mode": "live", "tool_names": ["discover"],
    }))
    assert selected.can_invoke_tool("native_rows")
    assert "native_rows" in selected.turn_tool_scope_decision.requested_tool_names
    assert "sensor_read" not in selected.turn_tool_scope_decision.requested_tool_names


def _marked_page(omitted=0, **entry):
    return {'snapshot': {'page_text_excerpt': 'Balcony $40 Floor $50', 'marked_items_omitted': omitted, 'marked_items': [
        {'text': 'Balcony $40', 'controls': [], **entry}, {'text': 'Floor $50', 'state_note': '販売終了', 'controls': []}]}}


def _judged(page, **decision):
    reply = {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': json.dumps(decision)}]}
    return evaluate_semantic({'kind': 'semantic', 'instruction': 'x'}, [page], SimpleNamespace(create=lambda **kw: reply))


@pytest.mark.parametrize('entry,pointer,value,status', [
    ({}, '/snapshot/marked_items/0/text', 'Balcony $40', 'unknown'),
    ({}, '/snapshot/page_text_excerpt', 'Balcony $40', 'unknown'),
    ({'controls': ['Buy']}, '/snapshot/marked_items/0/controls/0', 'Buy', 'matched'),
    ({'state_note': '販売中'}, '/snapshot/marked_items/0/state_note', '販売中', 'matched')])
def test_an_entry_without_a_note_never_proves_a_match(entry, pointer, value, status):
    outcome = _judged(_marked_page(**entry), status='matched', summary='Balcony',
        evidence=[{'step': 0, 'pointer': pointer, 'kind': 'quote', 'value': value}])
    assert outcome.status == status and (status == 'matched' or outcome.reason == 'ambiguous_data')


_ITEM, _TEXT = '/snapshot/marked_items/', '/snapshot/page_text_excerpt'


@pytest.mark.parametrize('evidence,state,status', [
    # A price that also stands in an entry, and a whole entry when the condition is only about its price.
    ([(_TEXT, '$40')], None, 'matched'),
    ([(_TEXT, '$40')], True, 'unknown'),
    ([(_TEXT, 'Balcony $40')], False, 'matched'),
    ([(_ITEM + '0/text', 'Balcony $40')], False, 'matched'),
    # The note of one entry says nothing about another.
    ([(_ITEM + '0/text', 'Balcony $40'), (_ITEM + '1/state_note', '販売終了')], None, 'unknown'),
    ([(_TEXT, 'Balcony $40'), (_ITEM + '1/state_note', '販売終了')], True, 'unknown'),
    ([(_TEXT, 'Balcony'), (_ITEM + '1/state_note', '販売終了')], None, 'unknown'),
    ([(_TEXT, 'Floor $50'), (_ITEM + '1/state_note', '販売終了')], True, 'matched')])
def test_a_note_proves_only_its_own_entry(evidence, state, status):
    outcome = _judged(_marked_page(), status='matched', summary='Balcony', **({} if state is None else {'marked_items_state_condition': state}),
        evidence=[{'step': 0, 'pointer': pointer, 'kind': 'quote', 'value': value} for pointer, value in evidence])
    assert outcome.status == status


@pytest.mark.parametrize('state', [None, True])
@pytest.mark.parametrize('entries,evidence,status', [
    # The days of a calendar are no words of a sentence, but one cited in the list is that day.
    ([str(day) for day in range(1, 32)], [(_TEXT, 'Tickets are on sale from 10:00')], 'matched'),
    ([str(day) for day in range(1, 32)], [(_ITEM + '0/text', '1')], 'unknown'),
    ([str(day) for day in range(1, 32)], [(_ITEM + '0/text', '1'), (_ITEM + '4/state_note', '満席')], 'unknown'),
    (['1 Dec', 'Art', 'c', 'd', 'e'], [(_TEXT, 'Party on 11 Dec')], 'matched'),
    (['1 Dec', 'Art', 'c', 'd', 'e'], [(_TEXT, 'Party on 1 Dec')], 'unknown'),
    # Words without spaces between them are still found.
    (['一階席', 'バルコニー', 'c', 'd', 'e'], [(_TEXT, '本日のバルコニー席です')], 'unknown')])
def test_an_entry_is_named_by_its_whole_words(entries, evidence, status, state):
    page = {'snapshot': {'page_text_excerpt': 'Tickets are on sale from 10:00. Party on 11 Dec. Party on 1 Dec. 本日のバルコニー席です',
        'marked_items_omitted': 0, 'marked_items': [
            {'text': text, 'controls': [], **({'state_note': '満席'} if at == 4 else {})} for at, text in enumerate(entries)]}}
    outcome = _judged(page, status='matched', summary='x', **({} if state is None else {'marked_items_state_condition': state}),
        evidence=[{'step': 0, 'pointer': pointer, 'kind': 'quote', 'value': value} for pointer, value in evidence])
    assert outcome.status == status


@pytest.mark.parametrize('omitted,relevant,status', [(0, None, 'no_match'), (3, None, 'unknown'), (3, True, 'unknown'), (3, False, 'no_match')])
def test_a_cut_list_is_not_decided_as_nothing(omitted, relevant, status):
    outcome = _judged(_marked_page(omitted), status='no_match', **({} if relevant is None else {'marked_items_relevant': relevant}))
    assert outcome.status == status


def test_page_notes_never_push_a_source_over_its_limit():
    from nullion.live_tracking import MAX_PROBE_OUTPUT_CHARS, _encode_probe_observation
    page = {'text': 'x' * (MAX_PROBE_OUTPUT_CHARS - 900), 'snapshot': {
        'marked_items': [{'text': str(at) * 40, 'controls': []} for at in range(40)], 'marked_items_omitted': 2}}
    encoded = _encode_probe_observation(page)
    saved = json.loads(encoded)['snapshot']
    assert len(encoded) <= MAX_PROBE_OUTPUT_CHARS and len(page['snapshot']['marked_items']) == 40
    assert saved['marked_items'] and len(saved['marked_items']) + saved['marked_items_omitted'] == 42
    too_long = {'text': 'x' * MAX_PROBE_OUTPUT_CHARS, 'snapshot': {'marked_items': [{'text': 'a'}]}}
    assert len(_encode_probe_observation(too_long)) > MAX_PROBE_OUTPUT_CHARS


def _undecided_checks(fixture, job, count, now, reason='missing_data'):
    for _ in range(count):
        _current, token = fixture.store.claim(1, now)
        assert fixture.store.finish(job['id'], token, Observation('unknown', reason=reason), now)
        now = datetime.fromisoformat(fixture.store.get(job['id'])['next_check_at'])
    return now


def test_three_broken_checks_in_a_row_still_pause_an_undecided_tracker(fixture):
    start = utcnow()
    job = create(fixture, now=start, expires_at=start + timedelta(days=5))
    now = _undecided_checks(fixture, job, 4, start)
    states = []
    for _ in range(3):
        _current, token = fixture.store.claim(1, now)
        fixture.store.finish(job['id'], token, Observation('source_error', reason='source_error'), now)
        saved = fixture.store.get(job['id'])
        states.append(saved['state'])
        now = datetime.fromisoformat(saved['next_check_at'])
    assert states == ['active', 'active', 'blocked']


@pytest.mark.parametrize('interval,slower', [(20, 300), (900, 3600), (7200, 7200)])
def test_undecided_page_keeps_tracking_less_often_and_tells_once(fixture, interval, slower):
    start = utcnow()
    job = create(fixture, now=start, interval_seconds=interval, expires_at=start + timedelta(days=5))
    now = _undecided_checks(fixture, job, 6, start)
    saved = fixture.store.get(job['id'])
    assert saved['state'] == 'active' and saved['consecutive_errors'] == 6
    assert now - datetime.fromisoformat(saved['last_checked_at']) == timedelta(seconds=slower)
    notice = fixture.store.claim_notice(now)
    assert notice['kind'] == 'undecided' and f'every {slower // 60} minutes' in notice['text']
    fixture.store.finish_notice(notice, True, now)
    assert fixture.store.claim_notice(now + timedelta(hours=1)) is None
    _current, token = fixture.store.claim(1, now)
    fixture.store.finish(job['id'], token, Observation('no_match'), now)
    saved = fixture.store.get(job['id'])
    assert saved['consecutive_errors'] == 0 and saved['last_problem'] is None
    assert datetime.fromisoformat(saved['next_check_at']) - now == timedelta(seconds=interval)


@pytest.mark.parametrize("one_shot,value,state", [(True, 20, "already_met"), (True, 40, "active"), (False, 20, "active")])
def test_a_one_shot_tracker_is_not_started_when_its_condition_is_already_met(fixture, one_shot, value, state):
    from nullion.live_tracking_tools import register_live_tracker_tools

    f = fixture
    register_live_tracker_tools(f.registry)
    f.registry.live_tracker_store_path = f.store.path
    step = {"tool_name": "sensor_read", "arguments": {}}
    result = f.registry.invoke(ToolInvocation("create", "create_live_tracker", "web:alpha", {
        "name": "温度", "duration_seconds": 60, "probe": [step], "stop_after_match": one_shot,
        "matcher": matcher(value=value)}, flow_context={
            "conversation_id": "web:alpha", "prepared_observations": {json.dumps(step, sort_keys=True): {"reading": 23}}}))
    assert result.status == "completed" and result.output["state"] == state, result
    assert len(f.store.list("workspace_admin")) == (state == "active")
    if state == "already_met":
        assert "Reading: 23" in result.output["current_result"]
        assert result.output["action_receipt"]["action"] == "unchanged"
        assert "already met" in result.output["action_receipt"]["summary"]


@pytest.mark.parametrize("preparation", [True, False])
@pytest.mark.parametrize("one_shot", [True, False])
def test_an_already_met_condition_completes_the_request_with_the_current_result(fixture, preparation, one_shot):
    """Only its own result may prove it. The reply holds the current result, not only that nothing was started."""
    from nullion.agent_turn.native import _complete_verified_tracker_setup
    from nullion.agent_turn.receipts import _bind_deferred_setup_action
    from nullion.live_tracking_tools import register_live_tracker_tools
    from nullion.request_outcomes import apply_scope, pending, refresh
    from nullion.workflow_recovery import WorkflowCheckpoint

    f = fixture
    register_live_tracker_tools(f.registry)
    f.registry.live_tracker_store_path = f.store.path
    step = {"tool_name": "sensor_read", "arguments": {}}
    scope = ToolResult("scope", "request_tool_scope", "completed", {"required_tool_names": ["create_live_tracker"],
        "requested_required_tool_names": ["create_live_tracker"]})
    made = f.registry.invoke(ToolInvocation("create", "create_live_tracker", "web:alpha", {
        "name": "温度", "duration_seconds": 60, "probe": [step], "stop_after_match": one_shot, "matcher": matcher(value=20)},
        flow_context={"conversation_id": "web:alpha", "prepared_observations": {json.dumps(step, sort_keys=True): {"reading": 23}}}))
    checkpoint = WorkflowCheckpoint("run", "web:alpha", "温度")
    checkpoint.outcomes = apply_scope({}, {"required_outcomes": [
        {"id": "watch", "kind": "action", "description": "監視"},
        *([{"id": "setup", "kind": "setup_preparation", "description": "準備"}] if preparation else [])]}, [])
    state = {"tool_registry": f.registry, "tool_results": [scope, made], "conversation_id": "web:alpha"}
    _bind_deferred_setup_action(state, checkpoint, state["tool_results"])
    refresh(checkpoint.outcomes, state["tool_results"], registry=f.registry)
    assert not pending(checkpoint.outcomes)
    done = _complete_verified_tracker_setup(state, checkpoint)
    reply = done["result"].final_text
    assert ("Reading: 23" in reply and "No tracker was started" in reply) == one_shot
    assert ("is active" in reply) != one_shot

    made.output.pop("source_preparation")
    refresh(checkpoint.outcomes, state["tool_results"], registry=f.registry)
    assert ("setup" in pending(checkpoint.outcomes)) == preparation


def test_a_tracker_status_the_answer_already_gives_is_not_repeated(monkeypatch):
    from nullion.live_tracking import interval_text, schedule_numbers
    from nullion.response_sanitizer import _required_action_receipt_reply
    from nullion.tools import _action_receipt

    monkeypatch.setenv("NULLION_TIMEZONE", "UTC")
    job = {"interval_seconds": 600, "expires_at": "2027-01-01T15:00:00+00:00"}
    numbers = schedule_numbers(job)
    status = "Checking every 10 minutes until later."
    changed = ToolResult("change", "update_live_tracker", "completed", {"action_receipt": _action_receipt(
        action="updated", object_type="live_tracker", object_id="a", summary=status, delivery_required=True,
        restated_by=numbers)})

    def plan(call, state="verified"):
        return ToolResult("plan", "request_tool_scope", "completed", {"request_outcomes": {"outcomes": [
            {"id": "g", "status": state, "evidence": [{"invocation_id": call}]}]}})

    said = f"10分ごとに{numbers[1][0]}時まで確認します。"
    assert _required_action_receipt_reply(said, [plan("change"), changed]) is None
    # Without the proof, or with one number missing, the saved status stays below the answer.
    for answer, results in ((said, [changed]), (said, [plan("other"), changed]), (said, [plan("change", "pending"), changed]),
                            ("完了しました。", [plan("change"), changed]), ("10分ごと", [plan("change"), changed])):
        assert _required_action_receipt_reply(answer, results) == f"{answer}\n\n{status}"
    assert [interval_text(n) for n in (5, 60, 90, 600, 3600, 5400, 21600)] == [
        "5 seconds", "minute", "90 seconds", "10 minutes", "hour", "90 minutes", "6 hours"]

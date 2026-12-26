"""Work that was partly done is reported as partly done, whichever tool did it."""
from dataclasses import replace

import pytest
from hypothesis import given, strategies as st

from nullion.execution_outcome import unfinished_parts
from nullion.request_outcomes import _evidence, apply_scope, refresh
from nullion.tools import ToolInvocation, ToolResult, _build_run_cron_handler, _build_toggle_cron_handler


@pytest.fixture
def jobs(tmp_path, monkeypatch):
    from nullion import crons
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    monkeypatch.setattr("nullion.connections.workspace_id_for_principal", lambda _: "workspace_admin")
    return [crons.add_cron(name, "0 0 1 1 *", "Return ready.", workspace_id="workspace_admin", enabled=False)
            for name in ("Météo", "予約")]


def _toggle(ids):
    return _build_toggle_cron_handler()(ToolInvocation("t", "toggle_cron", "operator", {"ids": ids, "enabled": True}))


def test_switching_on_some_jobs_says_which_were_not_and_why(jobs):
    result = _toggle([jobs[0].id, "deadbeef", jobs[1].id])
    assert result.status == "completed" and result.error is None
    assert [row["id"] for row in result.output["results"]] == [job.id for job in jobs]
    assert [(row["id"], bool(row["reason"])) for row in unfinished_parts(result)] == [("deadbeef", True)]
    # The reader sees names and reasons, never the internal code. The model still gets it in `not_done`.
    assert "deadbeef" not in str(result.output["action_receipt"]) and result.output["action_receipt"]["not_done"] == ["One task: it was not found"]


@pytest.mark.parametrize("fault", ["elsewhere", "unreadable"])
def test_a_job_without_a_known_name_is_never_called_gone(jobs, monkeypatch, fault):
    import sqlite3

    from nullion import crons
    real = crons.get_cron

    def read(job_id, **more):
        if job_id != jobs[1].id:
            return real(job_id, **more)
        if fault == "unreadable":
            raise sqlite3.OperationalError("busy")
        return replace(real(job_id, **more), workspace_id="elsewhere")

    monkeypatch.setattr(crons, "get_cron", read)
    monkeypatch.setattr("nullion.tools._cron_admin_workspace_allowed", lambda workspace: False)
    line, = _toggle([jobs[0].id, jobs[1].id]).output["action_receipt"]["not_done"]
    assert line == "One task: " + ("it belongs to another workspace" if fault == "elsewhere" else "it changed or could not be read")


def test_nothing_done_is_still_a_failure_and_all_done_has_no_leftovers(jobs):
    nothing = _toggle(["deadbeef", "deadbee0"])
    assert nothing.status == "failed"
    assert unfinished_parts(_toggle([job.id for job in jobs])) == ()


def test_starting_some_jobs_is_partly_done_too(jobs):
    run = _build_run_cron_handler(lambda job: "ready")
    result = run(ToolInvocation("r", "run_cron", "operator", {"ids": [jobs[0].id, "deadbeef"]}))
    assert result.status == "completed" and [row["id"] for row in unfinished_parts(result)] == ["deadbeef"]


def test_a_partly_done_step_never_proves_the_whole_action():
    part = ToolResult("s", "send_all", "completed", {
        "sent": 2, "results": [{"id": "a"}], "not_done": [{"id": "b", "name": "b", "reason": "x"}]})
    ref = {"invocation_id": "s", "json_pointer": "/sent", "value": 2}
    with pytest.raises(ValueError, match="only part"):
        _evidence([ref], "verified", [part], kind="action")


@pytest.mark.parametrize("answer", ["J’ai envoyé le message.", ""])
def test_other_finished_work_is_never_hidden_by_the_fixed_scheduler_question(answer):
    from nullion.agent_turn.policy import _missing_scope_action_final_reply
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    registry = ToolRegistry()
    registry.register(ToolSpec("send", "Send", ToolRiskLevel.LOW, ToolSideEffectClass.ACCOUNT_WRITE, False, 5), None)
    registry.register(ToolSpec("click", "Click", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5), None)
    receipt = {"action_receipt": {"type": "action_receipt", "summary": "Sent one message."}}
    def reply(tool, status="completed"):
        return _missing_scope_action_final_reply(
            "scheduler mutation", tool_results=[ToolResult("x", tool, status, receipt)], tool_registry=registry,
            answer=answer)
    assert reply("send") == f"{answer or 'Sent one message.'}\n\nNo scheduled task or reminder was changed."
    assert "Sent one" not in reply("click") and "Reply with one option" in reply("click")
    assert "Reply with one option" in reply("send", "failed")


def _part(done, left, identity="s"):
    return ToolResult(identity, "send_all", "completed", {
        "results": [{"id": name} for name in done], "action_receipt": {"type": "action_receipt"},
        **({"not_done": [{"id": name, "name": name, "reason": "x"} for name in left]} if left else {})})


def _send_registry():
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    registry = ToolRegistry()
    for name in ("send_all", "toggle_cron"):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.ACCOUNT_WRITE, False, 5), None)
    return registry


def _record(outcomes, results, *updates):
    for goal, status, pointer, value in updates:
        outcomes = apply_scope(outcomes, {"outcome_updates": [{"id": goal, "status": status, "evidence": [
            {"invocation_id": "s", "json_pointer": pointer, "value": value}]}]}, results, registry=_send_registry())
    return outcomes


def _goals(*names):
    return apply_scope({}, {"required_outcomes": [
        {"id": name, "kind": "action", "description": f"目標 {name}"} for name in names]}, [], registry=_send_registry())


# Property: one finished row never settles the whole action, and every left-out row can be recorded as blocked.
@given(done=st.integers(1, 4), left=st.integers(1, 4), data=st.data())
def test_only_the_left_out_rows_can_settle_a_partly_done_action(done, left, data):
    done, left = [f"d{n}" for n in range(done)], [f"l{n}" for n in range(left)]
    results = [_part(done, left)]
    row = data.draw(st.integers(0, len(done) - 1))
    with pytest.raises(ValueError, match="only part"):
        _record(_goals("g"), results, ("g", "verified", f"/results/{row}/id", done[row]))
    row = data.draw(st.integers(0, len(left) - 1))
    blocked = _record(_goals("g"), results, ("g", "blocked", f"/not_done/{row}/id", left[row]))
    refresh(blocked, results, registry=_send_registry())
    assert blocked["g"]["status"] == "blocked"


def test_goals_for_single_parts_each_keep_their_own_state():
    results = [_part(["a"], ["b"])]
    goals = _record(_goals("one", "two"), results, ("one", "verified", "/results/0/id", "a"),
                    ("two", "blocked", "/not_done/0/id", "b"))
    refresh(goals, results, registry=_send_registry())
    assert [goals[name]["status"] for name in ("one", "two")] == ["verified", "blocked"]


def test_a_part_finished_later_lets_the_whole_action_be_verified():
    results = [_part(["a"], ["b"]), _part(["b"], [], "later")]
    goals = _record(_goals("g"), results, ("g", "verified", "/results/0/id", "a"))
    refresh(goals, results, registry=_send_registry())
    assert goals["g"]["status"] == "verified"


def test_a_fully_done_step_cannot_be_recorded_as_blocked():
    with pytest.raises(ValueError, match="not a native blocker"):
        _record(_goals("g"), [_part(["a"], [])], ("g", "blocked", "/results/0/id", "a"))


# Property: the left-out job counts as done only after it was really switched the asked way, alone or in a group.
@pytest.mark.parametrize("alone", [True, False])
@pytest.mark.parametrize("enabled,status", [(True, "verified"), (False, "refused")])
def test_a_job_switched_later_counts_only_in_the_asked_direction(jobs, monkeypatch, alone, enabled, status):
    from nullion import crons

    real = crons.toggle_cron
    def broken_schedule(job_id, *args, **kw):
        if job_id == jobs[1].id:
            raise crons.InvalidCronSchedule("x")
        return real(job_id, *args, **kw)
    monkeypatch.setattr(crons, "toggle_cron", broken_schedule)
    part = _toggle([job.id for job in jobs])
    assert [row["id"] for row in unfinished_parts(part)] == [jobs[1].id]
    monkeypatch.setattr(crons, "toggle_cron", real)
    ids = {"id": jobs[1].id} if alone else {"ids": [job.id for job in jobs]}
    later = _build_toggle_cron_handler()(ToolInvocation("later", "toggle_cron", "operator", {**ids, "enabled": enabled}))
    assert later.status == "completed" and ("results" in later.output) is not alone
    update = {"outcome_updates": [{"id": "g", "status": "verified", "evidence": [
        {"invocation_id": "t", "json_pointer": "/results/0/id", "value": jobs[0].id}]}]}
    if status == "refused":
        with pytest.raises(ValueError, match="only part"):
            apply_scope(_goals("g"), update, [part, later], registry=_send_registry())
    else:
        assert apply_scope(_goals("g"), update, [part, later], registry=_send_registry())["g"]["status"] == status


def test_a_goal_opened_again_after_an_unrelated_one_says_why_and_is_no_refused_proof():
    from nullion.agent_turn.policy import _goal_refusals
    from nullion.workflow_recovery import WorkflowCheckpoint

    results = [_part(["a"], ["b"]), _part(["mail"], [], "m")]
    def scope(identity, **arguments):
        results.append(ToolResult(identity, "request_tool_scope", "completed", {}))
        metadata[identity] = {"arguments": arguments}
        checkpoint.observe(results, metadata, _send_registry())
        return results[-1].output
    def proof(goal, step, value, pointer="/results/0/id", status="verified"):
        return {"id": goal, "status": status, "evidence": [{"invocation_id": step, "json_pointer": pointer, "value": value}]}
    metadata, checkpoint = {}, WorkflowCheckpoint("w", "c", "d")
    scope("1", required_outcomes=[{"id": name, "kind": "action", "description": f"目標 {name}"} for name in ("jobs", "mail")])
    waiting = scope("2", outcome_updates=[proof("jobs", "s", "a")])
    assert [row["status"] for row in waiting["request_outcomes"]["outcomes"]] == ["verified", "pending"]
    reopened = scope("3", outcome_updates=[proof("mail", "m", "mail")])
    jobs_goal, mail_goal = reopened["request_outcomes"]["outcomes"]
    assert (jobs_goal["status"], mail_goal["status"]) == ("pending", "verified")
    assert "only part" in jobs_goal["reopened_because"] and "Never repeat" in jobs_goal["reopened_because"]
    assert "reopened_because" not in mail_goal and _goal_refusals(results) == {}
    settled = scope("4", outcome_updates=[proof("jobs", "s", "b", "/not_done/0/id", "blocked")])
    assert settled["request_outcomes"]["outcomes"][0]["status"] == "blocked"
    assert "reopened_because" not in settled["request_outcomes"]["outcomes"][0]

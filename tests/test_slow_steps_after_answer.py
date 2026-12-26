"""A step that keeps a finished answer waiting is named in the log, without any content."""
from types import SimpleNamespace

import pytest


@pytest.mark.parametrize("limit, logged", [("0", True), ("60000", False)])
def test_closing_request_resources_is_logged_only_when_slow(monkeypatch, caplog, limit, logged):
    from nullion.request_resources import request_resource_scope

    monkeypatch.setenv("NULLION_SLOW_AFTER_ANSWER_LOG_MS", limit)
    closed = []
    runtime = SimpleNamespace(active_tool_registry=SimpleNamespace(
        run_cleanup_hooks=lambda *, scope_id: closed.append(scope_id)))

    assert request_resource_scope(lambda _runtime: "private answer")(runtime) == "private answer"

    assert len(closed) == 1
    lines = [record.getMessage() for record in caplog.records if "slow step after the answer" in record.getMessage()]
    assert [line.split(" ms=")[0].split("step=")[1] for line in lines] == (["close_request_resources"] if logged else [])
    assert not any("private answer" in line or closed[0] in line for line in lines)


def test_a_failing_step_is_logged_and_still_fails(monkeypatch, caplog):
    from nullion.latency_phases import log_slow_step

    monkeypatch.setenv("NULLION_SLOW_AFTER_ANSWER_LOG_MS", "0")
    with pytest.raises(ValueError):
        with log_slow_step("save_answer"):
            raise ValueError
    assert "step=save_answer" in caplog.text

"""The step loop owns recovery. A chat message starts it once, whatever it returns."""
import inspect
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from nullion import chat_operator
from nullion.agent_orchestrator import TurnResult
from nullion.config import load_settings
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolResult, build_default_tool_registry

ROW = st.builds(ToolResult, st.uuids().map(str), st.sampled_from(["request_tool_scope", "email_search", "file_search", "未知"]),
                st.sampled_from(["completed", "failed"]), st.just({}))


@pytest.fixture
def ask(tmp_path, monkeypatch):
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    runtime.active_tool_registry = build_default_tool_registry(workspace_root=tmp_path)
    owner = load_settings(env={"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    monkeypatch.setattr(chat_operator, "_try_builder_reflection", lambda *args, **kwargs: None)

    def ask(result):
        starts = []

        class Orchestrator:
            model_client = SimpleNamespace(create=lambda **kwargs: {"content": [{"type": "text", "text": "{}"}]})

            def run_turn(self, **kwargs):
                starts.append(kwargs)
                return result

        reply = chat_operator._render_chat_turn(runtime, message="/chat 确认一下。", chat_id="123", settings=owner,
                                                agent_orchestrator=Orchestrator(), append_activity_trace=False)
        return len(starts), reply

    return ask


def test_a_request_is_never_started_twice(ask):
    @settings(deadline=None, max_examples=25)
    @given(st.sampled_from(["", "营业到18点。", "1. 甲\n2. 乙", "No puedo abrirlo.", "MEDIA:/nowhere/report.pdf",
                            '<tool_use name="file_search" />']),
           st.sampled_from([True, False, None]), st.lists(ROW, max_size=3))
    def check(text, fulfilled, rows):
        started, _ = ask(TurnResult("turn", text, response_fulfilled=fulfilled, tool_results=rows))
        assert started == 1

    check()


def test_the_chat_has_one_place_that_starts_the_loop():
    """No later step, such as one for a missing file, may start the request again."""
    source = inspect.getsource(chat_operator._render_chat_turn)
    assert source.count("agent_orchestrator.run_turn(") == 1

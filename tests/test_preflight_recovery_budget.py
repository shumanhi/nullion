import pytest
from nullion.tools import ToolResult


def state():
    return {'iterations':16,'max_iterations':20,'completion_recovery_iteration_limit':16,'tool_results':[
        ToolResult('preflight','terminal_exec','failed',{'reason':'artifact_deletion_alternative_available',
            'command_executed':False,'recovery':{'kind':'try_non_destructive_creation',
                'retry_tool_name':'terminal_exec','approval_bypass':False}})]}


def _page_repair_state():
    native = ToolResult("native", "pdf_create", "failed", {
        "reason": "artifact_page_count_mismatch", "path": "/reports/報告.pdf", "expected_page_count": 1,
        "recovery": {"kind": "repair_existing_artifact", "retry_tool_name": "pdf_create",
                     "approval_bypass": False, "path": "/reports/報告.pdf", "expected_page_count": 1},
    })
    wrapper = ToolResult("program", "code_mode", "failed", {
        "reason": "code_mode_operation_stopped", "stopped_native_operation_id": "native",
        "operations": [{"invocation_id": "native", "tool_name": "pdf_create", "status": "failed", "reused": False}],
    })
    value = {**state(), "tool_results": [native, wrapper]}
    return value, native, wrapper


@pytest.mark.parametrize("change", ["hard-iteration-limit", "approved-model-limit", "used"])
def test_pdf_repair_never_expands_hard_or_approved_budget(change):
    from nullion.agent_turn.recovery import _pdf_page_repair_update

    value, _, _ = _page_repair_state()
    if change == "hard-iteration-limit":
        value["max_iterations"] = value["iterations"]
    elif change == "approved-model-limit":
        value["tool_flow_context"] = {"execution_model_call_budget": {"limit": 1, "baseline": 2}}
        value["work_usage"] = {"model_calls": 3}
    else:
        value["pdf_page_repair"] = {"start_iteration": 15}
    assert _pdf_page_repair_update(value) is None


def test_one_focused_render_binds_pdf_edit_sources_and_accepts_omitted_empty_lists():
    from types import SimpleNamespace
    from nullion.agent_turn.recovery import _BlockedToolRegistry, _PdfPageRepairToolRegistry
    from nullion.tools import ToolInvocation

    approved = {"input_path": "原本.pdf", "output_path": "報告.pdf", "expected_page_count": 1,
                "append_image_paths": [], "append_pdf_paths": ["添付.pdf"]}
    inputs = {key: value for key, value in approved.items() if value}
    delegate = SimpleNamespace(invoke=lambda invocation: ToolResult(
        invocation.invocation_id, invocation.tool_name, "completed", {}))
    focused = _PdfPageRepairToolRegistry(delegate, "pdf_edit", approved)
    registry = _BlockedToolRegistry(focused, {"file_search"})

    altered = ToolInvocation("1", "pdf_edit", "operator", {**inputs, "append_pdf_paths": ["別.pdf"]})
    assert registry.invoke(altered).output["executed"] is False
    assert registry.invoke(ToolInvocation("2", "pdf_edit", "operator", inputs)).status == "completed"
    assert registry.invoke(ToolInvocation("3", "pdf_edit", "operator", inputs)).output["executed"] is False

from copy import deepcopy
import pytest
from nullion.agent_orchestrator import _completion_preflight_recovery_limit
from nullion.tools import ToolResult


def state():
    return {'iterations':16,'max_iterations':20,'completion_recovery_iteration_limit':16,'tool_results':[
        ToolResult('preflight','terminal_exec','failed',{'reason':'artifact_deletion_alternative_available',
            'command_executed':False,'recovery':{'kind':'try_non_destructive_creation',
                'retry_tool_name':'terminal_exec','approval_bypass':False}})]}


def test_unexecuted_preflight_gets_one_bounded_correction_window():
    value=state();assert _completion_preflight_recovery_limit(value)==20
    value['preflight_recovery_budget_used']=True
    assert _completion_preflight_recovery_limit(value) is None


@pytest.mark.parametrize('change',['executed','bypass','other_tool','no_recovery','below_limit','hard_limit'])
def test_correction_budget_does_not_relax_execution_or_iteration_guards(change):
    value=state();out=value['tool_results'][0].output
    if change=='executed':out['command_executed']=True
    if change=='bypass':out['recovery']['approval_bypass']=True
    if change=='other_tool':out['recovery']['retry_tool_name']='file_write'
    if change=='no_recovery':value.pop('completion_recovery_iteration_limit')
    if change=='below_limit':value['iterations']=15
    if change=='hard_limit':value['max_iterations']=16
    assert _completion_preflight_recovery_limit(value) is None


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


@pytest.mark.parametrize("change", ["none", "changed-id", "ambiguous-id", "completed", "recovered", "approval"])
def test_code_mode_pdf_repair_uses_only_the_operation_that_stopped_it(change):
    value, native, wrapper = _page_repair_state()
    if change == "changed-id":
        wrapper.output["stopped_native_operation_id"] = "older"
    elif change == "ambiguous-id":
        value["tool_results"].insert(0, deepcopy(native))
    elif change == "completed":
        wrapper.status = "completed"
    elif change == "recovered":
        native.recovered_by = ("later",)
    elif change == "approval":
        wrapper.output["reason"] = "code_mode_awaiting_approval"
    assert _completion_preflight_recovery_limit(value) == (20 if change == "none" else None)


@pytest.mark.parametrize("change", ["hard-iteration-limit", "approved-model-limit", "used"])
def test_pdf_repair_never_expands_hard_or_approved_budget(change):
    from nullion.agent_orchestrator import _pdf_page_repair_update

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
    from nullion.agent_orchestrator import _BlockedToolRegistry, _PdfPageRepairToolRegistry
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

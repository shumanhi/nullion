"""Validated tool-owned contracts for correcting a call without replacing its tool."""

from collections.abc import Mapping

MAX_UNEXECUTED_PLAN_REVISIONS = 3


def missing_required_arguments(schema, arguments) -> list[str]:
    """Use the same definition of an absent argument in preflight and its repair.

    A model is asked for every required argument. One with a default never stops a caller that leaves it out.
    """
    missing = []
    properties = schema.get("properties") or {}
    for raw_name in schema.get("required", ()) or ():
        name = str(raw_name)
        value = arguments.get(name)
        if "default" in (properties.get(name) or {}):
            continue
        if value is None or (isinstance(value, str) and not value.strip()):
            missing.append(name)
    return missing


def non_effecting_failure(result, operation_kind):
    """A read or explicitly unexecuted call may be corrected without repeating an effect."""
    from nullion.tools import normalize_tool_status

    return normalize_tool_status(result.status) == 'failed' and (
        operation_kind == 'read' or isinstance(result.output, Mapping) and result.output.get('executed') is False
    )


def unexecuted_scope_errors(result):
    """Report a scope-only rejection before any operation was dispatched."""
    output = result.output
    if result.tool_name != "code_mode" or result.status != "failed" or not isinstance(output, Mapping):
        return ()
    errors = output.get("validation_errors")
    if (output.get("executed") is False and not output.get("operations")
            and output.get("executed_calls") == 0 and output.get("reason") == "invalid_tool_arguments"
            and isinstance(errors, (list, tuple)) and errors
            and all(isinstance(row, Mapping) and row.get("reason") == "outside_current_scope" for row in errors)):
        return tuple(errors)
    return ()


def stopped_native_operation(program, results):
    """Resolve a program stop to its single, newly executed native invocation."""
    output = program.output
    if (program.tool_name != 'code_mode' or program.status != 'failed' or not isinstance(output, Mapping)
            or output.get('reason') != 'code_mode_operation_stopped' or output.get('uncertain_write')
            or not isinstance(ident := output.get('stopped_native_operation_id'), str) or not ident):
        return None
    operations = output.get('operations')
    if not isinstance(operations, (tuple, list)):
        return None
    receipts = [op for op in operations if isinstance(op, Mapping) and op.get('invocation_id') == ident]
    children = [row for row in results if row.invocation_id == ident]
    if len(receipts) != 1 or len(children) != 1:
        return None
    op, child = receipts[0], children[0]
    if (op.get('reused') is False and op.get('tool_name') == child.tool_name
            and op.get('status') == child.status and child is not program):
        return child, op.get('operation_kind')
    return None


def recent_native_steps(results):
    """Yield native receipts with the exact program that ran them, newest first."""
    from nullion.request_outcomes import _reused_observation

    rows = reversed(results)
    for row in rows:
        if row.tool_name != "code_mode":
            yield row, None
            continue
        operations = row.output.get("operations") if isinstance(row.output, Mapping) else None
        if not isinstance(operations, (list, tuple)) or not operations:
            return
        for operation in reversed(operations):
            child = next(rows, None)
            if (child is None or not isinstance(operation, Mapping)
                    or operation.get("invocation_id") != child.invocation_id):
                return
            # An operation-only cache hit can point to an older row without
            # appending a native receipt. Do not confer fresh ownership on it.
            if operation.get("reused") and not _reused_observation(child):
                return
            if row.status != "completed" or row.error:
                stopped, _ = latest_native_repair([child, row])
                if stopped is not child:
                    return
            yield child, row


def latest_native_repair(results):
    """Resolve only the exact native failure that stopped the latest call."""

    if not results:
        return None, None
    latest = results[-1]
    if latest.tool_name == "code_mode":
        if not (stopped := stopped_native_operation(latest, results[:-1])):
            return None, None
        latest, _ = stopped
    if latest.recovered_by:
        return None, None
    return latest, tool_repair_kind(latest)


def terminally_unavailable_tool_names(tool_results):
    """Native terminal failures persist across scope discovery within one request."""
    from nullion.tools import normalize_tool_status

    unavailable = set()
    for result in tool_results or ():
        output = result.output if isinstance(result.output, Mapping) else {}
        status = normalize_tool_status(result.status)
        if status == 'completed':
            unavailable.discard(result.tool_name)
        elif (status == 'failed' and output.get('failure_scope') == 'tool'
              and output.get('terminal_user_action_required') is True):
            unavailable.add(result.tool_name)
    return unavailable


def sites_asking_for_sign_in(result):
    """The sites of a page read that met nothing but their sign-in pages, or an empty set."""
    from nullion.evidence_alignment import publisher_key

    output = result.output if isinstance(result.output, Mapping) else {}
    pages = output.get('pages')
    pages = [page for page in pages if isinstance(page, Mapping)] if isinstance(pages, (list, tuple)) else []
    if not all(page.get('requested_url') and page.get('failure_reason') == 'source_authentication_required' for page in pages):
        return set()
    return {publisher_key(page['requested_url']) for page in pages}


def readers_stopped_by_sign_in(tool_results, *, open_goals=None):
    """Page readers whose last try met only sign-in pages of sites that had already asked for one.

    A sign-in page of another site changes nothing, because the next source may be open. When the same
    site asks again and nothing was read in between, only the person can open the way, so an answer that
    says so is not sent back to try again. The tools themselves stay available.

    One sign-in page is enough when the only open goal is about one account of the user, because no other
    source has that answer. Two accounts planned as one goal without naming the apps look the same here.
    The answer then goes out after the first of them, and the turn still counts as not finished.
    """
    from nullion.search_coverage import PUBLIC_RESEARCH_TOOLS
    from nullion.tools import normalize_tool_status

    asked, stopped, own_account = set(), set(), False
    for result in tool_results or ():
        if result.tool_name == 'request_tool_scope' and isinstance(result.output, Mapping):
            if 'connector_source_user_requested' in result.output:
                own_account = (open_goals is not None and open_goals < 2
                               and result.output['connector_source_user_requested'] is True
                               and len(result.output.get('connector_app_ids') or ()) < 2)
            continue
        if result.tool_name not in PUBLIC_RESEARCH_TOOLS:
            continue
        stopped = set()
        if normalize_tool_status(result.status) == 'completed':
            asked = set()
            continue
        sites = sites_asking_for_sign_in(result)
        if sites and (sites <= asked or own_account):
            stopped = {result.tool_name}
        asked |= sites
    return stopped


def unresolved_plan_revision_count(results, tool_name):
    """Changed arguments are proposals, not execution progress."""
    count = 0
    for row in reversed(list(results)):
        if row.tool_name != tool_name:
            continue
        if row.status == 'completed':
            break
        if tool_repair_kind(row) == 'revise_plan' and not getattr(row, 'recovered_by', ()):
            count += 1
    return count


def exhausted_plan_revision_tool(results):
    counts, completed = {}, set()
    for row in reversed(list(results)):
        if row.tool_name in completed:
            continue
        if row.status == 'completed':
            completed.add(row.tool_name)
        elif tool_repair_kind(row) == 'revise_plan' and not getattr(row, 'recovered_by', ()):
            counts[row.tool_name] = counts.get(row.tool_name, 0) + 1
            if counts[row.tool_name] >= MAX_UNEXECUTED_PLAN_REVISIONS:
                return row.tool_name
    return None


def plan_revision_recovery(tool_name: str) -> dict:
    return {"kind": "revise_plan", "retry_tool_name": tool_name, "approval_bypass": False,
        "instruction": "Revise the plan using the review issues and current request. "
            "Retry this tool with corrected arguments only if its action is still requested. "
            "Otherwise omit the unrequested action and finish the actual request using verified evidence. "
            "This call did not execute. Normal preflight, "
            "approval, policy and cancellation checks still apply."}


def resolve_plan_revisions(results, completed, *, preflight_proceeded: bool) -> None:
    """Retire rejected proposals only after an admitted execution of that tool.

    This receipt says the proposal was corrected, not that the user's goal is
    fulfilled. Denials and failures from actions that actually ran remain open.
    """
    if not preflight_proceeded or completed.status != "completed":
        return
    for previous in results:
        if previous.invocation_id == completed.invocation_id:
            break
        if previous.tool_name == completed.tool_name and tool_repair_kind(previous) == "revise_plan":
            previous.recovered_by = (completed.invocation_id,)


def prerequisite_recovery_tools(result: object) -> tuple[str, ...]:
    """Recognize a structured discovery prerequisite before a call ran."""
    output = getattr(result, 'output', None)
    if not isinstance(output, Mapping) or output.get('executed') is not False:
        return ()
    return _recovery_tools(result, 'discover_source')


def inspection_recovery_tools(result):
    """An observation can follow a dispatched action. This never authorizes replay."""
    return _recovery_tools(result, 'inspect_current_state')


def _recovery_tools(result, kind):
    output = getattr(result, 'output', None)
    if (getattr(result, 'status', None) != 'failed' or not isinstance(output, Mapping)
            or output.get('terminal_user_action_required') is True or output.get('uncertain_write')):
        return ()
    recovery = output.get('recovery')
    if not isinstance(recovery, Mapping) or recovery.get('kind') != kind:
        return ()
    names = recovery.get('tool_names')
    if not isinstance(names, (list, tuple)) or not all(isinstance(name, str) and name.strip() for name in names):
        return ()
    return tuple(names)


def validation_category(validation):
    """Recognize adapter codes and Pydantic error lists without persisting inputs.

    The same error on more rows, with different values, indices or translated
    diagnostics, is still one failure category.
    """
    if isinstance(validation, Mapping):
        code = validation.get("code")
        return code if isinstance(code, str) else None
    if isinstance(validation, (list, tuple)):
        codes = {issue["type"] for issue in validation if isinstance(issue, Mapping)
                 and isinstance(issue.get("type"), str) and issue["type"]}
        return sorted(codes) or None
    return None


def tool_repair_kind(result: object) -> str | None:
    if getattr(result, "status", None) not in {"failed", "denied"}:
        return None
    output = getattr(result, "output", None)
    if not isinstance(output, Mapping):
        return None
    recovery = output.get("recovery")
    if not isinstance(recovery, Mapping):
        return None
    if recovery.get("retry_tool_name") != getattr(result, "tool_name", None):
        return None
    kind = recovery.get("kind")
    if (kind == "retry_in_workspace_scratch" and output.get("reason") == "workspace_scratch_path_required"
            and getattr(result, "tool_name", None) in {"terminal_exec", "file_write", "file_patch"}
            and output.get("command_executed") is False and recovery.get("approval_bypass") is False
            and output.get("requires_approval") is False and isinstance(output.get("suggested_path"), str)):
        return kind
    if getattr(result, "status", None) != "failed":
        return None
    if (kind == 'select_retained_artifact' and output.get('reason') == 'artifact_read_reference_selection_required'
            and getattr(result, 'tool_name', None) == 'file_read' and output.get('executed') is False
            and recovery.get('approval_bypass') is False):
        candidates = recovery.get('candidate_paths')
        if isinstance(candidates, list) and candidates and all(isinstance(path, str) and path.strip() for path in candidates):
            return kind
    if (kind == "revise_plan" and output.get("reason") == "request_plan_conflict"
            and output.get("executed") is False and output.get("review_decision") == "revise"
            and output.get("retryable") is True and recovery.get("approval_bypass") is False):
        return kind
    if (kind == "try_non_destructive_creation" and output.get("reason") == "artifact_deletion_alternative_available"
            and getattr(result, "tool_name", None) == "terminal_exec" and output.get("command_executed") is False
            and recovery.get("approval_bypass") is False):
        return kind
    if kind == "inspect_page" and (output.get("reason") == "browser_condition_unmet"
            or output.get("reason") == "browser_script_error"
            and getattr(result, "tool_name", None) == "browser_run_js"
            and output.get("execution_state") == "unknown"):
        tools = recovery.get("required_tool_names")
        if isinstance(tools, list) and tools and all(isinstance(name, str) and name.strip() for name in tools):
            return kind
    if (kind == "repair_existing_artifact" and output.get("reason") == "artifact_page_count_mismatch"
            and getattr(result, "tool_name", None) in {"pdf_create", "pdf_edit"}
            and recovery.get("approval_bypass") is False
            and isinstance(output.get("path"), str) and output["path"] == recovery.get("path")
            and type(output.get("expected_page_count")) is int
            and output["expected_page_count"] == recovery.get("expected_page_count")):
        return kind
    if kind == "repair_precondition" and output.get("reason") == "tool_precondition_unmet":
        tools = recovery.get("required_tool_names")
        if isinstance(tools, list) and tools and all(isinstance(name, str) and name.strip() for name in tools):
            return kind
    if (kind == "correct_arguments" and output.get("reason") == "blank_browser_capture"
            and getattr(result, "tool_name", None) == "browser_screenshot"):
        arguments = recovery.get("retry_arguments")
        constraints = recovery.get("argument_constraints")
        if (isinstance(arguments, Mapping) and isinstance(constraints, Mapping)
                and isinstance(output.get("page_url"), str) and arguments.get("pdf_url") == output["page_url"]
                and constraints.get("pdf_url") == {"const": output["page_url"]}):
            return kind
    if kind == "correct_arguments" and output.get("reason") in ("invalid_tool_arguments", "invalid_output_paths", "inventory_changed", "source_not_ready"):
        constraints = recovery.get("argument_constraints")
        if isinstance(constraints, Mapping) and constraints:
            return kind
    return None

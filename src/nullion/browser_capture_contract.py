"""Completion evidence for an explicitly scoped browser capture request."""

from collections.abc import Mapping
from pathlib import Path
from urllib.parse import urlparse


CAPTURE_TOOLS = frozenset({"browser_navigate", "browser_open", "browser_wait_for", "browser_screenshot"})



SNAPSHOT_ACTIONS = frozenset({"browser_click_id", "browser_type_id", "browser_select_combobox"})
FORM_ACTIONS = SNAPSHOT_ACTIONS | {"browser_click_element", "browser_type_field"}
PAGE_MUTATIONS = FORM_ACTIONS | {
    "browser_open", "browser_navigate", "browser_click", "browser_type", "browser_run_js", "browser_close",
}


def _snapshot_contains(snapshot, target):
    return (isinstance(snapshot, Mapping) and isinstance(snapshot.get("elements"), (tuple, list))
            and any(isinstance(c, Mapping) and c.get("element_id") == target for c in snapshot["elements"]))


def _control_inputs(arguments):
    return {key: value for key, value in arguments.items() if key not in {"session_id", "element_id", "observe_after"}}


def control_repair_ids(results, index, metadata):
    """Link one unexecuted lookup to observed, same-tab recovery receipts.

    A refreshed ID resolves a missing binding. A label-only selection instead
    needs the exact selection receipt and a subsequent ready read. Neither
    proves fulfillment of any requested fact or a different action.
    """
    failed = results[index]
    info = failed.output if isinstance(failed.output, Mapping) else {}
    validation = info.get("validation")
    session = info.get("session_id")
    if (failed.status != "failed" or not session or info.get("executed") is not False
            or not isinstance(validation, Mapping) or validation.get("code") not in {
                "element_not_found", "combobox_not_found", "ambiguous_combobox", "element_disabled",
                "element_not_visible", "element_not_editable"}):
        return ()
    before = metadata.get(failed.invocation_id, {}).get("arguments") or {}
    missing = before.get("element_id") if isinstance(before, Mapping) else None
    selection = info.get("selection_id")
    source = selected = None
    for row in results[index + 1:]:
        if row.tool_name not in PAGE_MUTATIONS and row.tool_name not in {
                "browser_snapshot", "browser_extract_text", "browser_run_task"}:
            continue
        output = row.output if isinstance(row.output, Mapping) else {}
        tab = output.get("session_id")
        if tab and tab != session:
            continue
        args = metadata.get(row.invocation_id, {}).get("arguments") or {}
        if row.tool_name == "browser_snapshot":
            if output.get("navigated") or isinstance(args, Mapping) and args.get("url"):
                return ()
            if row.status == "completed" and tab == session:
                source = row
            continue
        if row.tool_name == "browser_extract_text":
            ready = output.get("observation_readiness")
            if (selected and row.status == "completed" and tab == session
                    and isinstance(ready, Mapping) and ready.get("verified") is True
                    and isinstance(output.get("text"), str) and output["text"].strip()):
                return selected, row.invocation_id
            continue
        receipt = output.get("result")
        if (selected or tab != session or row.tool_name != failed.tool_name or row.status != "completed"
                or not isinstance(receipt, Mapping) or not isinstance(args, Mapping)):
            return ()
        success = "clicked" if row.tool_name == "browser_click_id" else "verified"
        if receipt.get(success) is not True:
            return ()
        if (not missing and row.tool_name == "browser_select_combobox" and isinstance(selection, str)
                and selection and selection == output.get("selection_id")):
            selected = row.invocation_id
            continue
        target = args.get("element_id")
        if (not source or not missing or not target or receipt.get("element_id") != target
                or not _snapshot_contains(source.output.get("snapshot"), target)
                or _control_inputs(before) != _control_inputs(args)):
            return ()
        # Never use a new field to clear a failure for a different observed
        # field, even if their labels and values coincide.
        if missing != target:
            if validation["code"] not in {"element_not_found", "combobox_not_found"}:
                return ()
            for old in results[:index]:
                saved = old.output if isinstance(old.output, Mapping) else {}
                if saved.get("session_id") == session and _snapshot_contains(saved.get("snapshot"), missing):
                    return ()
        return source.invocation_id, row.invocation_id
    return ()


NATIVE_CLICK_ROLES = frozenset({"button", "link", "checkbox", "radio", "switch", "tab", "menuitem", "gridcell", "option"})


def actionable_browser_control(control: Mapping) -> bool:
    """Transparent selects are operable only when the browser paired a rendered selection."""
    if control.get("disabled") is True:
        return False
    selected = control.get("selected_option_text")
    return control.get("visible") is True or (
        control.get("tag") == "select" and control.get("role") == "combobox"
        and isinstance(selected, str) and bool(selected.strip())
    )


def closed_browser_session(result):
    """Identify the exact tab session ended by a native close receipt."""
    output = result.output
    if (result.tool_name == "browser_close" and result.status == "completed" and isinstance(output, Mapping)
            and output.get("scope") == "session" and output.get("closed_count") == 1):
        return output.get("closed")
    return None


def native_control_tools(control: Mapping) -> dict[str, str]:
    """Operations supported by one observed control, before filtering by the caller's registry."""
    if not actionable_browser_control(control):
        return {}
    actions = {}
    if control.get("label") or control.get("text") or control.get("placeholder"):
        role = control.get("role")
        if role in NATIVE_CLICK_ROLES:
            actions["click"] = "browser_click_id"
        if role == "combobox":
            actions["select"] = "browser_select_combobox"
    if control.get("visible") and control.get("editable"):
        actions["type"] = "browser_type_id"
    return actions


def native_browser_control_priority(control: dict[str, object]) -> int:
    role = control.get("role")
    if not actionable_browser_control(control) or role in {"dialog", "grid", "group", "menu", "listbox", "row"}:
        return 6
    if not (control.get("label") or control.get("text") or control.get("placeholder")):
        return 6
    if control.get("in_interaction_group") is True:
        return 0 if role in {"gridcell", "option"} else 1
    # Background grids can have hundreds of cells. Keep the controls that
    # open or switch interactions above those cells, below the active group.
    if (
        role == "combobox"
        or control.get("expanded") in (True, "true")
        or control.get("in_primary_form") is True
        and (control.get("editable") is True or control.get("native_type") == "submit")
    ):
        return 2
    if role in {"button", "link"} and (
        control.get("aria_controls") or control.get("aria_haspopup") not in (None, "", "false")
    ):
        return 3
    if role in {"gridcell", "option"}:
        return 4
    return 5


def _capture_results(tool_results: object) -> tuple:
    from nullion.tools import ToolResult

    return tuple(
        ToolResult(str(result.get("invocation_id") or ""), str(result.get("tool_name") or ""),
                   str(result.get("status") or ""), result.get("output"),
                   recovered_by=tuple(result.get("recovered_by") or ()))
        if isinstance(result, Mapping) else result
        for result in (tool_results or ())
    )

def repaired_browser_results(tool_results: object) -> tuple:
    """Ignore a correctable failure only after its same-session repair completes."""
    from nullion.tool_repair_contract import tool_repair_kind

    from nullion.workflow_recovery import recovered_failure_ids, result_id
    rows = tuple(tool_results or ())
    recovered = recovered_failure_ids(rows)
    results = tuple(result for result in _capture_results(rows) if result_id(result) not in recovered)
    unresolved = []
    for index, result in enumerate(results):
        kind = tool_repair_kind(result) if result.tool_name in CAPTURE_TOOLS else None
        output = result.output if isinstance(result.output, Mapping) else {}
        session_id = output.get("session_id")
        repaired = False
        if kind and session_id:
            prerequisites = set(output["recovery"].get("required_tool_names") or ())
            for candidate in results[index + 1:]:
                candidate_output = candidate.output if isinstance(candidate.output, Mapping) else {}
                if candidate.status != "completed" or candidate_output.get("session_id") != session_id:
                    continue
                if candidate.tool_name == result.tool_name and not prerequisites:
                    repaired = True
                    break
                prerequisites.discard(candidate.tool_name)
        # Older standalone select receipts lack workflow recovery metadata.
        if result.tool_name == "browser_select_combobox" and not output.get("recovery"):
            repaired = bool(control_repair_ids(results, index, {}))
        if not repaired:
            unresolved.append(result)
    return tuple(unresolved)


def conversation_navigation(store: object, conversation_id: str | None):
    """Return owned navigation evidence only while later browser activity agrees."""
    read_events = getattr(store, "list_conversation_events", None)
    if not conversation_id or not callable(read_events):
        return None
    session_id = None
    for event in reversed(read_events(conversation_id)):
        if event.get("event_type") != "conversation.chat_turn":
            continue
        for result in reversed(event.get("tool_results") or ()):
            if not str(result.get("tool_name") or "").startswith("browser_"):
                continue
            output = result.get("output") or {}
            current_session = output.get("session_id") if isinstance(output, Mapping) else None
            if (result.get("status") == "failed" and current_session
                    and output.get("page_state_preserved") is True):
                if session_id is not None and current_session != session_id:
                    return None
                session_id = current_session
                continue
            if result.get("status") != "completed" or not current_session:
                return None
            if session_id is not None and current_session != session_id:
                return None
            session_id = current_session
            if result.get("tool_name") == "browser_navigate":
                from nullion.tools import ToolResult
                return ToolResult("prior-navigation", "browser_navigate", "completed", dict(output))
    return None


def capture_only_scope(decision: object, tool_results: object = ()) -> bool:
    if not getattr(decision, "valid", False):
        return False
    names = set(getattr(decision, "requested_tool_names", ()) or ()) | set(
        getattr(decision, "required_tool_names", ()) or ())
    # Scope expansion exposes supporting tools as requested_tool_names. The
    # scope receipt retains the model's explicit tools separately.
    for result in reversed(_capture_results(tool_results)):
        if getattr(result, "tool_name", None) != "request_tool_scope":
            continue
        output = getattr(result, "output", None)
        if getattr(result, "status", None) == "completed" and isinstance(output, Mapping):
            exact = set(output.get("explicit_tool_names") or ())
            required = set(getattr(decision, "required_tool_names", ()) or ())
            if exact:
                names = exact | required
        break
    extensions = set(getattr(decision, "requested_artifact_extensions", ()) or ())
    return bool(
        "browser_screenshot" in names
        and not names - CAPTURE_TOOLS
        and not extensions - {".png"}
        and not getattr(decision, "required_embedded_media_extensions", ())
        and ".png" not in (getattr(decision, "excluded_artifact_extensions", ()) or ())
        and getattr(decision, "scheduler_action", "none") == "none"
        and getattr(decision, "skill_pack_action", "none") == "none"
        and not getattr(decision, "connector_app_ids", ())
    )


def completed_capture_paths(decision: object, tool_results: object) -> tuple[str, ...]:
    results = repaired_browser_results(tool_results)
    if not capture_only_scope(decision, results):
        return ()
    if any(r.status != "completed" or r.tool_name not in CAPTURE_TOOLS | {"request_tool_scope"} for r in results):
        return ()
    required = set(getattr(decision, "required_tool_names", ()) or ())
    if not required <= {r.tool_name for r in results}:
        return ()
    return verified_capture_paths(results, decision=decision)


def delivered_capture_paths(decision: object, tool_results: object, final_text: str) -> tuple[str, ...]:
    """Accept a model-declared attachment only when its capture is verified."""
    results = repaired_browser_results(tool_results)
    if getattr(decision, "valid", False) and not capture_only_scope(decision, results):
        return ()
    if any(r.status != "completed" or r.tool_name not in CAPTURE_TOOLS | {"request_tool_scope"} for r in results):
        return ()
    if set(getattr(decision, "required_tool_names", ()) or ()) - {r.tool_name for r in results}:
        return ()
    verified = verified_capture_paths(results, decision=decision)
    if not verified:
        return ()
    from nullion.artifacts import media_candidate_paths_from_text
    declared = {str(path) for path in media_candidate_paths_from_text(final_text)}
    return tuple(path for path in verified if path in declared)



def screenshot_has_visible_pixels(image) -> bool:
    """A uniform or completely transparent raster has no visible source detail."""
    from PIL import Image

    if "A" in image.getbands() or "transparency" in image.info:
        with image.convert("RGBA") as foreground, Image.new("RGBA", image.size, "white") as background:
            with Image.alpha_composite(background, foreground) as flattened, flattened.convert("RGB") as pixels:
                return any(low != high for low, high in pixels.getextrema())
    with image.convert("RGB") as pixels:
        return any(low != high for low, high in pixels.getextrema())



def screenshot_has_source_pixels(image, output: Mapping) -> bool:
    """Viewer chrome is not rendered document content."""
    url = str(output.get("page_url") or "")
    if urlparse(url).path.lower().endswith(".pdf"):
        # The viewer can paint chrome, page edges, and placeholders without
        # rendering document contents. Require an exact-document render.
        digest = output.get("source_pdf_sha256")
        if (output.get("capture_method") != "pdf_page_render" or not isinstance(digest, str)
                or len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest)):
            return False
    return screenshot_has_visible_pixels(image)

def capture_pixels_required(url: object, has_document_content: object) -> bool:
    """Enforce pixels for external documents and pages with no populated DOM."""
    from urllib.parse import urlparse

    parsed = urlparse(str(url or ""))
    return parsed.scheme in {"http", "https"} and (
        parsed.path.lower().endswith(".pdf") or has_document_content is False
    )

def capture_receipt_matches_extent(output: Mapping, extent: object = None, *, image_size=None) -> bool:
    """Compare native mode/pixels with capture state; legacy rows remain readable."""
    recorded = output.get("capture_extent_contract")
    if extent is None:
        extent = recorded
    current = isinstance(extent, str) and extent in {"auto", "viewport", "full_page"}
    actual = output.get("mode")
    if actual is None and recorded is None:
        return True  # Persisted receipts from before the extent contract.
    if not isinstance(actual, str) or actual not in {"viewport", "full_page"}:
        return False
    if current:
        if recorded is not None and recorded != extent:
            return False
        remote = urlparse(str(output.get("page_url") or "")).scheme in {"http", "https"}
        expected = "full_page" if extent == "full_page" else ("viewport" if extent == "viewport" or remote else None)
        if expected is not None and actual != expected:
            return False
    if actual == "viewport" and image_size is not None:
        width, height = output.get("viewport_width"), output.get("viewport_height")
        if (isinstance(width, (int, float)) and isinstance(height, (int, float))
                and (image_size[0] > width + 1 or image_size[1] > height + 1)):
            return False
    return True



def verified_capture_png(path: Path, output: Mapping, extent: object = None) -> bool:
    from nullion.picture_files import open_picture

    try:
        with open_picture(path) as image:
            if image.format != "PNG" or not capture_receipt_matches_extent(output, extent, image_size=image.size):
                return False
            if capture_pixels_required(output.get("page_url"), output.get("has_document_content")):
                return screenshot_has_source_pixels(image, output)
            image.verify()
    except (OSError, ValueError):
        return False
    return True

def verified_capture_paths(tool_results: object, *, decision: object = None) -> tuple[str, ...]:
    """Require a real PNG from the last browser operation in a loaded session."""
    browser_results = [r for r in repaired_browser_results(tool_results) if str(getattr(r, "tool_name", "")).startswith("browser_")]
    if not browser_results:
        return ()
    capture = browser_results[-1]
    if capture.tool_name != "browser_screenshot" or capture.status != "completed":
        return ()
    output = capture.output
    if not isinstance(output, Mapping):
        return ()
    extent = getattr(decision, "browser_capture_extent", None)
    if not capture_receipt_matches_extent(output, extent):
        return ()
    session_id = output.get("session_id")
    parsed_url = urlparse(str(output.get("page_url") or ""))
    if not session_id or parsed_url.scheme not in {"http", "https"} or not parsed_url.hostname:
        return ()
    # Navigation receipts are runtime-owned and must refer to this physical
    # session. A blank capture or one from another request cannot fulfill it.
    preceding = browser_results[:-1]
    navigations = [r for r in preceding if r.tool_name in {"browser_navigate", "browser_open"}]
    if navigations:
        if navigations[-1].status != "completed":
            return ()
        navigation_output = navigations[-1].output
    else:
        # Added by the runtime only after binding a contextual capture to a
        # navigation receipt from this conversation; never a model argument.
        navigation_output = output.get("navigation_receipt")
    if not isinstance(navigation_output, Mapping) or navigation_output.get("session_id") != session_id:
        return ()
    if any(r.status != "completed" or r.tool_name not in CAPTURE_TOOLS for r in preceding):
        return ()
    path = Path(str(output.get("artifact_path") or output.get("path") or ""))
    if not verified_capture_png(path, output, extent):
        return ()
    return (str(path),)

def captured_supplied_page(expected, screenshot) -> bool:
    """Check the capture's URL, including path, query and fragment, before it can become a file."""
    from nullion.plugins.browser_plugin.browser_session import BrowserScreenshotResult

    return isinstance(screenshot, BrowserScreenshotResult) and supplied_page_matches(expected, screenshot.page_url)


def supplied_page_matches(expected, observed) -> bool:
    """Compare the URL returned by the capture itself, without broadening its scope."""
    from httpx import InvalidURL, URL
    from nullion.search_coverage import public_source_url

    if not public_source_url(expected) or not public_source_url(observed):
        return False
    try:
        original, actual = URL(expected), URL(observed)
        # Browsers add a slash to bare HTTP origins.
        return original.copy_with(raw_path=original.raw_path) == actual.copy_with(raw_path=actual.raw_path)
    except (InvalidURL, ValueError):
        return False

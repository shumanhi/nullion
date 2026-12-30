"""Browser plugin — register_browser_tools() entry point.

Usage:
    from nullion.plugins.browser_plugin import register_browser_tools
    register_browser_tools(registry)

Or via environment:
    NULLION_PLUGINS=browser  (picked up by the runtime bootstrap)

Backend selection (NULLION_BROWSER_BACKEND):
    auto        — default: attach to existing Chrome if running, otherwise
                  auto-launch Chrome/Brave/Edge; reconnect before offering headless recovery
    cdp         — attach to already-running Chrome (--remote-debugging-port=9222)
    playwright  — always use Playwright headless Chromium
"""
from __future__ import annotations

import os
from typing import Callable, Mapping

from nullion.plugins.browser_plugin.browser_observation import (
    DEFAULT_ACTION_OBSERVATION_SECONDS,
    MAX_ACTION_OBSERVATION_SECONDS,
)
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy, get_default_policy
from nullion.plugins.browser_plugin.browser_reads import LinkSourceRecords, PageContextMatch
from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
from nullion.plugins.browser_plugin.browser_tools import BrowserTools, BROWSER_ITEM_FIELDS, MAX_VIEW_PRESSES
from nullion.plugins.browser_plugin.crawl4ai_records import RenderedDetailSchema, RenderedItemSchema
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec


def _make_spec(
    name: str,
    description: str,
    *,
    risk: ToolRiskLevel = ToolRiskLevel.MEDIUM,
    side_effect: ToolSideEffectClass = ToolSideEffectClass.READ,
    requires_approval: bool = False,
    timeout: int = 30,
    timeout_seconds_for_arguments: Callable[[Mapping[str, object]], float | None] | None = None,
    input_schema: dict[str, object] | None = None,
    continuation_tools: tuple[str, ...] = (),
    source_artifact_extensions: tuple[str, ...] = (),
    source_artifact_only: bool = False,
    capability_tags: tuple[str, ...] = (),
    observation_setup_tools: tuple[str, ...] = (),
    observation_requires_setup: bool = False,
    observation_setup_arguments: dict[str, object] | None = None,
    observation_repair_parameters: tuple[str, ...] = (),
    observation_inline_setup_tools: tuple[str, ...] = (),
    context_argument_bindings: tuple[tuple[str, str], ...] = (),
    discovery_parameters: tuple[str, ...] = (),
    delegated_tools: tuple[str, ...] = (),
    independent_batch: tuple[str, str] | tuple[()] = (),
    batch_item_required_fields: tuple[str, ...] = (),
    batch_item_recovery_fields: tuple[str, ...] = (),
    independent_batch_validator=None,
    code_mode_allowed: bool | None = None,
    code_mode_observation_tools: tuple[str, ...] = (),
    output_fields: Mapping[str, tuple[str, ...]] | None = None,
    code_mode_ui_interaction: bool = False,
    research_observation: Callable[[Mapping[str, object], ToolResult | None], bool] | None = None,
) -> ToolSpec:
    return ToolSpec(
        name=name,
        code_mode_allowed=code_mode_allowed,
        code_mode_observation_tools=code_mode_observation_tools,
        output_fields=output_fields,
        code_mode_ui_interaction=code_mode_ui_interaction,
        description=description,
        risk_level=risk,
        side_effect_class=side_effect,
        requires_approval=requires_approval,
        timeout_seconds=timeout,
        timeout_seconds_for_arguments=timeout_seconds_for_arguments,
        input_schema=input_schema,
        continuation_tools=continuation_tools,
        source_artifact_extensions=source_artifact_extensions,
        source_artifact_only=source_artifact_only,
        capability_tags=capability_tags,
        observation_setup_tools=observation_setup_tools,
        observation_requires_setup=observation_requires_setup,
        observation_setup_arguments=observation_setup_arguments,
        observation_repair_parameters=observation_repair_parameters,
        observation_inline_setup_tools=observation_inline_setup_tools,
        context_argument_bindings=context_argument_bindings,
        discovery_parameters=discovery_parameters,
        delegated_tools=delegated_tools,
        independent_batch=independent_batch,
        batch_item_required_fields=batch_item_required_fields,
        batch_item_recovery_fields=batch_item_recovery_fields,
        independent_batch_validator=independent_batch_validator,
        research_observation=research_observation,
    )


def _object_schema(
    properties: dict[str, object],
    *,
    required: list[str] | None = None,
) -> dict[str, object]:
    return {
        "type": "object",
        "properties": {
            **properties,
            "session_id": {
                "type": "string",
                "description": "Optional browser session id. Omit for the current workspace browser session.",
            },
        },
        "required": required or [],
        "additionalProperties": False,
    }


_BROWSER_TARGET_PROPERTIES: dict[str, object] = {
    "selector": {"type": "string", "description": "An observed CSS selector or supported Playwright locator expression. Put human-readable names in name, text, or label."},
    "label": {"type": "string", "description": "Accessible label text for the element or field."},
    "placeholder": {"type": "string", "description": "Placeholder text for an input field."},
    "role": {"type": "string", "description": "ARIA role such as button, textbox, link, combobox, or option."},
    "name": {"type": "string", "description": "Accessible name used with role, or visible name fallback."},
    "text": {"type": "string", "description": "Visible text for a clickable element."},
}

_OUTCOME_LANDMARK_PROPERTIES = {
    "ready_text": {"type": "string", "minLength": 1, "maxLength": 200},
    "ready_selector": {"type": "string", "minLength": 1, "maxLength": 500,
                       "description": "CSS selector for a visible result region or committed form field."},
    "ready_contains": {"type": "string", "minLength": 1, "maxLength": 200,
                       "description": "Require this text inside ready_selector."},
    "ready_value": {"type": "string", "maxLength": 200,
                    "description": "Require the exact value of the form field matched by ready_selector."},
    "ready_url": {"type": "string", "minLength": 1, "maxLength": 1500,
                  "description": "Exact observed URL or same-origin absolute path expected after the action."},
}
_OUTCOME_LANDMARK = {
    "type": "object", "additionalProperties": False,
    "oneOf": [{"required": [key]} for key in ("ready_text", "ready_selector", "ready_url")],
    "dependentRequired": {"ready_contains": ["ready_selector"], "ready_value": ["ready_selector"]},
    "properties": _OUTCOME_LANDMARK_PROPERTIES,
}

_ACTION_RECORDS = LinkSourceRecords.model_json_schema()
_ACTION_RECORDS.pop("$defs", None)
_ACTION_RECORDS["properties"]["context"]["items"] = PageContextMatch.model_json_schema()

_DETAIL_SCHEMA = RenderedDetailSchema.model_json_schema()
_DETAIL_SCHEMA["properties"]["fields"] = _DETAIL_SCHEMA.pop("$defs")["DetailFields"]
_ITEM_SCHEMA = RenderedItemSchema.model_json_schema()

_OBSERVE_AFTER = {
    "type": "object", "additionalProperties": False,
    "description": (
        "Listen before the action and capture its resulting controls and text in this tab. "
        "For asynchronous lookups, prefer ready_any with visible result, explicit empty, or error "
        "landmarks. Include a scoped text or committed field value if a default page could otherwise match. "
        "When the next view is unknown, pass {} to capture its rendered state without guessing "
        "a selector or text. Use a specific landmark when you know it. "
        "A network receipt alone does not verify the requested result. "
        "Use verify_records with known result selectors to capture compact, verified rows after the action."
    ),
    "not": {"anyOf": [{"required": [first, second]}
                     for index, first in enumerate(("ready_text", "ready_selector", "ready_url", "ready_any"))
                     for second in ("ready_text", "ready_selector", "ready_url", "ready_any")[index + 1:]]},
    "dependentRequired": _OUTCOME_LANDMARK["dependentRequired"],
    "if": {"required": ["verify_records"]},
    "then": {"anyOf": [{"required": [key]} for key in ("ready_text", "ready_selector", "ready_url", "ready_any")]},
    "properties": {
        **_OUTCOME_LANDMARK["properties"],
        "ready_any": {"type": "array", "items": _OUTCOME_LANDMARK, "minItems": 1, "maxItems": 4},
        "timeout_seconds": {"type": "number", "minimum": 0.1, "maximum": MAX_ACTION_OBSERVATION_SECONDS,
                            "default": DEFAULT_ACTION_OBSERVATION_SECONDS,
                            "description": "Maximum wait for outcome evidence. Returns as soon as it appears."},
        "max_elements": {"type": "integer", "minimum": 1, "maximum": 250},
        "verify_records": _ACTION_RECORDS,
    },
}


def _observes_after(arguments, result):
    observation = arguments.get("observe_after")
    return (isinstance(observation, dict)
            and (result is None or (
                result.output.get("observation_status") == "completed"
                and (result.output.get("observation_readiness") or {}).get("verified") is True
                and (not observation.get("verify_records") or bool(result.output.get("verified_pages")))
            )))


def _observed_action_timeout(arguments):
    plan = arguments.get("observe_after")
    if isinstance(plan, dict):
        # Dispatch and capture have their own bounds. Leave room for a
        # responsive page to finish as soon as the requested landmark appears.
        return 18 + float(plan.get("timeout_seconds", DEFAULT_ACTION_OBSERVATION_SECONDS))
    return None


def register_browser_tools(
    registry: ToolRegistry,
    *,
    policy: BrowserPolicy | None = None,
    model_client_getter=None,
) -> None:
    """Register all browser_* tools into the given ToolRegistry.

    Picks the backend from NULLION_BROWSER_BACKEND env var (default: playwright).
    """
    backend_name = os.environ.get("NULLION_BROWSER_BACKEND", "auto").lower()

    if backend_name == "cdp":
        from nullion.plugins.browser_plugin.backends.cdp_backend import CDPBackend
        backend = CDPBackend()
    elif backend_name == "playwright":
        from nullion.plugins.browser_plugin.backends.playwright_backend import PlaywrightBackend
        backend = PlaywrightBackend()
    else:  # "auto" or anything unrecognised
        from nullion.plugins.browser_plugin.backends.auto_backend import AutoBackend
        backend = AutoBackend()

    from nullion.plugins.browser_plugin.backends.session_recovery import SessionRecoveryBackend
    backend = SessionRecoveryBackend(backend)
    pool = BrowserSessionPool()
    effective_policy = policy or get_default_policy()
    tools = BrowserTools(backend=backend, pool=pool, policy=effective_policy,
                         model_client_getter=model_client_getter)
    registry.mark_plugin_installed("browser_plugin")
    registry.register_cleanup_hook(tools.close_tracked_sessions, group="browser_plugin", resumable_resource=tools)
    from nullion.plugins.browser_plugin.browser_reads import (
        BROWSER_CONNECT_SECONDS, LISTING_EXTRACTION_BUDGET_SECONDS, MAX_PAGE_READ_BATCH, PAGE_READ_TIMEOUT_SECONDS,
        PageRead, can_batch_read_plan, page_read_batch_schema, reusable_text_pages,
    )
    from .browser_research import LinkPreviewRequest, SitemapRequest, discover_sitemap, preview_links

    registry.register(
        _make_spec(
            "browser_discover_urls",
            "Discover candidate public page URLs from a same-site XML sitemap without opening the listed pages. "
            "Use a known public site origin or sitemap URL, with optional pattern and ranking query. "
            "Use browser_read_pages on relevant candidates to verify their actual contents.",
            risk=ToolRiskLevel.LOW, capability_tags=("web",), timeout=15,
            input_schema=SitemapRequest.model_json_schema(),
            continuation_tools=("browser_read_pages",),
        ),
        lambda invocation: discover_sitemap(invocation, effective_policy),
    )
    registry.register(
        _make_spec(
            "browser_preview_links",
            "Fetch titles and descriptions for exact, previously observed public candidate URLs. Rank them by an "
            "optional query before opening the relevant pages with browser_read_pages. Previews are navigation clues; "
            "they do not verify page-body claims, ticket availability, or prices.",
            risk=ToolRiskLevel.LOW, capability_tags=("web",), timeout=20,
            input_schema=LinkPreviewRequest.model_json_schema(),
            continuation_tools=("browser_read_pages",),
        ),
        lambda invocation: preview_links(invocation, effective_policy),
    )
    registry.register(
        _make_spec(
            "browser_read_pages",
            "Read rendered pages in the user's browser. Batch independent URLs with independent_pages=true, "
            f"{MAX_PAGE_READ_BATCH} at most. read_kind=text returns the page text. Set expected_heading only for read_kind=detail. "
            "Omit url for the current tab alone. "
            "Separate dependent or state-changing steps. "
            "Use read_kind=text for general reads, summaries and filtering. The default selector is body. "
            "For long pages give research_query or an observed section_heading. Inspect retained text before "
            "rereading. Use observed_title and observed_text when present. Cite reused_from at its original row. "
            "Use detail for comparisons of observed item URLs, retaining queries and redirects. "
            "In code_mode return each title, price if present, "
            "observed_text and source_page_url. Check variant and price against observed_text. "
            "For items with known selectors supply item_schema. For unfamiliar public items or detail pages "
            "layout_goal can learn one layout per batch. Virtual lists require virtual_scroll.container_selector "
            "and item_schema with title and URL. To report filtered rows set verify_records, control values "
            "and required fields such as title and price_text. Use observed readiness criteria for dynamic "
            "results. Without them do not infer applied filters or absence. Complete heading_coverage with "
            "zero headings means none in that scope. A document title is distinct from a visible heading. "
            "Follow exact captured URLs. For an observed link label with no URL, give follow_link_text "
            "with its source URL. Batch independent destinations with independent_pages=true. "
            "Use retain_link_source only when also preserving overview rows with observed selectors. "
            "Headings and plain text are not links. No form submission, "
            "screenshots or files. Request browser controls if interaction is necessary. "
            "Use listing for linked titles at explicit URLs. Batch independent pages. Copy listing_outcome_ids "
            "when available. Listing defaults to six per page. Read underlying stories for updates. "
            "Stop when the requested evidence is sufficient.",
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.READ,
            timeout=PAGE_READ_TIMEOUT_SECONDS + BROWSER_CONNECT_SECONDS + LISTING_EXTRACTION_BUDGET_SECONDS,
            capability_tags=("web",),
            delegated_tools=("browser_navigate", "browser_wait_for", "browser_extract_text", "browser_extract_items", "browser_extract_detail"),
            continuation_tools=("browser_snapshot", "browser_navigate", "browser_extract_text", "browser_run_task"),
            context_argument_bindings=(("session_id", "browser_session_id"),),
            independent_batch=("pages", "independent_pages"),
            batch_item_required_fields=("url",),
            batch_item_recovery_fields=tuple(key for key in PageRead.model_fields if key != "read_kind"),
            independent_batch_validator=lambda arguments, principal_id: can_batch_read_plan(
                tools, arguments, principal_id),
            code_mode_allowed=True,
            input_schema=page_read_batch_schema(),
            output_fields={"documents[]": ("url", "document_title", "text"), "documents[].links[]": ("text", "url"),
                           "items[]": ("title", "url", "compact_text", "source_page_url"),
                           "pages[]": ("page_url", "status", "error")},
        ),
        tools.browser_read_pages,
    )
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserInputQuestion, browser_use_available, browser_task_handler
    if model_client_getter is not None and browser_use_available():
        registry.register(
            _make_spec(
                "browser_run_task",
                ("Complete multi-step website tasks. Prefer lightweight readers for simple lookups. When several fields or clicks are needed, use execution_kind=adaptive_interaction with the whole task and max_steps. Use native_controls for one known click. "
                 "For a live tracking probe, use a dedicated source read such as browser_extract_items with an observed section and compact fields; this controller is discovery only. "
                 "After native_controls, use browser_click_id or browser_select_combobox with observe_after for the result. Prefer lightweight readers such as browser_read_pages, web_fetch and web_search for known URLs and public-page research. Request browser_run_task in both tool_names and required_tool_names to delegate. Select this tool by exact name in both tool_names and required_tool_names through request_tool_scope when a native-control or adaptive interaction is needed. Public text lookups use lightweight readers. If a dynamic workflow needs delegation later, request its exact required scope then. This tool captures PNG screenshots as internal evidence together with grounded observations and unknown requirements. Screenshots are delivered only when the typed task scope requests PNG attachments; otherwise return the findings as text. It fulfills requested screenshot capture without browser_screenshot. In Auto/CDP mode it uses the configured managed browser and its existing login. If the configured browser cannot be reached, report the connection failure and preserve the existing browser. When the current capture includes an observed link to the intended results, read its exact URL directly with browser_read_pages before trying adaptive interaction or clicking its label. Explicit Playwright mode uses separate workspace-owned browser state and cannot borrow a managed-browser login. For an explicitly requested visual navigation task with screenshots, scope this tool; do not require a separate capture tool. Reuses the configured model. Use browser_read_pages first for readable pages and comparisons of known URLs. When a registered recipe establishes stable controls, use a verified code_mode sequence of the scoped native browser tools. Check each prerequisite and the resulting page. If an input is missing, use execution_kind=clarify with the exact observed prerequisite before opening the interactive form. Stop the sequence at an unknown state. Delegate when the answer depends on values that must be set on the page; do not turn every comparison into a full visual workflow. Do not duplicate the same form workflow with a long low-level tool sequence before delegating it. For long pages, use captured-text query search to locate required rows. A verified no-result condition within the user's exact constraints is an outcome; do not broaden to different locations or constraints without permission. For readable public pages, use navigation and structured extraction directly; do not start a full visual worker just to read ordinary text or collect image URLs. When a visual workflow genuinely needs multiple sources, use one coherent multi-page objective rather than separate full workers for each source. Stop when the requested observations are captured and avoid optional detail exploration. Delegate only outcomes needed for the original user objective; do not make extra detail or a preferred intermediate source mandatory. For open-ended research, choose accessible, substantiated candidates before deep exploration; replace a blocked optional candidate instead of exhausting full workers on it. Preserve subjects and sources explicitly required by the user. Does not book or purchase. The adaptive worker may take several minutes."),
                risk=ToolRiskLevel.MEDIUM, side_effect=ToolSideEffectClass.WRITE, timeout=650,
                research_observation=lambda arguments, result: arguments.get("execution_kind", "read") in (
                    "read", "native_controls", "adaptive_interaction"),
                continuation_tools=("browser_read_pages", "browser_run_task", "web_search", "web_fetch"),
                source_artifact_extensions=(".png",),
                delegated_tools=("browser_navigate", "browser_wait_for", "browser_extract_text", "browser_extract_items", "browser_extract_detail"),
                discovery_parameters=("max_steps",),
                capability_tags=("source_step_context", "explicit_scope_only", "required_scope_only"),
                # The native handler performs its own request-bound read
                # preflight before adaptive interaction. An outer Code Mode
                # prerequisite would reject the call before that read can run.
                input_schema={"type": "object", "properties": {
                    "task": {"type": "string", "description": "Structured browser objective with constraints and expected observations"},
                    "url": {"type": "string", "description": "HTTP/HTTPS target page"},
                    "max_steps": {"type": "integer", "minimum": 1, "maximum": 30,
                        "description": "Browser actions the worker may take. Set it above 1 only to hand the worker a task with several actions. Omit it for a read or a single click."},
                    "read_urls": {"type":"array","maxItems":MAX_PAGE_READ_BATCH,"uniqueItems":True,"items":{"type":"string"},
                        "description":"For a read objective involving multiple sources, include every required source URL here. The distinct count includes url. These pages must be independent; dependent navigation needs separate calls."},
                    "independent_pages": {"type":"boolean","default":False,
                        "description":"True only when the listed read_urls can be read independently; required for multiple sources in one read invocation."},
                    "execution_kind": {"type":"string","enum":["read","native_controls","adaptive_interaction","clarify"],"default":"read",
                        "description":"Read is for text-only research. Adaptive interaction completes a task that needs several actions, such as setting a date and a quantity and reading the results. Native_controls opens a user-supplied or discovered exact URL, waits for the relevant landmark and returns live control IDs for one known click or selection. Pass the returned session_id when acting on that target. If the URL is unknown, discover it first."},
                    "ready_text": {"type":"string","minLength":1,"maxLength":200,
                        "description":"Visible landmark for the primary native read or native control capture. This condition never starts an adaptive worker."},
                    "ready_selector": {"type":"string","minLength":1,"maxLength":500,
                        "description":"Observed selector for the primary native read or native control capture. This condition never starts an adaptive worker."},
                    "user_input": BrowserInputQuestion.model_json_schema(),
                    "fills_cart": {"type":"boolean","default":False,
                        "description":"True only if the user asked to put something in a cart or basket, or to change one. Looking up a price, stock, dates or delivery is not that. Without it, nothing is added to a cart."},
                    "interaction_reason": {"type":"string","minLength":1,"maxLength":1000,
                        "description":"Required for adaptive_interaction. Name the values that must be set or the controls that must be used to get the answer; more research alone is not sufficient."}},
                    "required": ["task", "url"], "additionalProperties": False},
            ), browser_task_handler(model_client_getter, effective_policy, mode_getter=tools.session_browser_mode,
                                    connection_getter=tools.session_browser_connection,
                                    read_preflight=tools.browser_task_read_preflight, read_policy=tools._read_first_policy,
                                    native_controls=tools.browser_task_native_controls),
        )

    registry.register(
        _make_spec(
            "browser_open",
            "Open or focus the configured browser; omit mode normally. Headless recovery requires a verified user selection. Retry its configured connection first. If recovery_options are returned, ask numbered choices and wait for the user. Public-page work may need no login, while account work may require restoring the configured session. The headless choice applies only to this task, preserves other tasks and the configured browser, and does not inherit its login.",
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.READ,
            timeout=20,
            input_schema=_object_schema({"mode": {"type": "string", "enum": ["configured", "headless"], "description": "Omit normally. Explicit headless recovery requires the user to choose it first; do not assume every task needs login."},
                "retention_request_evidence": {"type":"string","minLength":1,"maxLength":2000,"description":"Required for keep_open=true: quote the current user's explicit request to leave the browser open for handoff or follow-up. Tool names in a research instruction do not establish a handoff request."},
                "keep_open": {"type": "boolean", "default": False, "description": "True only when the user explicitly wants the browser context left open for follow-up. Retains this conversation's session until browser_close, /stop or shutdown. Ordinary research tabs close when the request finishes."}}),
        ),
        tools.browser_open,
    )
    registry.register(
        _make_spec(
            "browser_navigate",
            "Use the configured agent browser backend to open an HTTP/HTTPS URL or a local HTML file in this workspace. A successful navigation confirms the document opened. Dynamic results may still be loading; use ready_selector or ready_text on the read.",
            risk=ToolRiskLevel.MEDIUM,
            side_effect=ToolSideEffectClass.READ,
            timeout=30,
            observation_setup_arguments={"then_press": {
                "type": "array", "minItems": 1, "maxItems": MAX_VIEW_PRESSES,
                "items": {"type": "object", "minProperties": 1, "additionalProperties": False, "properties": {
                    key: {"type": "string", "minLength": 1}
                    for key in ("selector", "label", "placeholder", "role", "name", "text")}}}},
            context_argument_bindings=(("session_id", "browser_session_id"),),
            continuation_tools=(
                "web_search",
                "web_fetch",
                "browser_run_task",
                "browser_snapshot",
                "browser_extract_text",
                "browser_extract_items",
                "browser_extract_detail",
                "browser_click_element",
                "browser_type_field",
                "browser_wait_for",
                "browser_assert_page_state",
                "browser_screenshot",
                "browser_image_collect",
            ),
            code_mode_allowed=True,
            input_schema=_object_schema(
                {
                    "url": {
                        "type": "string",
                        "description": "HTTP/HTTPS URL, or a local HTML file path/file URL inside this workspace.",
                    },
                    "retention_request_evidence": {"type":"string","minLength":1,"maxLength":2000,"description":"Required for keep_open=true: quote the current user's explicit request to leave this page open for handoff or follow-up."},
                    "keep_open": {"type": "boolean", "default": False, "description": "True only for an explicit request to leave this page open for follow-up; preserves its state for this conversation until browser_close, /stop or shutdown. Omit for ordinary research."}
                },
                required=["url"],
            ),
        ),
        tools.browser_navigate,
    )
    registry.register(
        _make_spec(
            "browser_click",
            "Click an element by selector. Prefer browser_click_element for QA/navigation. Set observe_after for an interactive lookup.",
            risk=ToolRiskLevel.MEDIUM,
            side_effect=ToolSideEffectClass.WRITE,
            requires_approval=False,
            timeout=15,
            timeout_seconds_for_arguments=_observed_action_timeout,
            code_mode_allowed=True,
            code_mode_ui_interaction=True,
            research_observation=_observes_after,
            input_schema=_object_schema(
                {
                    "selector": {
                        "type": "string",
                        "description": "CSS selector for the element to click, such as button[type=submit] or [aria-label='Search'].",
                    },
                    "observe_after": _OBSERVE_AFTER,
                },
                required=["selector"],
            ),
        ),
        tools.browser_click,
    )
    registry.register(
        _make_spec(
            "browser_click_element",
            "Click an observed element_id or a semantic page target. Use text or role/name for option labels, "
            "never paste visible labels into selector. Set observe_after to capture the result in the same tab.",
            risk=ToolRiskLevel.MEDIUM,
            side_effect=ToolSideEffectClass.WRITE,
            requires_approval=False,
            timeout=15,
            timeout_seconds_for_arguments=_observed_action_timeout,
            code_mode_allowed=True,
            code_mode_ui_interaction=True,
            research_observation=_observes_after,
            input_schema=_object_schema({**_BROWSER_TARGET_PROPERTIES,
                "element_id": {"type": "string", "description": "Stable element ID from the current tab snapshot."},
                "observe_after": _OBSERVE_AFTER}),
        ),
        tools.browser_click_element,
    )
    registry.register(
        _make_spec(
            "browser_type",
            "Type text into a field identified by a CSS or Playwright selector. Prefer browser_type_field for QA/navigation.",
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.WRITE,
            timeout=10,
            code_mode_allowed=True,
            code_mode_ui_interaction=True,
            input_schema=_object_schema(
                {
                    "selector": {"type": "string", "description": "CSS selector for the input or editable element."},
                    "text": {"type": "string", "description": "Text to type into the selected element."},
                },
                required=["selector", "text"],
            ),
        ),
        tools.browser_type,
    )
    registry.register(
        _make_spec(
            "browser_type_field",
            "Type text into a field using semantic page targets: label, placeholder, role/name, or selector. Prefer this over raw CSS for QA/navigation.",
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.WRITE,
            timeout=15,
            code_mode_allowed=True,
            code_mode_ui_interaction=True,
            input_schema=_object_schema(
                {
                    **{key: value for key, value in _BROWSER_TARGET_PROPERTIES.items() if key != "text"},
                    "text": {"type": "string", "description": "Text to type into the matched field."},
                },
                required=["text"],
            ),
        ),
        tools.browser_type_field,
    )
    registry.register(
        _make_spec(
            "browser_snapshot",
            "Inspect the current page and return visible interactive elements with stable element_id values for reliable follow-up actions. "
            "After a text-only read, pass its observed URL to open that page in the action session. "
            "If the expected UI renders asynchronously, supply ready_text or ready_selector and act on a matching element_id. "
            "embedded_documents provides exact URLs for visible nested frames, with active_document or declared_source provenance. "
            "Read a relevant frame URL when its contents are needed. A declared source only describes the frame's markup. "
            "Read page_text_excerpt for prerequisites and instructions before following a link to an interactive form. "
            "marked_items lists entries whose condition the page states only in its markup. Compare state_note, state_class and controls between entries. An entry without a note is not thereby open, and marked_items_omitted counts entries left out. "
            "Ask for any missing user input as soon as the current page establishes it. "
            "For a multi-step lookup, capture the observed form, calendar, or visible control by selector instead of inspecting full-page snapshots repeatedly. "
            "Check source-reported constraints for the exact requested inputs before advancing. A disabled native choice can establish why a lookup cannot proceed. "
            "heading_links are exact URLs from visible linked headings. When reading multiple independent details, "
            "batch their captured URLs with browser_read_pages before considering click and back navigation. "
            "A link to a destination is not evidence that the destination is open. Follow observed links and verify the destination URL "
            "and actual controls before claiming a requested form or control is ready. If elements are omitted, inspect retained evidence "
            "or use browser_find rather than assuming the missing controls exist or are absent.",
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.READ,
            timeout=10,
            continuation_tools=(
                "browser_read_pages",
                "browser_click_id",
                "browser_type_id",
                "browser_screenshot",
                "browser_click_element",
                "browser_type_field",
                "browser_wait_for",
                "browser_assert_page_state",
            ),
            observation_setup_tools=("browser_navigate", "browser_wait_for"),
            observation_inline_setup_tools=("browser_wait_for",),
            observation_repair_parameters=("ready_selector", "ready_text"),
            observation_requires_setup=True,
            code_mode_allowed=True,
            input_schema=_object_schema(
                {
                    "url": {"type": "string", "minLength": 1, "maxLength": 4000,
                        "description": "Optional observed HTTP/HTTPS page URL to open in this action session before capturing controls."},
                    "selector": {"type": "string", "minLength": 1, "maxLength": 500,
                        "description": "Capture one observed visible region or native control and its available or disabled options."},
                    "ready_selector": {"type": "string", "minLength": 1, "maxLength": 500, "description": "Observed source-content selector to wait for before each read and background poll."},
                    "ready_text": {"type": "string", "minLength": 1, "maxLength": 200, "description": "Observed stable source-content label to wait for before each read and background poll."},
                    "max_elements": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 250,
                        "description": "Maximum number of visible interactive elements to return. Defaults to 120.",
                    }
                }
            ),
        ),
        tools.browser_snapshot,
    )
    registry.register(
        _make_spec(
            "browser_extract_items",
            (
                "Extract compact structured item rows from the current rendered page, including direct hrefs, "
                "visible title/text, image URLs, numeric snippets, enclosing section labels, and coverage. "
                "For section-based monitoring, scope to that verified region and inspect coverage; a ranked subset does not prove absence. "
                "A complete, nonempty collection in a visible selector or section_heading verifies readiness. "
                "For dynamic results or a collection that can legitimately be empty, wait on an observed results landmark with ready_selector or ready_text. "
                "When a scope is missing or truncated, available_scopes contains selectors observed in this DOM with example text. "
                "Select a relevant observed scope and test it; do not guess a page landmark or save a truncated collection as complete. "
                "For bounded live observations use fields to return only needed titles and stable URLs, without rich image/price data. "
                "This dedicated READ tool can be repeated by live trackers; arbitrary JavaScript cannot. "
                "Prefer this over browser_snapshot when "
                "building artifacts from lists, tables, cards, search results, or listings."
            ),
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.READ,
            timeout=10,
            observation_setup_tools=("browser_navigate", "browser_wait_for"),
            observation_inline_setup_tools=("browser_wait_for",),
            observation_requires_setup=True,
            observation_repair_parameters=("selector", "ready_selector", "ready_text"),
            context_argument_bindings=(("session_id", "browser_session_id"),),
            continuation_tools=("browser_extract_detail", "browser_run_js", "browser_image_collect"),
            code_mode_allowed=True,
            input_schema=_object_schema(
                {
                    "ready_selector": {"type": "string", "minLength": 1, "maxLength": 500,
                        "description": "Observed results-content selector that must become visible before extracting rows."},
                    "ready_text": {"type": "string", "minLength": 1, "maxLength": 200,
                        "description": "Observed stable results-content text to wait for before extracting rows."},
                    "fields": {
                        "type": "array", "minItems": 1, "maxItems": len(BROWSER_ITEM_FIELDS), "uniqueItems": True,
                        "items": {"type": "string", "enum": list(BROWSER_ITEM_FIELDS)},
                        "description": "Optional item projection. For small article observations choose title and canonical_url. Live tracker observations retain a stable item URL when available. Section membership and source indices remain present; coverage is never changed by projection. Omit for the full item rows.",
                    },
                    "item_schema": _ITEM_SCHEMA,
                    "max_items": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 100,
                        "description": "Maximum compact item rows to return. Defaults to 30.",
                    },
                    "section_heading": {
                        "type": "string",
                        "description": "Exact visible heading of the section to read, in any language. Includes its item links and section context without requiring CSS.",
                    },
                    "selector": {
                        "type": "string",
                        "description": "Optional native CSS selector (document.querySelectorAll) limiting extraction to a result/list/table region. Playwright text pseudo-selectors are not CSS. Prefer section_heading for a labeled section.",
                    },
                }
            ),
        ),
        tools.browser_extract_items,
    )
    registry.register(
        _make_spec(
            "browser_extract_detail",
            (
                "Read one authoritative record and current control counts. For form/navigation work, inspect "
                "browser_snapshot and follow observed links to actual controls; mentions alone do not establish the target state. "
                "Use detail_schema with observed selectors to read structured fields on a detail page or reuse them in a monitor. "
                "Without selectors, the default detail extraction discovers visible product, booking, venue, or event facts; "
                "do not use browser_run_js output as verified record evidence."
            ),
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.READ,
            timeout=10,
            continuation_tools=("browser_assert_page_state", "browser_snapshot", "browser_find", "browser_navigate",
                "browser_click_element", "browser_click_id", "browser_image_collect", "browser_screenshot"),
            observation_setup_tools=("browser_navigate", "browser_wait_for"),
            observation_inline_setup_tools=("browser_wait_for",),
            observation_repair_parameters=("ready_selector", "ready_text"),
            observation_requires_setup=True,
            code_mode_allowed=True,
            input_schema=_object_schema(
                {
                    "ready_selector": {"type": "string", "minLength": 1, "maxLength": 500, "description": "Observed source-content selector to wait for before each read and background poll."},
                    "ready_text": {"type": "string", "minLength": 1, "maxLength": 200, "description": "Observed stable source-content label to wait for before each read and background poll."},
                    "detail_schema": _DETAIL_SCHEMA,
                    "selector": {
                        "type": "string",
                        "description": (
                            "Optional CSS selector limiting extraction to the verified detail region. "
                            "Use the same scope as browser_assert_page_state when one is available."
                        ),
                    }
                }
            ),
        ),
        tools.browser_extract_detail,
    )
    registry.register(
        _make_spec(
            "browser_click_id",
            "Click a visible element_id from the current page capture. For interactive lookups, set observe_after to read the resulting state in the same tab as part of this action. "
            "If the result snapshot shows a relevant embedded_documents entry, follow its exact URL to read that document.",
            risk=ToolRiskLevel.MEDIUM,
            side_effect=ToolSideEffectClass.WRITE,
            requires_approval=False,
            timeout=10,
            timeout_seconds_for_arguments=_observed_action_timeout,
            code_mode_allowed=True,
            code_mode_ui_interaction=True,
            research_observation=_observes_after,
            input_schema=_object_schema(
                {
                    "element_id": {
                        "type": "string",
                        "description": "Stable element_id returned by browser_snapshot.",
                    },
                    "observe_after": _OBSERVE_AFTER,
                },
                required=["element_id"],
            ),
        ),
        tools.browser_click_id,
    )
    registry.register(
        _make_spec(
            "browser_type_id",
            "Type into an editable page element by element_id from browser_snapshot and verify the field value changed.",
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.WRITE,
            timeout=10,
            code_mode_allowed=True,
            code_mode_ui_interaction=True,
            input_schema=_object_schema(
                {
                    "element_id": {
                        "type": "string",
                        "description": "Stable element_id returned by browser_snapshot.",
                    },
                    "text": {"type": "string", "description": "Text to enter into the field."},
                    "clear": {
                        "type": "boolean",
                        "description": "Clear the existing value before typing. Defaults to true.",
                    },
                },
                required=["element_id", "text"],
            ),
        ),
        tools.browser_type_id,
    )
    registry.register(
        _make_spec(
            "browser_select_combobox",
            "Fill a combobox and activate a visible option. Set observe_after to capture the result in the same tab, including when the input clears. An option_activated receipt requires reading the resulting state.",
            risk=ToolRiskLevel.MEDIUM,
            side_effect=ToolSideEffectClass.WRITE,
            requires_approval=False,
            timeout=15,
            timeout_seconds_for_arguments=_observed_action_timeout,
            code_mode_allowed=True,
            code_mode_ui_interaction=True,
            research_observation=_observes_after,
            input_schema=_object_schema(
                {
                    "element_id": {
                        "type": "string",
                        "description": "Optional stable element_id returned by browser_snapshot.",
                    },
                    "label": {"type": "string", "description": "Accessible label for the combobox."},
                    "placeholder": {"type": "string", "description": "Placeholder text for the combobox."},
                    "name": {"type": "string", "description": "Name attribute for the combobox."},
                    "query": {"type": "string", "description": "Text to type into the combobox."},
                    "expected_text": {
                        "type": "string",
                        "description": "Expected selected option/value. Defaults to query.",
                    },
                    "observe_after": _OBSERVE_AFTER,
                },
                required=["query"],
            ),
        ),
        tools.browser_select_combobox,
    )
    registry.register(
        _make_spec(
            "browser_extract_text",
            (
                "Extract visible text and a bounded index of exact visible links from the page or a CSS region. "
                "When heading_coverage confirms a complete empty heading list, report that no visible h1–h3 heading "
                "was found in the captured scope. The document title is separate. Reuse the title, headings "
                "and links from this receipt before requesting another browser observation. "
                "For candidate recommendations, comparisons and ordering/booking links, prefer browser_read_pages "
                "or browser_extract_items/detail so record boundaries and hrefs stay together. Use observed direct "
                "links in the answer. Discovery labels do not establish specific items, prices or inventory; read "
                "the relevant detail before claiming those facts. "
                "When the result depends on which option has an enabled control, pass the CSS row_selector inside "
                "the observed results region. This returns visible labels and control states together, with coverage. "
                "Check the observed page against the requested inputs and constraints. A loaded URL or generic "
                "landing page does not prove a search was submitted or filters applied. When matching records are "
                "missing, inspect interactive elements and complete the form or use another available source. "
                "Collect every requested comparison side before producing the final report. "
                "For repeatable live observations, set ready_selector or ready_text from an observed stable results landmark. "
                "A freshly navigated page can expose a shell before its data renders; a verified readiness condition is required before saving this text read as a live probe. Use a stable label or result container, not a value that may change."
            ),
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.READ,
            timeout=20,
            observation_setup_tools=("browser_navigate", "browser_wait_for"),
            observation_requires_setup=True,
            observation_inline_setup_tools=("browser_wait_for",),
            observation_repair_parameters=("ready_selector", "ready_text"),
            context_argument_bindings=(("session_id", "browser_session_id"),),
            continuation_tools=(
                "browser_snapshot", "browser_type_id", "browser_click_id", "browser_select_combobox",
                "browser_assert_page_state", "browser_extract_items", "browser_extract_detail",
                "browser_run_js", "browser_image_collect", "browser_screenshot",
            ),
            code_mode_allowed=True,
            input_schema=_object_schema(
                {
                    "selector": {
                        "type": "string",
                        "description": "Optional CSS selector. If omitted, extract visible text from the whole page.",
                    },
                    "include_links": {"type": "boolean", "default": True,
                        "description": "Set false for a text-only observation, omitting the link index to keep a live probe small. Text and source URL remain intact."},
                    "row_selector": {"type": "string", "minLength": 1, "maxLength": 500,
                        "description": "CSS selector for option rows inside selector. Capture each row's visible text and enabled control state."},
                    "ready_selector": {"type": "string", "minLength": 1, "maxLength": 500,
                        "description": "Observed stable result-content CSS selector to wait for before reading, including every live poll. Do not use a guessed selector or the page shell."},
                    "ready_text": {"type": "string", "minLength": 1, "maxLength": 200,
                        "description": "Observed stable results label that must render before reading. Preserve it in saved probe arguments; avoid changing values, timestamps or full headlines."}
                }
            ),
        ),
        tools.browser_extract_text,
    )
    registry.register(
        _make_spec(
            "browser_screenshot",
            "Capture a web page or populated local document as PNG. about:blank is valid after rendering content; untouched empty tabs need content or navigation first. Return the artifact path. "
            "Defaults to auto mode. Use viewport for ordinary chat screenshots; use full_page only when "
            "the user explicitly asks for the whole page. Attach the verified image and still answer any "
            "requested instructions, recommendations, or other text in the final reply. If the PDF viewer is blank, "
            "retry with the exact pdf_url from the failure receipt to render the source document.",
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.READ,
            timeout=10,
            source_artifact_extensions=(".png",),
            source_artifact_only=True,
            input_schema=_object_schema(
                {
                    "mode": {
                        "type": "string",
                        "enum": ["auto", "viewport", "full_page"],
                        "description": "Screenshot mode. Defaults to auto.",
                    },
                    "pdf_url": {"type": "string", "maxLength": 4000,
                                "description": "Exact already-loaded public PDF URL from a blank-capture receipt. Enables a boundary-checked fetch and local render."},
                }
            ),
        ),
        tools.browser_screenshot,
    )
    registry.register(
        _make_spec(
            "browser_scroll",
            "Scroll the page up or down by a given pixel amount.",
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.READ,
            timeout=5,
            code_mode_allowed=True,
            code_mode_ui_interaction=True,
            input_schema=_object_schema(
                {
                    "direction": {
                        "type": "string",
                        "enum": ["up", "down"],
                        "description": "Scroll direction.",
                    },
                    "amount": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Pixel amount to scroll. Defaults to 600.",
                    },
                },
                required=["direction"],
            ),
        ),
        tools.browser_scroll,
    )
    registry.register(
        _make_spec(
            "browser_wait_for",
            "Wait for any page condition. Provide at least one non-empty selector, url_pattern, or text. Use multiple conditions when a site may update in place instead of navigating. For selected form values, use browser_assert_page_state with each expected value separately; a text wait does not validate input values or a combined label that the page never displays. If the wait fails, inspect the page with browser_snapshot or browser_extract_text before choosing a new condition; do not repeat the same wait blindly.",
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.READ,
            timeout=30,
            continuation_tools=("browser_snapshot", "browser_extract_text", "browser_assert_page_state"),
            input_schema={**_object_schema(
                {
                    "selector": {"type": "string", "description": "CSS selector to wait for."},
                    "url_pattern": {
                        "type": "string",
                        "description": "Optional URL glob pattern. * matches any sequence, including path separators. This checks the current URL without waiting for unrelated page resources.",
                    },
                    "text": {
                        "type": "string",
                        "description": "Visible page text to wait for, useful when a form updates without changing URL.",
                    },
                    "timeout": {
                        "type": "number",
                        "minimum": 0.1,
                        "description": "Timeout in seconds. Defaults to 10.",
                    },
                }
            ), "anyOf": [
                {"required": [key], "properties": {key: {"type": "string", "minLength": 1}}}
                for key in ("selector", "url_pattern", "text")
            ]},
        ),
        tools.browser_wait_for,
    )
    registry.register(
        _make_spec(
            "browser_assert_page_state",
            (
                "Verify actual destination text and control counts. A link or mention of a form is not the opened form; "
                "inspect its observed controls before claiming completion. Verify that the page or a CSS region contains required state "
                "and omits forbidden state before reporting a browser task complete. Use a scope selector when "
                "unrelated navigation, recommendations, or sidebars may contain forbidden text. An unverified "
                "result is evidence to inspect another structured page surface, not proof that the task is blocked."
            ),
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.READ,
            timeout=10,
            continuation_tools=(
                "browser_navigate",
                "browser_extract_text",
                "browser_extract_items",
                "browser_extract_detail",
                "browser_snapshot",
                "browser_find",
                "browser_run_js",
                "browser_wait_for",
                "browser_screenshot",
            ),
            input_schema=_object_schema(
                {
                    "required": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Visible text or selected values that must be present. Address-like values require compatible numeric tokens.",
                    },
                    "forbidden": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Visible text or selected values that must not be present inside the selected scope.",
                    },
                    "selector": {
                        "type": "string",
                        "description": (
                            "Optional CSS selector that limits both required and forbidden checks to one relevant "
                            "page region. Omit only when the assertion intentionally applies to the whole page."
                        ),
                    },
                }
            ),
        ),
        tools.browser_assert_page_state,
    )
    registry.register(
        _make_spec(
            "browser_find",
            "Find matching elements for locator discovery. Returns at most 50 element labels, each clipped to 200 characters, with explicit text truncation metadata. This is not a full content read. For monitoring page content, prepare browser_extract_text or a complete scoped browser_extract_items read instead.",
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.READ,
            timeout=10,
            input_schema=_object_schema(
                {
                    "selector": {
                        "type": "string",
                        "description": "CSS selector for elements to find.",
                    }
                },
                required=["selector"],
            ),
        ),
        tools.browser_find,
    )
    registry.register(
        _make_spec(
            "browser_run_js",
            "Execute JavaScript on the current page and return the result.",
            risk=ToolRiskLevel.HIGH,
            side_effect=ToolSideEffectClass.WRITE,
            # Browser automation sessions are already an explicit user-controlled
            # tool surface; keep JS execution unblocked so scripted QA flows can
            # inspect and manipulate local app state without a second approval.
            requires_approval=False,
            timeout=15,
            code_mode_observation_tools=("browser_read_pages", "browser_navigate", "browser_snapshot", "browser_extract_text"),
            continuation_tools=("browser_read_pages", "browser_navigate", "browser_snapshot", "browser_extract_text",
                                "browser_extract_items", "browser_extract_detail", "browser_wait_for"),
            input_schema=_object_schema(
                {
                    "script": {
                        "type": "string",
                        "description": "JavaScript expression or function body to execute in the current page.",
                    },
                    "capture_page_identity": {
                        "type": "boolean",
                        "description": "Set true when reporting the observed page title or source URL. Captures these fields independently before executing the script.",
                    },
                },
                required=["script"],
            ),
        ),
        tools.browser_run_js,
    )
    registry.register(
        _make_spec(
            "browser_close",
            "Close only the selected browser session, not every tab or window. A closed_count of zero means no selected session was open. Never claim all browser tabs are closed from this single-session receipt.",
            risk=ToolRiskLevel.LOW,
            side_effect=ToolSideEffectClass.WRITE,
            timeout=5,
            input_schema=_object_schema({}),
        ),
        tools.browser_close,
    )
    # Exact DOM targets must survive the generic review preview's collection
    # sampling. This callback only projects the adapter's retained observations.
    for name in ('browser_click_id', 'browser_type_id', 'browser_select_combobox', 'browser_click_element'):
        registry.get_spec(name).action_review_context = tools.action_review_context
    # Independent page batches are request snapshots. Native UI navigation and
    # controls invalidate them; live reads otherwise keep their fresh behavior.
    registry.get_spec('browser_read_pages').same_request_read_cache = True
    registry.get_spec('browser_read_pages').read_batch_reuse = (
        lambda invocation, receipts: reusable_text_pages(tools, invocation, receipts))
    registry.get_spec('browser_read_pages').read_cache_context_keys = ('browser_session_scope', 'browser_session_id')
    for name in ('browser_open', 'browser_navigate', 'browser_run_js', 'browser_scroll'):
        registry.get_spec(name).invalidates_read_cache = True

"""Run exact operator-saved browser checks and optional form submissions."""
from __future__ import annotations

import json
from typing import Annotated, Literal
from unicodedata import normalize
from urllib.parse import urlsplit
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, model_validator

OPTION = "guarded_browser_action"
Selector = Annotated[str, Field(min_length=1, max_length=500)]
Label = Annotated[str, Field(min_length=1, max_length=250)]


class Target(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    source_label: Label


class OptionFieldCheck(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    field: Label
    attribute: Annotated[str, Field(pattern=r"^data-[a-z0-9-]+$", max_length=100)]
    json_path: list[Label | Annotated[StrictInt, Field(ge=0, le=100)]] = Field(default_factory=list, max_length=6)


class FormSubmission(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    url: Annotated[str, Field(min_length=1, max_length=3000)]
    option_field: Label
    fields: dict[Label, Annotated[str, Field(max_length=2000)]] = Field(max_length=32)
    success_field: Label
    success_value: Label | StrictBool | StrictInt
    stop_after_success: StrictBool = True
    option_field_checks: list[OptionFieldCheck] = Field(default_factory=list, max_length=8)

    @model_validator(mode="after")
    def validate_fields(self):
        if self.option_field in self.fields:
            raise ValueError("The selected option must supply its own form field.")
        if any(check.field not in self.fields for check in self.option_field_checks):
            raise ValueError("Option checks must refer to saved form fields.")
        return self


def _http_origin(url):
    value = urlsplit(url)
    if (value.scheme not in {"http", "https"} or not value.hostname or value.username
            or value.password or "#" in url or "\\" in url or any(char.isspace() for char in url)):
        raise ValueError("The saved destination must be an exact HTTP(S) URL without credentials or fragments.")
    return value.scheme, value.hostname, value.port or (443 if value.scheme == "https" else 80)


class GuardedBrowserAction(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    submission_mode: Literal["observe", "form_post"]
    source_url: Annotated[str, Field(min_length=1, max_length=3000)]
    results_selector: Selector
    row_selector: Selector
    label_selector: Selector
    option_selector: Selector
    unavailable_selector: Selector | None = None
    targets: list[Target] = Field(min_length=1, max_length=8)
    submission: FormSubmission | None = None

    @model_validator(mode="after")
    def validate_target(self):
        origin = _http_origin(self.source_url)
        if self.submission_mode == "form_post":
            if self.submission is None or _http_origin(self.submission.url) != origin:
                raise ValueError("A form submission requires an exact same-origin destination.")
        elif self.submission is not None:
            raise ValueError("An observation cannot include a submission.")
        labels = {" ".join(normalize("NFKC", target.source_label).split()) for target in self.targets}
        if len(labels) != len(self.targets):
            raise ValueError("Each authorized option must have a distinct label.")
        return self


_OBSERVE = r"""
  const normalize = value => String(value ?? '').normalize('NFKC').replace(/\s+/g, ' ').trim();
  const visible = node => node.getClientRects().length > 0 &&
    !node.closest('[hidden],[inert],[aria-hidden="true"]') &&
    (node.checkVisibility ? node.checkVisibility({opacityProperty:true,visibilityProperty:true})
      : getComputedStyle(node).visibility === 'visible');
  const enabled = node => !node.matches(':disabled') && !node.closest('[inert],[aria-disabled="true"]');
  const stop = reason => ({state:'unverified', reason});
  const matchesFields = node => (plan.submission?.option_field_checks || []).every(check => {
    let value = node.getAttribute(check.attribute);
    if (value === null) return false;
    if (check.json_path.length) {
      try { value = JSON.parse(value); } catch { return false; }
      for (const part of check.json_path) {
        if (value === null || typeof value !== 'object' || !Object.hasOwn(value, part)) return false;
        value = value[part];
      }
    }
    return ['string','number','boolean'].includes(typeof value) && String(value) === plan.submission.fields[check.field];
  });
  if (location.href !== plan.source_url) return stop('source_url_changed');
  const regions = Array.from(document.querySelectorAll(plan.results_selector)).filter(visible);
  if (regions.length !== 1) return stop('results_scope_unverified');
  const rows = Array.from(regions[0].querySelectorAll(plan.row_selector)).filter(visible);
  if (!rows.length || rows.length > 100) return stop('results_scope_incomplete');
  const labelled = rows.map(row => {
    const labels = Array.from(row.querySelectorAll(plan.label_selector)).filter(visible);
    return {row, label:labels[0], name:labels.length === 1 ? normalize(labels[0].innerText) : ''};
  });
  if (labelled.some(item => !item.name)) return stop('row_identity_unavailable');
  const available = [];
  for (const target of plan.targets) {
    const matches = labelled.filter(item => item.name === normalize(target.source_label));
    if (matches.length > 1) return stop('ambiguous_target');
    if (!matches.length) continue;
    const {row, label} = matches[0];
    const options = Array.from(row.querySelectorAll(plan.option_selector));
    if (options.length > 1) return stop('ambiguous_option');
    if (plan.unavailable_selector && row.matches(plan.unavailable_selector)) {
      if (options.length && enabled(options[0])) return stop('conflicting_availability');
      continue;
    }
    if (!options.length) return stop('option_control_unavailable');
    const option = options[0];
    if (!(visible(option) || Array.from(option.labels || []).some(visible))) return stop('option_control_hidden');
    if (enabled(option)) {
      const associated = Array.from(option.labels || []).some(node => visible(node) && row.contains(node) &&
        (node.contains(label) || label.contains(node) || normalize(node.innerText) === normalize(label.innerText)));
      const value = associated && option.matches('input[type="radio"][value],input[type="checkbox"][value]')
        ? option.value : null;
      const unique = value && rows.flatMap(item => Array.from(item.querySelectorAll(plan.option_selector)))
        .filter(item => item.value === value).length === 1;
      available.push({label:target.source_label, value:unique && matchesFields(option) ? value : null});
    }
  }
  return {state:available.length ? 'available' : 'no_match', available};
"""


def run_guarded_browser_action(job, conversation_id, registry, *, runtime,
                               cancellation_checker=None, tool_result_callback=None):
    """Run the saved read through normal tool policy in a run-owned tab."""
    from nullion.artifacts import literal_attachment_text
    from nullion.tools import ToolExecutor, ToolInvocation, ToolResult

    plan = GuardedBrowserAction.model_validate(job.artifact_delivery_options[OPTION])
    session = "cron-" + str(job.id) + "-" + uuid4().hex
    receipts = []
    executor = ToolExecutor(store=runtime.store, registry=registry,
                            allowed_tool_names=("browser_navigate", "browser_run_js"))

    def request(name, arguments):
        return ToolInvocation(
            invocation_id="guarded-" + uuid4().hex, tool_name=name, principal_id=conversation_id,
            arguments={**arguments, "session_id":session}, capsule_id=session,
            flow_context={"scheduled_task_run":True, "isolated_browser_session":True,
                          "browser_session_id":session, "browser_session_scope":session,
                          "workspace_id":job.workspace_id},
        )

    def record(receipt):
        receipts.append(receipt)
        if tool_result_callback is not None:
            tool_result_callback(receipt)
        return receipt

    def cancelled():
        return cancellation_checker is not None and cancellation_checker()

    def invoke(name, arguments):
        if cancelled():
            return None
        invocation = request(name, arguments)
        if not executor.saved_browser_destination_allowed(invocation, plan.source_url):
            return record(ToolResult(invocation.invocation_id, name, "denied", {"reason":"network_denied"}))
        return record(executor.invoke(invocation))

    def outcome(state, *, reason="", available=()):
        success = state in {"no_match", "available", "submitted"}
        send = state in {"available", "submitted"}
        text = ""
        if send:
            labels = ", ".join(literal_attachment_text(label) for label in available)
            statement = f"Added to the cart: {labels}." if state == "submitted" else f"Available options include {labels}."
            text = f"{statement}\n\n[Open source](<{plan.source_url}>)"
        return {"text":text, "final_text":text, "artifacts":[], "tool_results":receipts,
                "response_fulfilled":success, "cron_report_failed":not success,
                "cron_alert_delivery_mode":"verified_matches_only",
                "cron_alert_delivery_decision":"send" if send else "silent",
                "cron_alert_delivery_reason":"verified_match" if send else
                    "no_verified_match" if success else "insufficient_evidence",
                "guarded_browser_outcome":state, **({"reason":reason} if reason else {})}

    try:
        navigation = invoke("browser_navigate", {"url":plan.source_url})
        if navigation is None or navigation.status != "completed":
            return outcome("unverified", reason="source_navigation_failed")
        script = "() => { const plan = " + plan.model_dump_json() + ";\n" + _OBSERVE + "\n}"
        capture = invoke("browser_run_js", {"script":script})
        if capture is None or capture.status != "completed":
            return outcome("unverified", reason="browser_result_unavailable")
        result = capture.output.get("result")
        if not isinstance(result, dict):
            return outcome("unverified", reason="browser_result_unavailable")
        state = result.get("state")
        if state == "available":
            approved = {target.source_label for target in plan.targets}
            found = result.get("available")
            if isinstance(found, list) and found and all(
                    isinstance(item, dict) and isinstance(item.get("label"), str) and item["label"] in approved
                    for item in found):
                if plan.submission is None:
                    return outcome("available", available=[item["label"] for item in found])
                selected = next((item for item in found if isinstance(item.get("value"), str)
                                 and item["value"].strip() and len(item["value"]) <= 250), None)
                if selected is None:
                    return outcome("unverified", reason="selected_option_identity_unavailable")
                value = selected["value"]
                if cancelled():
                    return outcome("unverified", reason="cancelled_before_submission")
                submission = request("scheduled_browser_form_post", {})
                if not executor.saved_browser_destination_allowed(submission, plan.submission.url):
                    return outcome("unverified", reason="submission_network_denied")
                resource = registry.get_resumable_resource("browser_plugin")
                if resource is None:
                    return outcome("unverified", reason="submission_browser_unavailable")
                from nullion.cron_scheduler_state import begin_saved_browser_action, checkpoint_saved_browser_action

                attempt = submission.invocation_id
                claim = begin_saved_browser_action(runtime.checkpoint_path, job, attempt)
                if claim == "already_submitted":
                    return outcome("no_match", reason="scheduled_action_already_completed")
                if claim != "claimed":
                    return outcome("unverified", reason=claim)
                if cancelled():
                    checkpoint_saved_browser_action(runtime.checkpoint_path, job, attempt,
                                                    confirmed=False, stop_after_success=False)
                    return outcome("unverified", reason="cancelled_before_submission")
                receipt = record(resource.saved_form_post(submission, plan.source_url, plan.submission, value))
                if receipt.status != "completed":
                    if receipt.output.get("not_dispatched") is True:
                        checkpoint_saved_browser_action(runtime.checkpoint_path, job, attempt,
                                                        confirmed=False, stop_after_success=False)
                    return outcome("unverified", reason=str(receipt.output.get("reason") or "submission_unconfirmed"))
                checkpoint_saved_browser_action(runtime.checkpoint_path, job, attempt,
                                                confirmed=True, stop_after_success=plan.submission.stop_after_success)
                return outcome("submitted", available=[selected["label"]])
        if state == "no_match":
            return outcome("no_match")
        return outcome("unverified", reason=str(result.get("reason") or "browser_result_unavailable"))
    finally:
        registry.run_cleanup_hooks(scope_id=session)

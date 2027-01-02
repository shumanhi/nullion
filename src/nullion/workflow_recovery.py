"""Request-scoped execution evidence and bounded, language-neutral recovery.

This is shared control state, not an intent classifier. It consumes admitted
model tool calls and tool-owned contracts; it never derives authority from prose.
"""
from __future__ import annotations

from nullion.sqlite_connections import sqlite_connection

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import logging
from functools import lru_cache
from pathlib import Path
import sqlite3
from typing import Mapping

logger = logging.getLogger(__name__)
MAX_RECOVERY_ROUNDS = 2
# The outer scheduler owns these receipts after the report producer returns.
SCHEDULED_DISPATCH_OUTCOME_KINDS = frozenset({'scheduled_delivery', 'schedule_disabled'})


def fingerprint(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()


def _proposal_signature(arguments, registry, name, missing=()):
    """Preserve supplied constraints when preflight asks for missing arguments."""
    from nullion.tools import native_tool_metadata

    if missing:
        arguments = {key: value for key, value in arguments.items() if key not in missing}
    spec = native_tool_metadata(registry, name)
    batch = getattr(spec, 'independent_batch', ())
    if batch and isinstance(items := arguments.get(batch[0]), list) and items:
        fields = getattr(spec, 'batch_item_recovery_fields', ())
        requests = ({key: item[key] for key in fields if key in item}
                    if fields and isinstance(item, Mapping) else item for item in items)
        arguments = {**arguments, batch[0]: sorted(set(map(fingerprint, requests)))}
    return fingerprint([name, arguments])


def _corrected_proposals(issues, arguments, registry, name):
    """Associate a later candidate with the precise unexecuted request IDs it can repair."""
    from nullion.tool_repair_contract import missing_required_arguments

    signatures = {}
    for ident, issue in issues.items():
        if issue['tool_name'] != name or not issue.get('proposal'):
            continue
        missing = tuple(issue.get('missing_arguments', ()))
        if missing and missing_required_arguments({'required': missing}, arguments):
            continue
        if missing not in signatures:
            signatures[missing] = _proposal_signature(arguments, registry, name, missing)
        if signatures[missing] == issue['proposal']:
            yield ident


def result_id(result):
    return result.get('invocation_id', '') if isinstance(result, Mapping) else getattr(result, 'invocation_id', '')


def result_value(result, name, default=None):
    return result.get(name, default) if isinstance(result, Mapping) else getattr(result, name, default)


def recovered_failure_ids(results) -> set[str]:
    """Only runtime-owned top-level receipts, never tool output prose/JSON."""
    results = list(results or ())
    completed = {result_id(r) for r in results if result_value(r, 'status') == 'completed'}
    recovered = set()
    for result in results:
        receipts = result_value(result, 'recovered_by', ()) or ()
        if (result_value(result, 'status') in {'failed', 'denied'}
                and isinstance(receipts, (tuple, list)) and receipts
                and all(isinstance(ident, str) and ident for ident in receipts) and set(receipts) <= completed):
            recovered.add(result_id(result))
    return recovered


def reviewed_control_snapshot(results, review):
    """Resolve the control receipt retained across read-only inspections."""
    if not review or not results or review.get("invocation_id") != results[-1].invocation_id:
        return None
    identity = review.get("control_capture_id")
    if identity:
        return next((row for row in reversed(results) if row.invocation_id == identity
                     and row.status == "completed"
                     and not row.error and isinstance(row.output, Mapping) and row.output.get("snapshot")), None)
    return None


def unconfirmed_control_refresh(results, review):
    """A review refers to the actual action and the current follow-up capture."""
    from nullion.request_outcomes import _reused_observation

    if not review or not review.get("refresh_call_id") or not results:
        return None
    latest = results[-1]
    if (latest.tool_name != "browser_snapshot" or latest.status != "completed" or latest.error
            or _reused_observation(latest) or not isinstance(latest.output, Mapping)):
        return None
    session = latest.output.get("session_id")
    if not session:
        return None
    origin = next((row for row in reversed(results[:-1]) if row.invocation_id == review["invocation_id"]), None)
    if (not origin or origin.status != "completed" or origin.error or _reused_observation(origin)
            or not isinstance(origin.output, Mapping) or origin.output.get("session_id") != session):
        return None
    readiness = origin.output.get("observation_readiness")
    if isinstance(readiness, Mapping) and readiness.get("reason") == "source_not_ready":
        return origin
    return None


def later_form_progress(results, attempts):
    """A verified field edit can follow a failed read without resolving its issue."""
    from nullion.browser_capture_contract import FORM_ACTIONS, closed_browser_session
    from nullion.request_outcomes import _reused_observation
    from nullion.retained_work_context import INSPECT_TOOL
    from nullion.source_observation_contract import worker_tab_closed
    from nullion.tool_repair_contract import recent_native_steps

    session = None
    for row, wrapper in recent_native_steps(results):
        output = row.output if isinstance(row.output, Mapping) else {}
        if session is None:
            if row.status != "completed" or row.error or wrapper and wrapper.status != "completed":
                return False
            if row.tool_name == INSPECT_TOOL:
                continue
            action = output.get("result")
            session = output.get("session_id")
            if not (row.tool_name in FORM_ACTIONS and not _reused_observation(row)
                    and session and isinstance(action, Mapping) and action.get("ok") is True
                    and action.get("verified") is True and "after_value" in action):
                return False
        if closed_browser_session(row) == session:
            return False
        if output.get("session_id") == session:
            if worker_tab_closed(output) or output.get("worker_tab_closed"):
                return False
            if output.get("pages") and row in attempts:
                return True
    return False


def unresolved_research_reads(checkpoint, results):
    """Yield current reader issues and the latest blocked interaction, newest first."""
    from nullion.request_outcomes import _reused_observation
    from nullion.search_coverage import BROWSER_PAGE_READERS
    from nullion.source_observation_contract import pending_worker_controls
    from nullion.retained_work_context import INSPECT_TOOL
    from nullion.tool_repair_contract import recent_native_steps, unexecuted_scope_errors

    issues = getattr(checkpoint, 'open_issues', {})
    history = getattr(checkpoint, 'issues', {})
    recovered = recovered_failure_ids(results)
    # Only the terminal, still-open inspection failure can explain a stop.
    # Earlier errors must not displace later progress or settle a page read.
    if results:
        last = results[-1]
        if (last.invocation_id in issues and last.invocation_id not in recovered
                and any(error.get("field") == "tool_names"
                        and isinstance(error.get("rejected"), (list, tuple))
                        and INSPECT_TOOL in error["rejected"] for error in unexecuted_scope_errors(last))
                and not last.output.get("terminal_user_action_required")):
            yield last
    # Reading a saved excerpt or observing the same tab is not a new
    # interaction. Do not attribute a different session's failure to it.
    if any(issue.get("inspection_required") for issue in history.values()):
        sessions = set()
        for native, _ in recent_native_steps(results):
            if native.tool_name == "request_tool_scope":
                break
            if not native.tool_name.startswith("browser_") or _reused_observation(native):
                continue
            if native.tool_name == "browser_snapshot" and isinstance(native.output, Mapping):
                if native.output.get("navigated"):
                    break
                sessions.add(native.output.get("session_id"))
                continue
            key = native.invocation_id
            if (key in issues and key not in recovered and history.get(key, {}).get("inspection_required")
                    and (not sessions or sessions == {native.output.get("session_id")} and None not in sessions)):
                yield native
                return
            break
    interaction_pending = True
    for row in reversed(results):
        if _reused_observation(row):
            continue
        if row.tool_name == 'request_tool_scope' and row.status == 'completed':
            break
        if row.tool_name not in BROWSER_PAGE_READERS:
            if row.tool_name.startswith('browser_') and row.tool_name != 'browser_snapshot' and row.status == 'completed':
                interaction_pending = False
            continue
        output = row.output if isinstance(row.output, Mapping) else {}
        # A completed interaction supersedes a preflight in this scope, never
        # a different open page read. Only recovery can resolve those IDs.
        interaction = row.tool_name == 'browser_run_task' and not output.get('pages')
        if interaction:
            if not interaction_pending:
                continue
            interaction_pending = False
        if row.invocation_id in recovered or output.get('terminal_user_action_required'):
            continue
        if row.invocation_id in issues or (
                interaction and row.invocation_id not in history and row.status == 'completed'
                and not row.error and (output.get('report_status') == 'blocked' or pending_worker_controls(output))):
            yield row


def _retain_file_contract_during_shell_check(outcomes, arguments, scope, receipts):
    """A local inspection of an existing deliverable does not declare another file."""
    from nullion.artifacts import artifact_format_extension, normalize_artifact_extensions

    selected = set(scope.output.get('selected_tool_names') or ()) if isinstance(scope.output, Mapping) else set()
    if scope.status != 'completed' or not selected or not selected <= {'terminal_exec', 'local_exec', 'file_read'}:
        return arguments
    declarations = arguments.get('required_outcomes')
    if not isinstance(declarations, list):
        return arguments
    prior_artifacts = {key for key, row in outcomes.items() if row['kind'] == 'artifact' and row['required']}
    candidates = {row.get('id') for row in declarations if isinstance(row, Mapping) and row.get('kind') == 'artifact'
                  and row.get('required', True) and isinstance(row.get('id'), str) and row['id'] not in outcomes}
    if not prior_artifacts or not candidates:
        return arguments
    verified = {key for key in prior_artifacts if outcomes[key]['status'] == 'verified'}
    updates = arguments.get('outcome_updates') or ()
    for update in updates if isinstance(updates, list) else ():
        if isinstance(update, Mapping) and update.get('id') in prior_artifacts and update.get('status') == 'verified':
            verified.add(update['id'])
    if verified != prior_artifacts:
        return arguments
    from nullion.artifact_lifecycle import artifact_candidate_versions

    produced = {artifact_format_extension(path) for path in artifact_candidate_versions(receipts)}
    requested = set(normalize_artifact_extensions(arguments.get('artifact_extensions')))
    if not produced or requested - produced:
        return arguments
    return {**arguments,
            'required_outcomes': [row for row in declarations
                                  if not isinstance(row, Mapping) or row.get('id') not in candidates],
            **({'outcome_updates': [row for row in updates
                                   if not isinstance(row, Mapping) or row.get('id') not in candidates]}
               if isinstance(updates, list) and 'outcome_updates' in arguments else {})}


def _reuse_single_report_outcome(outcomes, arguments, result, earlier_results, report_role):
    """Resolve a later declaration against the owned single HTML file."""
    from nullion.request_outcomes import _scheduled_state_artifact_evidence

    producers = {receipt.invocation_id: receipt for receipt in earlier_results}

    def records_workspace_state(row):
        return row['status'] == 'verified' and row['evidence'] and all(
            ref['invocation_id'] in producers and _scheduled_state_artifact_evidence(
                producers[ref['invocation_id']], ref, earlier_results)
            for ref in row['evidence']
        )

    required = [key for key, row in outcomes.items()
                if row['kind'] == 'artifact' and row['required'] and not records_workspace_state(row)]
    if len(required) != 1 or result.status != 'completed' or not isinstance(result.output, dict):
        return arguments, None, {}, {}
    canonical, = required
    alias_paths = {}
    for prior in earlier_results:
        if prior.tool_name != 'request_tool_scope' or prior.status != 'completed' or not isinstance(prior.output, Mapping):
            continue
        aliases = prior.output.get('report_outcome_aliases')
        paths = (prior.response_requirements or {}).get('_scheduled_report_outcome_alias_paths')
        if isinstance(aliases, Mapping) and isinstance(paths, Mapping):
            alias_paths.update({alias: paths[alias] for alias, target in aliases.items()
                                if target == canonical and isinstance(paths.get(alias), str)})

    new_aliases = {}
    declarations = arguments.get('required_outcomes')
    if not isinstance(declarations, list):
        return arguments, canonical, alias_paths, new_aliases
    slots = result.output.get('artifact_deliverables')
    if (isinstance(slots, list) and len(slots) == 1 and isinstance(slots[0], Mapping)
            and slots[0].get('role') == report_role and slots[0].get('extension') == '.html'
            and slots[0].get('required', True) is True):
        declared_artifacts = [row for row in declarations if isinstance(row, Mapping)
                              and row.get('kind') == 'artifact' and row.get('required', True) is True]
        if len(declared_artifacts) == 1:
            candidate = declared_artifacts[0]
            alias = candidate.get('id')
            if (isinstance(alias, str) and 0 < len(alias) <= 120 and alias not in outcomes and alias not in alias_paths
                    and set(candidate) <= {'id', 'kind', 'required', 'description'}
                    and isinstance(candidate.get('description'), str) and candidate['description'].strip()):
                from nullion.artifacts import artifact_format_extension
                from nullion.artifact_lifecycle import artifact_candidate_versions, identity

                candidates = {path for path in artifact_candidate_versions(
                    earlier_results, include_existing_references=False) if artifact_format_extension(path) == '.html'}
                bound_paths = {identity(ref['value']) for ref in outcomes[canonical]['evidence']
                               if isinstance(ref.get('value'), str)}
                if len(candidates) == 1 and (not bound_paths or candidates <= bound_paths):
                    path, = candidates
                    alias_paths[alias] = new_aliases[alias] = path
    if alias_paths:
        arguments = {**arguments, 'required_outcomes': [
            row for row in declarations if not isinstance(row, Mapping)
            or not isinstance(row.get('id'), str) or row['id'] not in alias_paths
            or row.get('kind') != 'artifact']}
    return arguments, canonical, alias_paths, new_aliases


def _day_fields(itemized):
    fields = itemized.get('fields')
    return [field for field in (fields if isinstance(fields, list) else ()) if isinstance(field, Mapping) and field.get('date_window')]


def _with_days(itemized, days):
    """Add earlier day conditions to a list that names no day itself."""
    from nullion.request_outcomes import MAX_RESEARCH_FIELDS

    fields = itemized.get('fields')
    if (not days or itemized.get('timing') or not isinstance(fields, list)
            or any(not isinstance(field, Mapping) or field.get('date_window') for field in fields)):
        return itemized
    missing = {field['id']: field for field in days}
    fields = [missing.pop(field.get('id'), field) for field in fields]
    return {**itemized, 'fields': [*fields[:MAX_RESEARCH_FIELDS - len(missing)], *missing.values()]}


def _without_items(goal, request):
    """The same goal as plain facts, one for each page or item that it names, so that each needs its own proof."""
    from nullion.request_outcomes import _explicit_source_urls

    plan = goal.get('itemized') if isinstance(goal, Mapping) else None
    if not plan:
        return [goal]
    fact = {key: value for key, value in goal.items() if key != 'itemized'}
    names = []
    if isinstance(plan, Mapping):
        names = [(row.get('title') or row.get('name')) for key in ('item_sources', 'requested_subjects')
                 if isinstance(plan.get(key), list) for row in plan[key] if isinstance(row, Mapping)]
        if plan.get('one_item_per_explicit_url') is True:
            names = names or _explicit_source_urls(str(request or ''))
    names = list(dict.fromkeys(name for name in names if isinstance(name, str) and name))
    if len(names) < 2 or goal.get('status') == 'verified' or not all(isinstance(goal.get(key), str) for key in ('id', 'description')):
        return [fact]
    return [{**fact, 'id': f"{goal['id'][:110]}-{number}", 'description': f"{name[:300]}: {goal['description'][:890]}"}
            for number, name in enumerate(names, 1)]


def without_item_lists(checkpoint, request):
    """Ask for every open list as plain facts from now on. Returns whether there was one."""
    if not any(row.get('itemized') and row['status'] != 'verified' for row in checkpoint.outcomes.values()):
        return False
    from nullion.request_outcomes import list_goal_in_words

    outcomes = {}
    for key, row in checkpoint.outcomes.items():
        if not row.get('itemized') or row['status'] == 'verified':
            outcomes[key] = row
            continue
        # Proof of single items doesn't carry over.
        goal = {**list_goal_in_words(row), 'evidence': [], 'id': key}
        outcomes.update((fact.pop('id'), fact) for fact in _without_items(goal, request))
    checkpoint.outcomes = outcomes
    checkpoint.revision += 1
    return True


@dataclass
class WorkflowCheckpoint:
    workflow_id: str
    conversation_id: str
    goal_digest: str
    phase: str = 'executing'
    observations: dict = field(default_factory=dict)
    issues: dict = field(default_factory=dict)
    recovery_rounds: int = 0
    last_recovery_digest: str = ''
    revision: int = 0
    discovered_sources: dict = field(default_factory=dict)
    browser_provider_snapshots: list = field(default_factory=list)
    outcomes: dict = field(default_factory=dict)
    # Checked sentences that name no goal, each with its evidence. `notebook` writes and reads them.
    findings: dict = field(default_factory=dict)
    # What each mail of a job and each piece of a long document says, from the reading in portions. `notebook` writes and reads it.
    portions: dict = field(default_factory=dict)
    # Process-local only. Restoring a checkpoint must always observe the live receipts.
    _discovery_snapshot: tuple | None = field(default=None, init=False, repr=False, compare=False)
    _fact_snapshot: tuple | None = field(default=None, init=False, repr=False, compare=False)
    # Days that a narrowed list took over from the earlier one, by goal. The planner does not know about them.
    _kept_days: dict = field(default_factory=dict, init=False, repr=False, compare=False)
    # The reading in portions failed twice in a row, so this run doesn't ask again. A paused job that goes on later does.
    _portions_ended: bool = field(default=False, init=False, repr=False, compare=False)
    # What the last answer form saw of the opened pages (`page_answer.PagesInAnswer`), for the line on how much was read.
    _pages_in_answer: object = field(default=None, init=False, repr=False, compare=False)
    # What reading long documents has used in this run.
    _document_reading: dict = field(default_factory=lambda: {'questions': 0, 'seconds': 0.}, init=False, repr=False, compare=False)

    def _refresh_evidence(self, results, registry, *, allow_retained, sourced_report):
        from nullion.request_outcomes import refresh
        from nullion.search_coverage import BROWSER_PAGE_READERS, discovery_ledger

        # Result objects are mutable. Hash the actual inputs once for the two
        # consumers. Unserializable observations must always be processed.
        try:
            payload = [(r.invocation_id, r.tool_name, r.status, r.output, r.error,
                        getattr(r, 'response_requirements', None)) for r in results]
            receipts = hashlib.sha256(json.dumps(payload, ensure_ascii=False, separators=(',', ':')).encode()).digest()
        except (TypeError, ValueError, RecursionError):
            receipts = None

        if receipts is None or self._discovery_snapshot != (receipts, fingerprint(self.discovered_sources)):
            self.discovered_sources = discovery_ledger(results, previous=self.discovered_sources) or {}
            self._discovery_snapshot = (receipts, fingerprint(self.discovered_sources))

        # Only in-memory browser facts are independent of files, actions,
        # live schedules and permissions. Those other rows refresh every time.
        reads = {r.invocation_id for r in results if r.tool_name in BROWSER_PAGE_READERS}
        static, live = {}, {}
        for key, row in self.outcomes.items():
            refs = row.get('evidence')
            reusable = (receipts is not None and row.get('kind') == 'fact' and refs
                        and not row.get('_selected_artifact') and not sourced_report
                        and all(isinstance(ref, Mapping) and ref.get('invocation_id') in reads for ref in refs))
            (static if reusable else live)[key] = row
        snapshot = (receipts, allow_retained, fingerprint(static)) if static else None
        pending = live if snapshot is not None and snapshot == self._fact_snapshot else self.outcomes
        if pending:
            before = fingerprint(pending)
            refresh(pending, results, allow_retained=allow_retained, registry=registry, sourced_report=sourced_report)
            if before != fingerprint(pending):
                self.revision += 1
                snapshot = None
        self._fact_snapshot = snapshot

    @staticmethod
    def _accepted_goals(plan, errors):
        """The IDs of the goals that a plan named. A goal that was refused, such as an old ID for a new question, is not one."""
        refused = {row.get('id') for row in errors or () if isinstance(row, Mapping)}
        rows = plan.get('required_outcomes')
        return {row['id'] for row in (rows if isinstance(rows, list) else ()) if isinstance(row, Mapping)
                and isinstance(row.get('id'), str) and row['id'] not in refused}

    def _carried_reads(self, carried):
        from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS

        return [name for name in carried if (row := self.outcomes.get(name)) and row['kind'] in RESEARCH_ANSWER_OUTCOME_KINDS]

    def _require(self, name, required):
        if self.outcomes[name]['required'] is not required:
            self.outcomes[name] = {**self.outcomes[name], 'required': required}
            self.revision += 1

    def _reopen_named_goals(self, carried, plan):
        """A goal that was set aside can be asked for again. It counts as unchanged then, so the plan is not refused."""
        named = self._accepted_goals(plan, ())
        reopened = [name for name in self._carried_reads(carried) if name in named and not self.outcomes[name]['required']]
        for name in reopened:
            self._require(name, True)
        return reopened

    def _first_plan(self, earlier, metadata):
        """No plan of this message has named a goal yet."""
        return not any(row.tool_name == 'request_tool_scope' and row.status == 'completed' and self._accepted_goals(
            (metadata.get(row.invocation_id) or {}).get('arguments') or {},
            row.output.get('outcome_validation_errors') if isinstance(row.output, Mapping) else ()) for row in earlier)

    def _changed_carried_goals(self, carried, plan, strict):
        """Open questions of an earlier message that this message asks in another form, such as a narrower list.

        They may change because the person wrote again. Within one message a goal stays as it is, and so do
        actions, files and goals that already have evidence. New words alone are applied here. A list with a
        new form is returned with its earlier goal.
        """
        rows = plan.get('required_outcomes')
        changed, reads = {}, self._carried_reads(carried)
        for row in rows if isinstance(rows, list) else ():
            name = row.get('id') if isinstance(row, Mapping) else None
            if not isinstance(name, str) or name not in reads or row.get('required') is False:
                continue
            old = self.outcomes[name]
            listed = old.get('itemized') or {}
            if not listed.get('allow_alternative_items') or listed.get('requested_subjects') or listed.get('item_sources'):
                continue  # Items that the person named are not an open list to narrow.
            if old['status'] != 'pending' or old.get('evidence') or row.get('kind', 'fact') != old['kind']:
                continue
            scope = {**plan, 'required_outcomes': [row]}
            if not isinstance(row.get('itemized'), Mapping):
                # Other words alone change what is asked, and every check of the list stays.
                if isinstance(words := row.get('description'), str) and words.strip() and words != old['description']:
                    renamed = {**self.outcomes, name: {**old, 'description': words}}
                    try:
                        if strict(renamed, scope) == renamed:
                            self.outcomes = renamed
                            if days := _day_fields(listed):
                                self._kept_days[name] = days
                    except (ValueError, TypeError, KeyError, IndexError):
                        pass
                continue
            try:
                strict(self.outcomes, scope)
            except (ValueError, TypeError, KeyError, IndexError):
                try:
                    strict({key: value for key, value in self.outcomes.items() if key != name}, scope)
                except (ValueError, TypeError, KeyError, IndexError):
                    continue  # A form that needs repair does not replace one that was understood.
                changed[name] = old
        return changed

    @staticmethod
    def _keep_unmentioned_limits(name, old, new, plan):
        """The day, the sources, the number and the format still hold when the new form says nothing about them.

        Returns the new goal, how many other conditions of the old list it no longer has, and the earlier days it took over.
        """
        from copy import deepcopy

        from nullion.request_outcomes import list_goal_in_words

        before = old['itemized']
        rows = plan.get('required_outcomes')
        said = next(row['itemized'] for row in rows if isinstance(row, Mapping) and row.get('id') == name)
        if 'itemized' not in new:
            # More items than a list holds became one answer with a table, so the limits stand in its words.
            days = () if said.get('timing') or _day_fields(said) else _day_fields(before)
            limits = [field['date_window'].get(key) for field in days for key in ('start', 'end')]
            if not said.get('named_sources'):
                limits += [source['name'] for source in before.get('named_sources', ())]
            if not said.get('exact_format_excerpt'):
                limits.append(before.get('exact_format_excerpt'))
            lost = sum(field.get('qualifies_item') is True and not field.get('date_window') for field in before['fields'])
            return list_goal_in_words(new, *filter(None, limits)), lost, []
        after = dict(new['itemized'])
        if not {'minimum', 'requested_count'} & said.keys() and 'minimum' in before:
            after.update({key: before[key] for key in ('minimum', 'minimum_stated') if key in before})
        for key in ('named_sources', 'exact_format_excerpt'):
            if key in before:
                after.setdefault(key, deepcopy(before[key]))
        days = [] if _day_fields(after) else deepcopy(_day_fields(before))
        after = _with_days(after, days)
        kept = {field['id'] for field in after['fields']}
        lost = sum(field.get('qualifies_item') is True and field['id'] not in kept for field in before['fields'])
        return {**new, 'itemized': after}, lost, days

    def _settle_carried_goals(self, carried, plan, errors, reopened, earlier, metadata):
        """An earlier question's open goal is still asked for only if the plan of this message names it again.

        Otherwise it stays as context. Actions and files always stay required. The first plan that names a goal decides.
        """
        named, first = self._accepted_goals(plan, errors), self._first_plan(earlier, metadata)
        asks = any(self.outcomes[name]['required'] for name in named if name in self.outcomes)
        for name in self._carried_reads(carried):
            if name not in named and (first and asks or name in reopened):
                self._require(name, False)

    def observe(self, results, metadata, registry, *, scheduled_producer=False, single_report_role=None,
                sourced_report=False, user_message=None, request_time_context=None, preference_sources=(), carried=()):
        """A successful unrelated call never erases a failed prerequisite."""
        from nullion.browser_capture_contract import SNAPSHOT_ACTIONS, control_repair_ids
        from nullion.tool_repair_contract import inspection_recovery_tools, prerequisite_recovery_tools, tool_repair_kind
        results = list(results)
        allow_retained = getattr(getattr(registry, 'turn_tool_scope_decision', None), 'evidence_policy', None) in {'retained', 'mixed'}
        if scheduled_producer:
            def owns_outcome(row):
                return row.get('kind') not in SCHEDULED_DISPATCH_OUTCOME_KINDS

            # A run writes text, so nothing can prove a list item by item. A plan saved by an older run may still have one.
            producer_outcomes = {fact.pop('id'): fact for key, row in self.outcomes.items() if owns_outcome(row)
                                 for fact in _without_items({**row, 'id': key}, user_message)}
            if producer_outcomes != self.outcomes:
                self.outcomes = producer_outcomes
                self.revision += 1
        known = set(self.observations)
        control_evidence = False
        for index, result in enumerate(results):
            ident = result.invocation_id
            status = str(result.status)
            previous = self.observations.get(ident)
            if ident in known and not (previous and previous['status'] in {'failed', 'denied'} and status == 'completed'):
                continue
            known.add(ident)
            if status not in {'completed', 'failed', 'denied'}:
                continue
            info = metadata.get(ident, {})
            arguments = info.get('arguments') or {}
            # A proposed question is control flow. Its speculative outcome
            # declarations must not become answer gates, even when the model
            # subsequently corrects the source and completes the read.
            # A plan sent back for the watched fact comes again as a whole. Its
            # tracking action waits for the user and must not stay open.
            if (result.tool_name == 'request_tool_scope' and arguments.get('source_choice_requested') is not True
                    and not (isinstance(result.output, dict) and result.output.get('reason') == 'tracked_fact_missing')
                    and (any(key in arguments for key in ('required_outcomes', 'outcome_updates'))
                         or not self.outcomes and status == 'completed' and isinstance(result.output, dict)
                         and result.output.get('initial_public_search'))):
                from nullion.plan_repair import apply_new_plan
                from nullion.request_outcomes import (
                    RUNTIME_PROVEN_KINDS,
                    accepted_record,
                    align_initial_search,
                    apply_scope,
                    refusal_record,
                    snapshot,
                )
                from jsonschema.exceptions import ValidationError
                try:
                    declared = arguments if status == 'completed' else {
                        key: arguments[key] for key in ('required_outcomes',) if key in arguments}
                    # Declarations and updates belong to the same execution phase.
                    if isinstance(rows := declared.get('required_outcomes'), list):
                        deferred = (result.output.get('deferred_outcome_ids', ())
                                    if status == 'completed' and isinstance(result.output, Mapping) else ())
                        if deferred or scheduled_producer:
                            outer_ids = set(deferred)
                            if scheduled_producer:
                                outer_ids.update(row['id'] for row in rows if isinstance(row, Mapping)
                                                 and isinstance(row.get('id'), str) and not owns_outcome(row))
                            declared = {**declared, 'required_outcomes': [
                                fact for row in rows if not isinstance(row, Mapping)
                                or (row.get('id') not in deferred and (not scheduled_producer or owns_outcome(row)))
                                for fact in (_without_items(row, user_message) if scheduled_producer else [row])]}
                            if isinstance(updates := declared.get('outcome_updates'), list):
                                declared['outcome_updates'] = [
                                    row for row in updates if not isinstance(row, Mapping)
                                    or not isinstance(row.get('id'), str) or row['id'] not in outer_ids]
                    errors = []
                    if not sourced_report and isinstance(rows := declared.get('required_outcomes'), list):
                        kept = []
                        for row in rows:
                            if isinstance(row, Mapping) and row.get('kind') == 'source_checks':
                                errors.append({'id': row.get('id'), 'error': 'Source checks require a sourced scheduled report'})
                            else:
                                kept.append(row)
                        if errors:
                            declared = {**declared, 'required_outcomes': kept}
                    canonical, alias_paths, new_aliases = None, {}, {}
                    if single_report_role:
                        declared, canonical, alias_paths, new_aliases = _reuse_single_report_outcome(
                            self.outcomes, declared, result, results[:index], single_report_role)
                    declared = _retain_file_contract_during_shell_check(self.outcomes, declared, result, results[:index])
                    from collections import Counter
                    field_decisions = Counter()

                    def strict(outcomes, scope):
                        decisions = Counter()
                        applied = apply_scope(outcomes, scope, results[:index],
                            allow_retained=allow_retained, registry=registry, sourced_report=sourced_report,
                            user_message=user_message, request_time_context=request_time_context,
                            field_decisions=decisions, preference_sources=preference_sources, scope_receipt=result)
                        field_decisions.update(decisions)
                        return applied

                    reopened = self._reopen_named_goals(carried, arguments) if status == 'completed' else []
                    own_days = ()
                    if self._kept_days and isinstance(rows := declared.get('required_outcomes'), list):
                        # A day that was only taken over can still be corrected, once, by a plan that names one.
                        own_days = tuple(row['id'] for row in rows if isinstance(row, Mapping) and isinstance(row.get('id'), str)
                                         and row['id'] in self._kept_days and isinstance(row.get('itemized'), Mapping)
                                         and (row['itemized'].get('timing') or _day_fields(row['itemized'])))
                        # The same list sent again says nothing about the day that it took over.
                        declared = {**declared, 'required_outcomes': [
                            {**row, 'itemized': _with_days(row['itemized'], self._kept_days.get(row.get('id')))}
                            if isinstance(row, Mapping) and isinstance(row.get('id'), str)
                            and isinstance(row.get('itemized'), Mapping) else row for row in rows]}
                    scope = {**{key: value for key, value in declared.items() if key != 'outcome_updates'
                                and (key != 'capabilities' or isinstance(value, list))},
                             **{key: result.output[key] for key in ('capabilities', 'public_source_scope')
                                if status == 'completed' and isinstance(result.output, Mapping) and result.output.get(key)}}
                    open_goals = () if status != 'completed' else (
                        carried if self._first_plan(results[:index], metadata) else own_days)
                    changed = self._changed_carried_goals(open_goals, scope, strict)
                    planned, declared, plan_notes, refused = apply_new_plan(strict,
                        {name: row for name, row in self.outcomes.items() if name not in changed}, scope,
                        clock=request_time_context, updates=declared.get('outcome_updates'), request=user_message,
                        **({'searches': result.output.get('initial_public_search'),
                            'tools': result.output.get('selected_tool_names') or ()}
                           if status == 'completed' and isinstance(result.output, Mapping)
                           and not (scheduled_producer or sourced_report) else {}))
                    for name, old in changed.items():
                        if name in planned:
                            planned[name], lost, days = self._keep_unmentioned_limits(name, old, planned[name], declared)
                            self._kept_days.pop(name, None)
                            if days:
                                self._kept_days[name] = days
                            field_decisions['narrowed_list_conditions_gone'] += lost
                    # A changed form that could not be read leaves the earlier one open.
                    self.outcomes = {**{name: row for name, row in changed.items() if name not in planned}, **planned}
                    if plan_notes:
                        result.response_requirements = {**(result.response_requirements or {}),
                            '_plan_repairs': list(plan_notes)}
                    errors.extend(refused)
                    if (status == 'completed' and isinstance(result.output, dict)
                            and isinstance(searches := result.output.get('initial_public_search'), list)):
                        result.output['initial_public_search'] = align_initial_search(
                            searches, declared.get('required_outcomes'), self.outcomes)
                    if field_decisions := +field_decisions:
                        result.response_requirements = {**(result.response_requirements or {}),
                            '_outcome_field_decisions': dict(field_decisions)}
                    if new_aliases and not refused:
                        result.output['report_outcome_aliases'] = dict.fromkeys(new_aliases, canonical)
                        result.response_requirements = {**(result.response_requirements or {}),
                            '_scheduled_report_outcome_alias_paths': new_aliases}
                    for row in declared.get('outcome_updates', []):
                        if (isinstance(row, Mapping) and row.get('id') is not None
                                and row['id'] == (result.response_requirements or {}).get('_saved_file_goal')):
                            continue  # The cited saved file is attached and proven already.
                        try:
                            if isinstance(row, Mapping) and isinstance(row.get('id'), str):
                                alias_path = alias_paths.get(row['id'])
                            else:
                                alias_path = None
                            if alias_path and row.get('status') in ('pending', 'blocked'):
                                continue
                            if not alias_path and self.outcomes.get(row['id'], {}).get('kind') in RUNTIME_PROVEN_KINDS:
                                continue  # The runtime proves these itself, so there is nothing to refuse.
                            requested = {**row, 'id': canonical} if alias_path else row
                            updated = apply_scope(self.outcomes, {'outcome_updates': [requested]}, results[:index],
                                allow_retained=allow_retained, registry=registry, sourced_report=sourced_report)
                            if alias_path:
                                from nullion.artifact_lifecycle import identity

                                if any(not isinstance(ref['value'], str) or identity(ref['value']) != alias_path
                                       for ref in updated[canonical]['evidence']):
                                    raise ValueError('A report revision must bind the same native report path')
                            self.outcomes = updated
                            result.response_requirements = {**(result.response_requirements or {}), '_goal_updates': [
                                *(result.response_requirements or {}).get('_goal_updates', ()),
                                accepted_record(requested, updated, results[:index])]}
                        except (ValueError, TypeError, KeyError, IndexError, ValidationError) as error:
                            outcome_id = row.get('id') if isinstance(row, Mapping) else None
                            detail = {'id': outcome_id, 'error': str(error)[:600], 'error_type': type(error).__name__}
                            errors.append(detail)
                            result.response_requirements = {**(result.response_requirements or {}), '_goal_refusals': [
                                *(result.response_requirements or {}).get('_goal_refusals', ()),
                                refusal_record(error, row, self.outcomes, results[:index])]}
                    if status == 'completed':
                        self._settle_carried_goals(carried, arguments, errors, reopened, results[:index], metadata)
                    if errors:
                        result.output['outcome_validation_errors'] = errors
                        result.output['outcome_validation_error'] = errors[0]['error']
                    result.output['request_outcomes'] = snapshot(self.outcomes)
                    if errors and not self.outcomes:
                        # A refused plan leaves work open. It never reads as done.
                        result.output['request_outcomes']['satisfied'] = False
                except (ValueError, TypeError, KeyError, IndexError, ValidationError) as error:
                    result.output['outcome_validation_error'] = str(error)[:600]
                    result.output['request_outcomes'] = snapshot(self.outcomes)
                    if not self.outcomes:
                        result.output['request_outcomes']['satisfied'] = False
            signature = fingerprint([result.tool_name, info.get('arguments')]) if 'arguments' in info else ''
            output = result.output if isinstance(result.output, Mapping) else {}
            if output.get("verified_pages"):
                from nullion.browser_verified_records import verified_browser_pages

                self.browser_provider_snapshots = verified_browser_pages(
                    (result,), previous=self.browser_provider_snapshots
                )
            useful = status == 'completed' and output.get('goal_status') != 'blocked' and output.get('terminal_user_action_required') is not True
            self.observations[ident] = {'tool_name': result.tool_name, 'status': status,
                                       'signature': signature, 'useful': useful}
            if useful and (result.tool_name in SNAPSHOT_ACTIONS or result.tool_name == 'browser_extract_text'):
                control_evidence = True
            if useful and self.issues and arguments:
                corrected = list(_corrected_proposals(self.open_issues, arguments, registry, result.tool_name))
                if corrected:
                    self.observations[ident]['corrected_proposals'] = corrected
            if status in {'failed', 'denied'}:
                recovery = output.get('recovery')
                recovery = recovery if isinstance(recovery, Mapping) else {}
                # Tool-owned required reads and registered continuations are
                # recovery opportunities, not permission to execute them.
                kind = tool_repair_kind(result)
                declared = recovery.get('required_tool_names') if kind else ()
                names = list(declared) if isinstance(declared, (list, tuple)) else []
                names.extend(prerequisite_recovery_tools(result))
                inspect = inspection_recovery_tools(result)
                names.extend(inspect)
                from nullion.tools import native_tool_metadata
                from nullion.tool_repair_contract import non_effecting_failure

                spec = native_tool_metadata(registry, result.tool_name)
                names.extend(getattr(spec, 'continuation_tools', ()))
                repairable = status == 'failed' and output.get('terminal_user_action_required') is not True and bool(names or kind or output.get('retryable') is True)
                self.issues[ident] = {'tool_name': result.tool_name, 'signature': signature,
                    'state': 'open', 'reason': str(output.get('failure_reason') or output.get('reason') or 'tool_failed')[:120],
                    'recovery_tools': list(dict.fromkeys(name for name in names if isinstance(name, str)))[:12],
                    'repairable': repairable, 'evidence_ids': [],
                    **({'inspection_required': True} if inspect else {}),
                    'supersedable': non_effecting_failure(result, getattr(spec, 'side_effect_class', None))
                                    and not output.get('uncertain_write') and not output.get('terminal_user_action_required')}
                if (kind == 'correct_arguments' and output.get('executed') is False
                        and result.tool_name != 'code_mode' and arguments):
                    from nullion.tool_repair_contract import missing_required_arguments

                    missing = missing_required_arguments(recovery['argument_constraints'], arguments)
                    if missing:
                        self.issues[ident]['missing_arguments'] = missing
                    self.issues[ident]['proposal'] = _proposal_signature(arguments, registry, result.tool_name, missing)
            self.revision += 1
        if self.issues:
            # Runtime-owned receipts also reconcile corrected preflight
            # proposals whose arguments necessarily differ from the rejection.
            recovered = recovered_failure_ids(results)
            for index, result in enumerate(results):
                issue = self.issues.get(result.invocation_id)
                if not issue or issue['state'] != 'open':
                    continue
                if result.invocation_id in recovered:
                    issue.update(state='recovered', evidence_ids=list(result.recovered_by))
                elif (control_evidence and result.tool_name in SNAPSHOT_ACTIONS
                      and tool_repair_kind(result) == 'correct_arguments'
                      and (proof := control_repair_ids(results, index, metadata))):
                    issue.update(state='recovered', evidence_ids=list(proof))
            self._apply_resolutions(results)
            self.phase = 'recovering' if self.open_issues else 'executing'
        self._refresh_evidence(results, registry, allow_retained=allow_retained, sourced_report=sourced_report)

    def _apply_resolutions(self, results, *, verified=False):
        """Project native corrections, then propagate their exact IDs through stopped programs."""
        from collections import Counter, defaultdict

        from nullion.browser_capture_contract import SNAPSHOT_ACTIONS
        from nullion.request_outcomes import _reused_observation
        from nullion.tool_repair_contract import non_effecting_failure, stopped_native_operation

        counts = Counter(row.invocation_id for row in results)
        completed = {}
        by_tool = defaultdict(list)
        programs = []
        rejected = defaultdict(set)
        if verified:
            for key, issue in self.issues.items():
                rejected[issue['tool_name']].add(issue.get('proposal') or issue['signature'] or key)
        selected = {ref['invocation_id'] for outcome in self.outcomes.values() if outcome.get('status') == 'verified'
                    for ref in outcome.get('evidence', ()) if ref.get('invocation_id')} if verified else set()
        for index in range(len(results) - 1, -1, -1):
            row = results[index]
            ident = row.invocation_id
            if not ident or counts[ident] != 1:
                continue
            if (row.status == 'completed' and not row.error and self.observations.get(ident, {}).get('useful')
                    and not _reused_observation(row)):
                # A resumed approval completes the original invocation itself.
                if (issue := self.issues.get(ident)) and issue['tool_name'] == row.tool_name:
                    issue.update(state='recovered', evidence_ids=[ident])
                completed[ident] = index
                by_tool[row.tool_name].append(row)
                continue
            issue = self.issues.get(ident)
            if not issue or issue['state'] != 'open' or row.status != 'failed' or row.tool_name in SNAPSHOT_ACTIONS:
                continue
            if row.tool_name == 'code_mode' and issue['reason'] == 'code_mode_operation_stopped':
                programs.append((index, row, issue))
                continue
            if not issue.get('supersedable'):
                continue
            candidates = by_tool.get(row.tool_name, ())
            # A later exact retry is sufficient on its own. Program text is
            # never a call identity because its inputs include saved variables.
            if row.tool_name != 'code_mode' and issue['signature']:
                exact = next((r for r in reversed(candidates)
                              if self.observations[r.invocation_id]['signature'] == issue['signature']), None)
                if exact is not None:
                    issue.update(state='recovered', evidence_ids=[exact.invocation_id])
                    continue
            if not verified or not issue['repairable']:
                continue
            if row.tool_name == 'code_mode':
                # A rejected program never ran. Its replacement must have run
                # with one of the native IDs selected by review, if supplied.
                candidates = [r for r in candidates if not selected or any(
                    op.get('status') == 'completed' and op.get('reused') is False
                    and op.get('invocation_id') in selected and op.get('invocation_id') in completed
                    for op in r.output.get('operations', ()) if isinstance(op, Mapping)
                )]
            elif not issue.get('proposal') and len(rejected[row.tool_name]) > 1:
                # Request-level verification cannot choose between distinct
                # rejected targets. Their exact retries were handled above.
                continue
            else:
                candidates = [r for r in candidates if (not selected or r.invocation_id in selected)
                              and (not issue.get('proposal')
                                   or ident in self.observations[r.invocation_id].get('corrected_proposals', ()))]
            if len(candidates) == 1:
                issue.update(state='recovered', evidence_ids=[candidates[0].invocation_id])

        for index, program, issue in programs:
            if not (stopped := stopped_native_operation(program, results)):
                continue
            child, kind = stopped
            native = self.issues.get(child.invocation_id)
            if (native and native['state'] == 'recovered' and non_effecting_failure(child, kind)
                    and native['evidence_ids'] and all(completed.get(key, -1) > index for key in native['evidence_ids'])):
                issue.update(state='recovered', evidence_ids=list(native['evidence_ids']))
        for result in results:
            issue = self.issues.get(result.invocation_id)
            if issue and issue['state'] == 'recovered':
                result.recovered_by = tuple(issue['evidence_ids'])

    @property
    def open_issues(self):
        return {key: issue for key, issue in self.issues.items() if issue['state'] == 'open'}

    def recovery_context(self, registry, *, include_outcomes=False):
        if self.recovery_rounds >= MAX_RECOVERY_ROUNDS:
            return None
        allowed = {spec.name for spec in registry.list_specs()}
        issues = {key: issue for key, issue in self.open_issues.items()
                  if issue['repairable'] and (set(issue['recovery_tools']) & allowed
                      or not issue.get('inspection_required') and issue['tool_name'] in allowed)}
        from nullion.request_outcomes import pending, snapshot
        unresolved = pending(self.outcomes) if include_outcomes else {}
        if not issues and not unresolved:
            return None
        digest = fingerprint([issues, unresolved])
        if digest == self.last_recovery_digest:
            return None
        self.last_recovery_digest = digest
        self.recovery_rounds += 1
        self.phase = 'recovering'
        return {'kind': 'workflow_recovery', 'workflow_id': self.workflow_id,
                'remaining_recovery_rounds': MAX_RECOVERY_ROUNDS - self.recovery_rounds,
                'open_issues': issues,
                **({'request_outcomes': snapshot(self.outcomes)} if self.outcomes else {}),
                'completed_evidence_ids': [key for key, row in self.observations.items() if row['useful']][-48:]}

    def finish(self, results, *, verified=False, suspended=False, failed=False, delivered=False):
        from nullion.request_outcomes import satisfied
        if self.outcomes and not satisfied(self.outcomes):
            verified, failed = False, True
        if verified and not (suspended or failed) and self.issues:
            self._apply_resolutions(results, verified=True)
        self.phase = ('awaiting_approval' if suspended else 'blocked' if failed else
                      'delivered' if delivered else 'verified' if verified else 'blocked' if self.open_issues else 'completed')
        self.revision += 1

    def to_dict(self):
        return {'version': 1, 'workflow_id': self.workflow_id, 'conversation_id': self.conversation_id,
                'goal_digest': self.goal_digest, 'phase': self.phase, 'observations': self.observations,
                'issues': self.issues, 'recovery_rounds': self.recovery_rounds,
                'last_recovery_digest': self.last_recovery_digest, 'revision': self.revision,
                **({'discovered_sources': self.discovered_sources} if self.discovered_sources else {}),
                **({'browser_provider_snapshots': self.browser_provider_snapshots}
                   if self.browser_provider_snapshots else {}),
                **({'outcomes': self.outcomes} if self.outcomes else {}),
                **({'findings': self.findings} if self.findings else {}),
                **({'portions': self.portions} if self.portions else {})}

    @classmethod
    def restore(cls, value, *, workflow_id, conversation_id, goal_digest):
        if not isinstance(value, Mapping) or any(value.get(key) != expected for key, expected in (
                ('workflow_id', workflow_id), ('conversation_id', conversation_id), ('goal_digest', goal_digest))):
            return cls(workflow_id, conversation_id, goal_digest)
        try:
            if value.get('version') != 1:
                raise ValueError('Unsupported checkpoint')
            observations = value.get('observations')
            issues = value.get('issues')
            outcomes = value.get('outcomes') or {}
            if (not isinstance(outcomes, dict) or len(outcomes) > 32
                    or any(not isinstance(row, dict) or not isinstance(row.get('description'), str)
                        or type(row.get('required')) is not bool
                        or row.get('status') not in {'pending', 'verified', 'blocked'}
                        or not isinstance(row.get('evidence'), list) for row in outcomes.values())):
                raise ValueError('Invalid request outcomes')
            # Persisted obligations survive a malformed/stale evidence entry.
            # Discard its authority, rather than dropping the required work.
            from jsonschema import validate, ValidationError
            from nullion.notebook import readable, readable_portions
            from nullion.request_outcomes import scope_properties, valid_selected_artifact_binding
            schema = scope_properties()
            evidence_schema = schema['outcome_updates']['items']['properties']['evidence']
            outcome_kinds = schema['required_outcomes']['items']['properties']['kind']['enum']
            for row in outcomes.values():
                row.setdefault('kind', 'fact')
                valid_kind = isinstance(row['kind'], str) and row['kind'] in outcome_kinds
                try:
                    if not valid_kind:
                        raise ValueError('Invalid outcome kind')
                    if '_selected_artifact' in row and (
                            row['kind'] != 'artifact' or not valid_selected_artifact_binding(row['_selected_artifact'])):
                        row.pop('_selected_artifact')
                        raise ValueError('Invalid artifact binding')
                    validate([{k: v for k, v in ref.items() if k != 'receipt'}
                        for ref in row['evidence']], evidence_schema)
                    if row['status'] != 'pending' and (not row['evidence'] or
                            any(not isinstance(ref.get('receipt'), str) for ref in row['evidence'])):
                        raise ValueError('Missing native receipt')
                except (ValidationError, ValueError, AttributeError, TypeError):
                    row.update(status='pending', evidence=[])
                    if not valid_kind:
                        row['kind'] = 'fact'
            if not isinstance(observations, dict) or not isinstance(issues, dict):
                raise ValueError('Invalid evidence')
            if any(not isinstance(row, dict) or row.get('status') not in {'completed', 'failed', 'denied'}
                   for row in observations.values()):
                raise ValueError('Invalid observations')
            if any(not isinstance(row, dict) or row.get('state') not in {'open', 'recovered'}
                   or not isinstance(row.get('evidence_ids'), list)
                   or not isinstance(row.get('recovery_tools'), list)
                   or not isinstance(row.get('signature'), str)
                   for row in issues.values()):
                raise ValueError('Invalid issues')
            browser_snapshots = value.get("browser_provider_snapshots")
            if isinstance(browser_snapshots, list) and browser_snapshots:
                from nullion.browser_verified_records import verified_browser_pages

                browser_snapshots = verified_browser_pages((), previous=browser_snapshots)
            else:
                browser_snapshots = []
            return cls(workflow_id, conversation_id, goal_digest, phase=str(value.get('phase', 'executing')),
                       outcomes={key: dict(row) for key, row in outcomes.items()},
                       browser_provider_snapshots=browser_snapshots, findings=readable(value.get('findings')),
                       portions=readable_portions(value.get('portions')),
                       observations=dict(observations), issues={k: dict(v) for k, v in issues.items()},
                       recovery_rounds=min(MAX_RECOVERY_ROUNDS, max(0, int(value.get('recovery_rounds') or 0))),
                       last_recovery_digest=str(value.get('last_recovery_digest') or ''),
                       revision=max(0, int(value.get('revision') or 0)),
                       discovered_sources=dict(value.get('discovered_sources') or {})
                           if isinstance(value.get('discovered_sources'), Mapping) else {})
        except (TypeError, ValueError):
            return cls(workflow_id, conversation_id, goal_digest)



class WorkflowCheckpointStore:
    """Which requests are at work right now, so that Nullion isn't restarted in the middle of one.

    No goal, proof or page is saved here. A running request has them in memory, a paused one in its own record.
    """
    def __init__(self, path):
        self.path = Path(path)
        with self.connect() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS workflow_checkpoints (
                workflow_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL,
                goal_digest TEXT NOT NULL, payload TEXT NOT NULL,
                updated_at TEXT NOT NULL)""")

    def connect(self):
        # Longer than a short write by another thread, short enough for a busy chat turn.
        return sqlite_connection(str(self.path), timeout=2)

    def save(self, checkpoint):
        payload = json.dumps({'phase': checkpoint.phase, 'revision': checkpoint.revision})
        with self.connect() as db:
            db.execute("""INSERT INTO workflow_checkpoints VALUES (?,?,?,?,?)
                ON CONFLICT(workflow_id) DO UPDATE SET
                    payload=excluded.payload, updated_at=excluded.updated_at""",
                       (checkpoint.workflow_id, checkpoint.conversation_id, checkpoint.goal_digest, payload,
                        datetime.now(timezone.utc).isoformat()))

    def remove(self, workflow_ids):
        with self.connect() as db:
            db.executemany('DELETE FROM workflow_checkpoints WHERE workflow_id=?', [(key,) for key in workflow_ids])

    def remove_older(self, limit):
        """Rows that a crash left behind, and rows of earlier versions, which still held passages of what was read."""
        with self.connect() as db:
            db.execute('PRAGMA secure_delete=ON')
            return db.execute('DELETE FROM workflow_checkpoints WHERE updated_at<?', (limit.isoformat(),)).rowcount


@lru_cache(maxsize=8)
def _checkpoint_store(path):
    return WorkflowCheckpointStore(path)


def checkpoint_for_state(state):
    """Allocate lazily for tool work; plain turns do no checkpoint I/O."""
    checkpoint = state.get('workflow_checkpoint')
    if isinstance(checkpoint, WorkflowCheckpoint):
        return checkpoint
    selected = (state.get('tool_flow_context') or {}).get('selected_request_context') or {}
    if (not (state.get('tool_results') or selected.get('required_outcomes')) or not state.get('cleanup_scope')
            or not all(key in state for key in ('principal_id', 'conversation_id', 'user_message'))
            or not callable(getattr(state.get('tool_registry'), 'get_spec', None))):
        return None
    saved = state.get('workflow_checkpoint_snapshot') or {}
    goal_digest = fingerprint([state['principal_id'], state['user_message']])
    workflow_id = (saved.get('workflow_id') if isinstance(saved, Mapping)
        and saved.get('conversation_id') == state['conversation_id'] and saved.get('goal_digest') == goal_digest else None)
    checkpoint = WorkflowCheckpoint.restore(saved, workflow_id=workflow_id or state['cleanup_scope'],
        conversation_id=state['conversation_id'], goal_digest=goal_digest)
    if not checkpoint.outcomes and selected.get('required_outcomes'):
        from nullion.request_outcomes import apply_scope
        from nullion.scheduled_artifact_contract import sourced_scheduled_report
        from nullion.plan_repair import LOST_LIMITS

        inherited = selected['required_outcomes']
        checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
            {key: value for key, value in row.items() if key not in LOST_LIMITS} for row in inherited]}, [],
                                          binding_request=selected.get('original_request'),
                                          coverage_scopes=selected.get('coverage_scopes'),
                                          sourced_report=sourced_scheduled_report(state))
        for row in inherited:
            checkpoint.outcomes[row['id']].update({key: row[key] for key in LOST_LIMITS if key in row})
    state['workflow_checkpoint'] = checkpoint
    return checkpoint


def observe_state(state):
    checkpoint = checkpoint_for_state(state)
    if checkpoint is not None:
        from nullion.scheduled_artifact_contract import single_html_report_role, sourced_scheduled_report

        flow = state.get('tool_flow_context') or {}
        scheduled_producer = flow.get('scheduled_task_run') is True
        single_report_role = None
        if scheduled_producer and ('scheduled_artifact_deliverables' in flow
                                   or flow.get('scheduled_single_html_report') is True):
            single_report_role = single_html_report_role(state)
        checkpoint.observe(state.get('tool_results') or (), state.get('invocation_metadata') or {},
            state['tool_registry'], scheduled_producer=scheduled_producer, single_report_role=single_report_role,
            sourced_report=sourced_scheduled_report(state), user_message=state.get('user_message'),
            request_time_context=flow.get('request_time_context'),
            carried=() if scheduled_producer else tuple(
                row['id'] for row in (flow.get('selected_request_context') or {}).get('required_outcomes') or ()),
            preference_sources=(flow.get('known_user_context'), flow.get('user_profile_context')))
    return checkpoint


def _progress_store(state):
    path = getattr(state.get('runtime_store'), '_memory_checkpoint_path', None)
    return None if path is None else _checkpoint_store(str(path))


def persist_state(state):
    checkpoint = state.get('workflow_checkpoint')
    if checkpoint is None:
        return
    try:
        if (store := _progress_store(state)) is not None:
            store.save(checkpoint)
    except (sqlite3.Error, OSError):
        # Progress remains in graph/resume state. A busy diagnostics row must
        # never abort an otherwise completed action or restart that action.
        logger.warning('Could not persist workflow progress', exc_info=True)


def end_progress(started, final):
    """Remove the row on every way a request can end. A plain chat turn never had one."""
    checkpoint = final.get('workflow_checkpoint')
    if checkpoint is None and final is not started:
        return
    saved = started.get('workflow_checkpoint_snapshot') or {}
    keys = {started.get('cleanup_scope'), saved.get('workflow_id'), getattr(checkpoint, 'workflow_id', None)} - {None}
    try:
        if (store := _progress_store(started)) is not None:
            store.remove(keys)
    except (sqlite3.Error, OSError):
        # Doctor removes a row that stays behind.
        logger.warning('Could not remove the progress of an ended request', exc_info=True)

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
MAX_CHECKPOINT_BYTES = 64_000
# The outer scheduler owns these receipts after the report producer returns.
SCHEDULED_DISPATCH_OUTCOME_KINDS = frozenset({'scheduled_delivery', 'schedule_disabled'})


def fingerprint(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()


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
    # Process-local only. Restoring a checkpoint must always observe the live receipts.
    _discovery_snapshot: tuple | None = field(default=None, init=False, repr=False, compare=False)
    _fact_snapshot: tuple | None = field(default=None, init=False, repr=False, compare=False)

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

    def observe(self, results, metadata, registry, *, scheduled_producer=False, single_report_role=None,
                sourced_report=False, user_message=None, request_time_context=None, preference_sources=()):
        """A successful unrelated call never erases a failed prerequisite."""
        from nullion.tool_repair_contract import prerequisite_recovery_tools, tool_repair_kind
        results = list(results)
        allow_retained = getattr(getattr(registry, 'turn_tool_scope_decision', None), 'evidence_policy', None) in {'retained', 'mixed'}
        if scheduled_producer:
            def owns_outcome(row):
                return row.get('kind') not in SCHEDULED_DISPATCH_OUTCOME_KINDS

            producer_outcomes = {key: row for key, row in self.outcomes.items() if owns_outcome(row)}
            if len(producer_outcomes) != len(self.outcomes):
                self.outcomes = producer_outcomes
                self.revision += 1
        known = set(self.observations)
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
            if (result.tool_name == 'request_tool_scope' and arguments.get('source_choice_requested') is not True
                    and any(key in arguments for key in ('required_outcomes', 'outcome_updates'))):
                from nullion.request_outcomes import apply_scope, snapshot
                from jsonschema.exceptions import ValidationError
                try:
                    declared = arguments if status == 'completed' else {
                        key: arguments[key] for key in ('required_outcomes',) if key in arguments}
                    # Declarations and updates belong to the same execution phase.
                    if isinstance(rows := declared.get('required_outcomes'), list):
                        deferred = (result.output.get('deferred_outcome_ids', ())
                                    if status == 'completed' and isinstance(result.output, Mapping)
                                    and result.output.get('tracking_question_deferred') is True else ())
                        if deferred or scheduled_producer:
                            outer_ids = set(deferred)
                            if scheduled_producer:
                                outer_ids.update(row['id'] for row in rows if isinstance(row, Mapping)
                                                 and isinstance(row.get('id'), str) and not owns_outcome(row))
                            declared = {**declared, 'required_outcomes': [
                                row for row in rows if not isinstance(row, Mapping)
                                or (row.get('id') not in deferred and (not scheduled_producer or owns_outcome(row)))]}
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
                    self.outcomes = apply_scope(self.outcomes,
                        {**{key: value for key, value in declared.items() if key != 'outcome_updates'},
                         **{key: result.output[key] for key in ('capabilities', 'public_source_scope')
                            if status == 'completed' and isinstance(result.output, Mapping) and result.output.get(key)}},
                        results[:index],
                        allow_retained=allow_retained, registry=registry, sourced_report=sourced_report,
                        user_message=user_message, request_time_context=request_time_context,
                        field_decisions=field_decisions, preference_sources=preference_sources)
                    if field_decisions:
                        result.response_requirements = {**(result.response_requirements or {}),
                            '_outcome_field_decisions': dict(field_decisions)}
                    if new_aliases:
                        result.output['report_outcome_aliases'] = dict.fromkeys(new_aliases, canonical)
                        result.response_requirements = {**(result.response_requirements or {}),
                            '_scheduled_report_outcome_alias_paths': new_aliases}
                    for row in declared.get('outcome_updates', []):
                        try:
                            if isinstance(row, Mapping) and isinstance(row.get('id'), str):
                                alias_path = alias_paths.get(row['id'])
                            else:
                                alias_path = None
                            if alias_path and row.get('status') in ('pending', 'blocked'):
                                continue
                            requested = {**row, 'id': canonical} if alias_path else row
                            updated = apply_scope(self.outcomes, {'outcome_updates': [requested]}, results[:index],
                                allow_retained=allow_retained, registry=registry, sourced_report=sourced_report)
                            if alias_path:
                                from nullion.artifact_lifecycle import identity

                                if any(not isinstance(ref['value'], str) or identity(ref['value']) != alias_path
                                       for ref in updated[canonical]['evidence']):
                                    raise ValueError('A report revision must bind the same native report path')
                            self.outcomes = updated
                        except (ValueError, TypeError, KeyError, IndexError, ValidationError) as error:
                            outcome_id = row.get('id') if isinstance(row, Mapping) else None
                            detail = {'id': outcome_id, 'error': str(error)[:600], 'error_type': type(error).__name__}
                            errors.append(detail)
                    if errors:
                        result.output['outcome_validation_errors'] = errors
                        result.output['outcome_validation_error'] = errors[0]['error']
                    result.output['request_outcomes'] = snapshot(self.outcomes)
                except (ValueError, TypeError, KeyError, IndexError, ValidationError) as error:
                    result.output['outcome_validation_error'] = str(error)[:600]
                    result.output['request_outcomes'] = snapshot(self.outcomes)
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
            if useful and signature:
                for failure_id, issue in self.issues.items():
                    if issue['state'] == 'open' and issue['signature'] == signature:
                        issue.update(state='recovered', evidence_ids=[ident])
            if status in {'failed', 'denied'}:
                recovery = output.get('recovery')
                recovery = recovery if isinstance(recovery, Mapping) else {}
                # Tool-owned required reads and registered continuations are
                # recovery opportunities, not permission to execute them.
                kind = tool_repair_kind(result)
                declared = recovery.get('required_tool_names') if kind else ()
                names = list(declared) if isinstance(declared, (list, tuple)) else []
                names.extend(prerequisite_recovery_tools(result))
                try:
                    names.extend(registry.get_spec(result.tool_name).continuation_tools)
                except (KeyError, AttributeError):
                    pass
                repairable = status == 'failed' and output.get('terminal_user_action_required') is not True and bool(names or kind or output.get('retryable') is True)
                self.issues[ident] = {'tool_name': result.tool_name, 'signature': signature,
                    'state': 'open', 'reason': str(output.get('failure_reason') or output.get('reason') or 'tool_failed')[:120],
                    'recovery_tools': list(dict.fromkeys(name for name in names if isinstance(name, str)))[:12],
                    'repairable': repairable, 'evidence_ids': []}
            self.revision += 1
        if self.issues:
            # Runtime-owned receipts also reconcile corrected preflight
            # proposals whose arguments necessarily differ from the rejection.
            recovered = recovered_failure_ids(results)
            for result in results:
                if result.invocation_id in recovered and result.invocation_id in self.issues:
                    self.issues[result.invocation_id].update(state='recovered', evidence_ids=list(result.recovered_by))
            self.phase = 'recovering' if self.open_issues else 'executing'
        self._refresh_evidence(results, registry, allow_retained=allow_retained, sourced_report=sourced_report)
        # Re-apply persisted resolutions to live result objects after a resume.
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
                  if issue['repairable'] and (set(issue['recovery_tools']) & allowed or issue['tool_name'] in allowed)}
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
        if verified:
            evidence = [r.invocation_id for r in results if r.status == 'completed' and self.observations.get(r.invocation_id, {}).get('useful')]
            for ident, issue in self.open_issues.items():
                if evidence and issue['repairable']:
                    issue.update(state='recovered', evidence_ids=evidence[-48:])
            for result in results:
                issue = self.issues.get(result.invocation_id)
                if issue and issue['state'] == 'recovered':
                    result.recovered_by = tuple(issue['evidence_ids'])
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
                **({'outcomes': self.outcomes} if self.outcomes else {})}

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
                       browser_provider_snapshots=browser_snapshots,
                       observations=dict(observations), issues={k: dict(v) for k, v in issues.items()},
                       recovery_rounds=min(MAX_RECOVERY_ROUNDS, max(0, int(value.get('recovery_rounds') or 0))),
                       last_recovery_digest=str(value.get('last_recovery_digest') or ''),
                       revision=max(0, int(value.get('revision') or 0)),
                       discovered_sources=dict(value.get('discovered_sources') or {})
                           if isinstance(value.get('discovered_sources'), Mapping) else {})
        except (TypeError, ValueError):
            return cls(workflow_id, conversation_id, goal_digest)



class WorkflowCheckpointStore:
    """Small independent row writes; no whole-runtime snapshot on a chat turn."""
    def __init__(self, path):
        self.path = Path(path)
        with self.connect() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS workflow_checkpoints (
                workflow_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL,
                goal_digest TEXT NOT NULL, payload TEXT NOT NULL,
                updated_at TEXT NOT NULL)""")

    def connect(self):
        return sqlite_connection(str(self.path), timeout=.2)

    def load(self, workflow_id, conversation_id, goal_digest):
        from nullion.request_outcomes import expand_stored_outcomes

        with self.connect() as db:
            row = db.execute('SELECT payload FROM workflow_checkpoints WHERE workflow_id=? AND conversation_id=? AND goal_digest=?',
                             (workflow_id, conversation_id, goal_digest)).fetchone()
        return expand_stored_outcomes(json.loads(row[0])) if row else None

    def save(self, checkpoint):
        value = checkpoint.to_dict()
        if checkpoint.outcomes:
            from nullion.request_outcomes import stored_outcomes

            value.update(stored_outcomes(checkpoint.outcomes)[0])
        payload = json.dumps(value, ensure_ascii=False, separators=(',', ':'))
        if len(payload.encode()) > MAX_CHECKPOINT_BYTES:
            # Keep all unresolved facts and the recovery budget. Completed
            # evidence receipts already remain in normal turn persistence.
            value['observations'] = dict(list(value['observations'].items())[-48:])
            value['issues'] = {key: row for key, row in value['issues'].items() if row['state'] == 'open'}
            payload = json.dumps(value, ensure_ascii=False, separators=(',', ':'))
        if len(payload.encode()) > MAX_CHECKPOINT_BYTES:
            raise ValueError('Workflow checkpoint exceeded its bounded state budget')
        with self.connect() as db:
            db.execute("""INSERT INTO workflow_checkpoints VALUES (?,?,?,?,?)
                ON CONFLICT(workflow_id) DO UPDATE SET
                    payload=excluded.payload, updated_at=excluded.updated_at
                WHERE conversation_id=excluded.conversation_id
                    AND goal_digest=excluded.goal_digest
                    AND CAST(json_extract(excluded.payload, '$.revision') AS INTEGER)
                        > CAST(json_extract(workflow_checkpoints.payload, '$.revision') AS INTEGER)""",
                       (checkpoint.workflow_id, checkpoint.conversation_id, checkpoint.goal_digest, payload,
                        datetime.now(timezone.utc).isoformat()))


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
        checkpoint.outcomes = apply_scope({}, {'required_outcomes': selected['required_outcomes']}, [],
                                          binding_request=selected.get('original_request'),
                                          sourced_report=sourced_scheduled_report(state))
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
            preference_sources=(flow.get('known_user_context'), flow.get('user_profile_context')))
    return checkpoint


def persist_state(state):
    checkpoint = state.get('workflow_checkpoint')
    path = getattr(state.get('runtime_store'), '_memory_checkpoint_path', None)
    if checkpoint is None or path is None:
        return
    try:
        _checkpoint_store(str(path)).save(checkpoint)
    except (sqlite3.Error, OSError, ValueError):
        # Progress remains in graph/resume state. A busy diagnostics row must
        # never abort an otherwise completed action or restart that action.
        logger.warning('Could not persist workflow progress', exc_info=True)

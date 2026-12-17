"""Request-owned research accounting and a bounded transition into writing.

Only registered tool metadata and validated primary scope decisions activate
this policy. Prompt text is never classified here. Native receipts stay exact.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from contextvars import copy_context
from copy import deepcopy
from dataclasses import dataclass, field, replace
from functools import wraps
import inspect
import json
import math
import os
import threading
import time

_current = ContextVar('research_budget', default=None)
_EFFORT = {'standard': 1, 'extended': 2, 'exhaustive': 4}
RESEARCH_EFFORTS = ('focused', *_EFFORT)
_FOCUSED_NATIVE_CALLS = 12
_FOCUSED_MODEL_CALLS = 8
_BROWSER_FORM_TOOLS = frozenset({'browser_select_combobox', 'browser_click_id', 'browser_type_id'})
_PAUSE_REASONS = frozenset({'model_call_limit', 'native_call_limit'})
# Previously saved checkpoints can carry a deadline-only writing phase.
_LEGACY_DEADLINES = {1, 2}
_APPROVED_LIMIT_KEYS = ('native_calls', 'model_calls')
_DELIVERY_RESERVE_SECONDS = 2.
_RESEARCH_USAGE_COUNTERS = frozenset({
    'research_native_calls', 'research_model_calls', 'research_writing_calls', 'research_cache_hits',
    'research_writing_phase', 'research_effort_scale', 'research_elapsed_ms', 'research_writing_elapsed_ms',
    'research_model_latency_high_water_ms', 'research_focused', 'research_control_recovery',
})


def _number(name, default):
    try:
        value = float(os.environ.get(name, default))
        return max(1., value) if math.isfinite(value) else float(default)
    except (TypeError, ValueError):
        return float(default)


def is_research_tool(spec, arguments=None, result=None):
    if spec is None:
        return False
    classify = getattr(spec, 'research_observation', None)
    if classify is not None:
        return arguments is None or classify(arguments, result) is True
    if str(getattr(spec.side_effect_class, 'value', spec.side_effect_class)) != 'read':
        return False
    from nullion.turn_context_policy import tool_uses_external_observation
    return tool_uses_external_observation(spec) or bool(set(spec.capability_tags).intersection({'web', 'browser', 'account_read'}))


def _specs(registry):
    method = getattr(registry, 'list_specs', None) or getattr(registry, 'all_specs', None)
    return method() if callable(method) else ()


@dataclass(frozen=True, slots=True)
class ResearchModelAttempt:
    phase: str
    time_limit: float | None


@dataclass
class ResearchBudget:
    effort: str = 'standard'
    control_recovery: bool = False
    questions: tuple[str, ...] = ()
    active: bool = False
    started: float | None = None
    writing_started: float | None = None
    reason: str | None = None
    native_calls: int = 0
    model_calls: int = 0
    writing_calls: int = 0
    cache_hits: int = 0
    writer_forced_stop: bool = False
    source_names: set = field(default_factory=set)
    conditional_sources: dict = field(default_factory=dict)
    required_sources: set[str] = field(default_factory=set)
    attempted_sources: set[str] = field(default_factory=set)
    completed_sources: set[str] = field(default_factory=set)
    reads: dict = field(default_factory=dict)
    local_operations: set = field(default_factory=set)
    paused_at: float | None = None
    approved_limits: dict = field(default_factory=dict)
    model_latency_high_water: float = 0.
    followup_metadata: dict = field(default_factory=dict)
    lock: object = field(default_factory=threading.RLock, repr=False)

    def configure(self, registry, decision=None):
        with self.lock:
            # Scope may be widened during recovery; it cannot reset spent work
            # or repeatedly upgrade a running request's allowance.
            if (not self.control_recovery and self.native_calls == 0 and self.writing_started is None
                    and decision is not None and getattr(decision, 'valid', False)):
                effort = getattr(decision, 'research_effort', 'standard')
                self.effort = effort if effort in RESEARCH_EFFORTS else 'standard'
                self.questions = tuple(getattr(decision, 'research_questions', ()) or ())
                selected = set(getattr(decision, 'requested_tool_names', ()) or ())
                selected.update(getattr(decision, 'required_tool_names', ()) or ())
                for name in selected:
                    try:
                        if is_research_tool(registry.get_spec(name)):
                            self.activate()
                            break
                    except (AttributeError, KeyError):
                        continue
            if self.active:
                self.register_sources(registry)
                if getattr(decision, 'valid', False):
                    required = set(getattr(decision, 'required_tool_names', ()) or ())
                    self.required_sources.update(required & self.source_names)
                    requested = set(getattr(decision, 'requested_tool_names', ()) or ()) | required
                    can_invoke = getattr(registry, 'can_invoke_tool', None)
                    if (self.effort == 'focused' and not self.approved_limits and self.writing_started is None
                            and callable(can_invoke)
                            and any(can_invoke(name) for name in required & {'browser_navigate', 'browser_run_task'})
                            and any(can_invoke(name) for name in requested & _BROWSER_FORM_TOOLS)):
                        # The validated plan requires navigation and has selected
                        # exact form tools. Keep the spent calls as it expands.
                        self.effort = 'standard'
                        self.control_recovery = True

    def source_reservation(self, tool_name):
        if len(self.required_sources) < 2:
            return []
        return sorted(self.required_sources - self.attempted_sources - {tool_name})

    def register_sources(self, registry):
        specs = _specs(registry)
        with self.lock:
            for spec in specs:
                if is_research_tool(spec):
                    self.register_source(spec)

    def register_source(self, spec):
        self.source_names.add(spec.name)
        if (classify := getattr(spec, 'research_observation', None)) is not None:
            self.conditional_sources[spec.name] = classify

    def unconditional_sources(self):
        return self.source_names - self.conditional_sources.keys()

    def source_completed(self, result):
        if result.status != 'completed' or result.tool_name not in self.source_names:
            return False
        metadata = result.response_requirements or {}
        if result.tool_name not in self.conditional_sources or metadata.get('_native_research_observation') is True:
            return True
        receipt = metadata.get('_native_completed_reads')
        if (result.error or not metadata.get('_retained_observation') or not isinstance(receipt, dict)
                or receipt.get('read_only') is not True):
            return False
        from nullion.tools import completed_runtime_tool_names

        return bool(completed_runtime_tool_names([result]) - {result.tool_name})

    def activate(self):
        if not self.active:
            self.active = True
            self.started = time.monotonic()

    def limits(self):
        if self.approved_limits:
            return dict(self.approved_limits)
        scale = _EFFORT.get(self.effort, 1)
        native_calls = int(_number('NULLION_RESEARCH_TOOL_CALLS', 48) * scale)
        model_calls = int(_number('NULLION_RESEARCH_MODEL_CALLS', 16) * scale)
        if self.effort == 'focused':
            native_calls = min(native_calls, _FOCUSED_NATIVE_CALLS)
            model_calls = min(model_calls, _FOCUSED_MODEL_CALLS)
        return {'native_calls': native_calls, 'model_calls': model_calls}

    def finish_research(self, reason):
        if self.writing_started is None:
            # A bounded assessment can report what the sources establish at
            # this point without turning ordinary uncertainty into a budget ask.
            self.reason = ('focused_limit' if self.effort == 'focused' and not self.approved_limits
                           and reason in _PAUSE_REASONS else reason)
            self.writing_started = time.monotonic()

    def writing(self):
        with self.lock:
            if not self.active:
                return False
            limits = self.limits()
            if self.native_calls >= limits['native_calls']:
                self.finish_research('native_call_limit')
            elif self.model_calls >= limits['model_calls']:
                self.finish_research('model_call_limit')
            return self.writing_started is not None

    def writing_remaining(self):
        if not self.writing():
            return None
        now = max(self.writing_started, self.paused_at or time.monotonic())
        return max(0., _number('NULLION_RESEARCH_WRITING_SECONDS', 60)-(now-self.writing_started))

    def exhausted_writer(self):
        return self.writing() and (self.writing_calls >= int(_number('NULLION_RESEARCH_WRITING_CALLS', 8))
                                   or self.writing_remaining() <= 0)

    def answer_seconds(self, attempt_timeout=None):
        writing_window = _number('NULLION_RESEARCH_WRITING_SECONDS', 60)
        # Short evidence-selection responses must not shrink the time already
        # reserved for synthesis from the full retained context.
        reserve = max(writing_window / 2, self.model_latency_high_water * 1.5)
        return min(writing_window * .75, float(attempt_timeout or writing_window), reserve)

    def discretionary_writing_seconds(self, remaining, attempt_timeout, *, next_attempt=False, required_action=False):
        if self.writing_calls + int(next_attempt) >= int(_number('NULLION_RESEARCH_WRITING_CALLS', 8)):
            return None
        delivery_reserve = min(_DELIVERY_RESERVE_SECONDS, remaining / 4)
        available = remaining - self.answer_seconds(attempt_timeout) - delivery_reserve
        writing_window = _number('NULLION_RESEARCH_WRITING_SECONDS', 60)
        # Skip optional work when its allowance is shorter than a response
        # this run already needed. Give the remaining time to composition.
        minimum = min(1., writing_window / 10)
        if not required_action:
            minimum = max(minimum, min(self.model_latency_high_water, float(attempt_timeout or writing_window)))
        return available if available >= minimum else None

    def model_returned(self, elapsed):
        self.model_latency_high_water = max(self.model_latency_high_water, elapsed)

    def prompt(self, *, phase=None):
        if not self.active:
            return ''
        writing = self.writing()
        if phase == 'final_answer':
            guidance = ('Final answer pass. Answer the original request from the evidence already collected. '
                        'Give the supported findings now and name any specific missing fact.')
        elif writing:
            guidance = ('Research is closed. Compose the answer from completed evidence. State unresolved required '
                        'facts explicitly. Do not claim complete coverage from a budget limit. Retained inspection and '
                        'requested local artifacts/actions remain available, but do not search, fetch or widen research again.')
        else:
            guidance = ('Resolve only material questions of the original request. Return a useful supported answer '
                        'as soon as they are resolved. Start independently callable required source tools before repeated '
                        'reads of one source. Honor data dependencies when a later tool needs an earlier result. '
                        'Batch the exact retained windows you need to finish the supported answer. '
                        'Additional alternatives, media or background are optional unless the user required them.')
            if self.effort == 'focused':
                guidance += (' Start with the strongest evidence for the decision. Read a supplied first-party'
                             ' source and any material terms, then prioritize corroboration from the most relevant'
                             ' independent source. Before each new batch, identify one question still open that'
                             ' could materially change the answer. Reuse captured passages and link receipts.'
                             ' If independent evidence is thin, report what remains uncertain without another'
                             ' round of broad searches.')
        return ('\n\nRuntime research state (authoritative): ' + json.dumps({
            'phase': 'writing' if writing else 'research', 'effort': self.effort,
            'native_calls': self.native_calls, 'model_calls': self.model_calls,
            **({'remaining_writing_seconds': round(self.writing_remaining(), 1)} if writing else {}),
            'limits': self.limits(), 'required_questions': list(self.questions), 'reason': self.reason,
            'unattempted_required_source_tools': sorted(self.required_sources - self.attempted_sources)}) + '\n' + guidance)

    def usage(self):
        if not self.active:
            return {}
        return {'research_native_calls': self.native_calls, 'research_model_calls': self.model_calls,
                'research_writing_calls': self.writing_calls, 'research_cache_hits': self.cache_hits,
                'research_writing_phase': int(self.writing()), 'research_effort_scale': _EFFORT.get(self.effort, 1),
                'research_focused': int(self.effort == 'focused'),
                'research_control_recovery': int(self.control_recovery),
                'research_elapsed_ms': int(((self.writing_started or time.monotonic())-self.started)*1000),
                'research_writing_elapsed_ms': int((time.monotonic()-self.writing_started)*1000) if self.writing_started else 0,
                'research_model_latency_high_water_ms': round(self.model_latency_high_water * 1000),
                **{f'research_approved_{key}': value for key, value in self.approved_limits.items()}}

    def restore(self, usage):
        if self.active or not usage.get('research_effort_scale'):
            return
        usage = without_legacy_research_deadline(usage)
        self.active = True
        self.control_recovery = usage.get('research_control_recovery') == 1
        self.effort = ('focused' if usage.get('research_focused') == 1 else next(
            (key for key, scale in _EFFORT.items() if scale == usage['research_effort_scale']), 'standard'))
        self.approved_limits = approved_limits_from_usage(usage)
        self.model_latency_high_water = max(0, int(usage.get('research_model_latency_high_water_ms', 0))) / 1000
        for attr in ('native_calls', 'model_calls', 'writing_calls', 'cache_hits'):
            setattr(self, attr, max(0, int(usage.get('research_'+attr, 0))))
        elapsed = max(0, int(usage.get('research_elapsed_ms', 0)))/1000
        if usage.get('research_writing_phase'):
            self.writing_started = time.monotonic()-max(0, int(usage.get('research_writing_elapsed_ms', 0)))/1000
            self.started = self.writing_started-elapsed
            self.reason = 'retained_research_limit'
        else:
            self.started = time.monotonic()-elapsed

    def remember_followup_metadata(self, spec, principal, result):
        if describe := getattr(spec, 'research_followups', None):
            for name, arguments, metadata in describe(result):
                if arguments and metadata:
                    key = (principal, name, frozenset(arguments.items()))
                    self.followup_metadata[key] = dict(metadata)

    def restore_sources(self, registry, results, *, principal=None):
        if not self.active:
            return
        decision = getattr(registry, 'turn_tool_scope_decision', None)
        self.configure(registry, decision)
        with self.lock:
            if not self.questions and getattr(decision, 'valid', False):
                self.questions = tuple(getattr(decision, 'research_questions', ()) or ())
            completed = {row.tool_name for row in results if self.source_completed(row)}
            self.attempted_sources.update(completed)
            self.completed_sources.update(completed)
            if principal is not None:
                for result in results:
                    try:
                        spec = registry.get_spec(result.tool_name)
                    except (AttributeError, KeyError):
                        continue
                    self.remember_followup_metadata(spec, principal, result)


def capture_research_scope(registry):
    """Snapshot the existing tool view for a pause in this same request."""
    from dataclasses import asdict, replace
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolScopeDecision

    scope = getattr(registry, 'turn_tool_scope_decision', None)
    underlying = registry
    while not isinstance(underlying, ScopedTurnToolRegistry):
        underlying = getattr(underlying, '_delegate', None)
        if underlying is None:
            break
    evidence = None
    if underlying is not None:
        saved = underlying._evidence
        evidence = asdict(replace(saved, browser_skills=()))
        evidence["browser_skills"] = [skill.skill_id for skill in saved.browser_skills]
    return {'allowed_tools': sorted({spec.name for spec in _specs(registry)}),
            'scope': asdict(scope) if isinstance(scope, TurnToolScopeDecision) else None,
            'scope_evidence': evidence}


def suspended_research_scope(rows):
    return next((row['research_scope'] for row in rows or ()
        if isinstance(row, dict) and isinstance(row.get('research_scope'), dict)), None)


def restore_research_scope(registry, saved, *, store=None, principal_id=None):
    """Rebuild the saved view over the currently registered, policy-checked tools."""
    from nullion.agent_turn.recovery import _FocusedRecoveryToolRegistry
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision

    scope = saved['scope']
    evidence = saved['scope_evidence']
    if scope is not None and evidence is not None:
        scope_values = {name: tuple(value) if isinstance(value, list) else value for name, value in scope.items()}
        evidence_values = {name: tuple(value) if isinstance(value, list) else value for name, value in evidence.items()}
        from nullion.skill_usage import browser_skills_for_principal

        # An old snapshot may contain full records. Never restore saved
        # instructions or permissions in place of the current owner's catalog.
        ids = {item.get("skill_id") if isinstance(item, dict) else item
               for item in evidence_values.pop("browser_skills", ()) or ()
               if isinstance(item, str) or isinstance(item, dict) and isinstance(item.get("skill_id"), str)}
        if ids:
            evidence_values["browser_skills"] = tuple(
                skill for skill in browser_skills_for_principal(store, principal_id) if skill.skill_id in ids)
        registry = ScopedTurnToolRegistry(registry, tool_scope_decision=TurnToolScopeDecision(**scope_values),
            evidence=TurnToolEvidence(**evidence_values))
    return _FocusedRecoveryToolRegistry(ensure_research_scope(registry), set(saved['allowed_tools']))


def research_pause(budget, *, outcomes, results, registry, unavailable=()):
    """Offer continuation only for unfinished, still actionable source work."""
    if budget is None or not budget.active or budget.reason not in _PAUSE_REASONS:
        return None
    from nullion.request_outcomes import pending

    unfinished = [row['description'] for row in pending(outcomes).values() if row.get('kind', 'fact') == 'fact']
    if not unfinished:
        return None
    saved_scope = capture_research_scope(registry)
    viable = budget.source_names & (set(saved_scope['allowed_tools']) - set(unavailable))
    if not viable or not any(budget.source_completed(row) for row in results):
        return None
    return {'reason': budget.reason, 'limits': budget.limits(), 'remaining': unfinished, **saved_scope}


def approved_research_usage(usage, limits, multiplier):
    # An explicit extension reopens research and gives its next writing phase
    # the normal bounded composition window. Used research still counts.
    spent = without_legacy_research_deadline(usage)
    return {**spent, **{f'research_approved_{key}': limits[key] * multiplier for key in _APPROVED_LIMIT_KEYS},
            'research_writing_phase': 0, 'research_writing_elapsed_ms': 0, 'research_writing_calls': 0}


def approved_limits_from_usage(usage):
    limits = {key: usage.get(f'research_approved_{key}') for key in _APPROVED_LIMIT_KEYS}
    return limits if all(type(value) in (int, float) and math.isfinite(value) and value > 0
                         for value in limits.values()) else {}


def without_legacy_research_deadline(usage):
    """Translate old checkpoints before merging them into new turn state."""
    if 'research_followup_deadline' not in usage and 'research_approved_seconds' not in usage:
        return usage
    migrated = dict(usage)
    deadline = migrated.pop('research_followup_deadline', None)
    migrated.pop('research_approved_seconds', None)
    if deadline in _LEGACY_DEADLINES:
        migrated.update(research_writing_phase=0, research_writing_elapsed_ms=0, research_writing_calls=0)
    return migrated


def suspended_research_usage(usage):
    """Restore the private counters and approved limits from a stored tool approval."""
    usage = without_legacy_research_deadline(usage)
    counters = {key: value for key, value in usage.items()
                if key in _RESEARCH_USAGE_COUNTERS and type(value) is int and value >= 0}
    if counters.get('research_effort_scale') not in _EFFORT.values():
        return {}
    return {**counters, **{f'research_approved_{key}': value
                          for key, value in approved_limits_from_usage(usage).items()}}


def current_budget():
    return _current.get()


@contextmanager
def research_context():
    if current_budget() is not None:
        yield current_budget()
        return
    token = _current.set(ResearchBudget())
    try:
        yield current_budget()
    finally:
        _current.reset(token)


def research_scope(function):
    if inspect.iscoroutinefunction(function):
        @wraps(function)
        async def asynchronous(*args, **kwargs):
            with research_context():
                return await function(*args, **kwargs)
        return asynchronous
    @wraps(function)
    def synchronous(*args, **kwargs):
        with research_context():
            return function(*args, **kwargs)
    return synchronous


def prepare_model(state):
    budget = current_budget()
    if budget is None:
        return None
    registry = state.get('tool_registry')
    if state.get('research_resume') is True:
        state['work_usage'] = without_legacy_research_deadline(state.get('work_usage') or {})
        budget.restore(state['work_usage'])
    decision = getattr(registry, 'turn_tool_scope_decision', None)
    budget.configure(registry, decision)
    checkpoint = state.get('workflow_checkpoint')
    if (getattr(decision, 'evidence_policy', None) == 'retained'
            and (state.get('tool_flow_context') or {}).get('related_observation_scope_deferred')
            and checkpoint is not None and any(row['required'] and row['status'] == 'pending'
                                              for row in checkpoint.outcomes.values())):
        from nullion.tools import native_tool_metadata
        from nullion.request_outcomes import (
            RESEARCH_ANSWER_OUTCOME_KINDS, eligible_public_source_receipt,
        )
        from nullion.search_coverage import observed_source_urls

        if all(not row['required'] or row['kind'] in RESEARCH_ANSWER_OUTCOME_KINDS
               for row in checkpoint.outcomes.values()):
            for result in state.get('tool_results') or ():
                requirements = result.response_requirements or {}
                if (requirements.get('_retained_observation') and not requirements.get('_native_reused_observation')
                        and eligible_public_source_receipt(result) and observed_source_urls(result.output, tool_name=result.tool_name)
                        and is_research_tool(spec := native_tool_metadata(registry, result.tool_name))):
                    # Enable typed publication over the selected evidence. The
                    # scoped registry still controls executable source tools.
                    budget.register_source(spec)
                    if budget.source_completed(result):
                        budget.activate()
    state.setdefault('work_usage', {}).update(budget.usage())
    return budget if budget.active else None


def prepare_model_request(kwargs, budget=None, *, production=False, protect_answer=False, force_answer=False,
                          required_action=False):
    """Apply shared call accounting to every model attempt, including retries."""
    budget = budget or current_budget()
    if budget is None or not budget.active:
        return
    with budget.lock:
        if budget.model_calls + 1 >= budget.limits()['model_calls']:
            budget.finish_research('model_call_limit')
        phase = 'research'
        remaining = None
        if budget.writing():
            phase = 'writing'
            remaining = budget.writing_remaining()
            budget.writing_calls += 1
            definitions = kwargs.get('tools', ())
            if protect_answer and not production:
                discretionary = budget.discretionary_writing_seconds(remaining, kwargs.get('timeout'),
                                                                      required_action=required_action)
                # Closing focused discovery normally frees the next call
                # for the answer. Outstanding deliverables and effects still
                # need the ordinary writing phase with local tools available.
                if (force_answer or discretionary is None
                        or (budget.reason in {'focused_limit', 'retained_inspection_limit',
                                              'verified_public_outcomes', 'scope_selection_stalled'}
                            and not required_action)):
                    phase = 'final_answer'
                    remaining -= min(_DELIVERY_RESERVE_SECONDS, remaining / 4)
                    definitions = []
                else:
                    remaining = discretionary
            source_names = budget.unconditional_sources()
            kwargs['tools'] = [tool for tool in definitions if tool.get('name') not in source_names]
        else:
            budget.model_calls += 1
        if remaining is not None and not production and isinstance(kwargs.get('timeout'), (int, float)):
            kwargs['timeout'] = max(.1, min(kwargs['timeout'], remaining))
        kwargs['system'] = str(kwargs.get('system') or '') + budget.prompt(phase=phase)
        return ResearchModelAttempt(phase, remaining if not production else None)


def _cache_key(spec, invocation):
    context = invocation.flow_context or {}
    bindings = {key: context.get(key) for _, key in getattr(spec, 'context_argument_bindings', ())}
    bindings.update({key: context.get(key) for key in getattr(spec, 'read_cache_context_keys', ())})
    scope = (id(spec), invocation.principal_id, spec.name, json.dumps(bindings, sort_keys=True, default=str))
    return scope, json.dumps(invocation.arguments, sort_keys=True, default=str)


def before_tool(spec, invocation):
    """Return a cached/denied receipt or admit exactly one native operation."""
    budget = current_budget()
    if budget is None:
        return None
    from nullion.tools import ToolResult
    with budget.lock:
        if getattr(spec, 'invalidates_read_cache', False) or str(spec.side_effect_class.value) != 'read':
            budget.reads.clear()
        source = is_research_tool(spec, invocation.arguments)
        if source:
            budget.activate()
            budget.register_source(spec)
        key = _cache_key(spec, invocation)
        if spec.read_batch_reuse is not None:
            invocation.read_batch_reuse = spec.read_batch_reuse(invocation,
                (result for (scope, _), result in budget.reads.items() if scope == key[0]))
        elif spec.same_request_read_cache and key in budget.reads:
            cached = budget.reads[key]
            budget.cache_hits += 1
            return ToolResult(invocation.invocation_id, invocation.tool_name, cached.status, deepcopy(cached.output),
                response_requirements={**{key: value for key, value in (cached.response_requirements or {}).items()
                    if key != '_native_completed_reads'}, '_native_reused_observation': {
                    'origin_invocation_id': cached.invocation_id, 'same_request': True, 'external_read_executed': False}})
        if source:
            batch = getattr(spec, 'independent_batch', ())
            entries = invocation.arguments.get(batch[0]) if batch else None
            units = len(entries) if isinstance(entries, list) else 1
            reused = len(invocation.read_batch_reuse.pages) if invocation.read_batch_reuse is not None else 0
            if reused:
                units -= reused
                if not units:
                    budget.cache_hits += reused
                    return None
            # The scheduler's single-page registry validates the exact native
            # cursor and accepts it once. Keep discovery closed and count that read.
            scheduled_page = (invocation.flow_context or {}).get('_scheduled_alert_read_existing_permissions_only') is True
            if not scheduled_page:
                outstanding = budget.source_reservation(spec.name)
                priority_read = spec.name in budget.required_sources and spec.name not in budget.completed_sources
                if (outstanding and not priority_read and not budget.writing()
                        and budget.native_calls + units + len(outstanding) > budget.limits()['native_calls']):
                    return ToolResult(invocation.invocation_id, spec.name, 'failed', {
                        'reason': 'research_reserved_for_required_sources', 'executed': False,
                        'unattempted_required_source_tools': outstanding},
                        error='The remaining research allowance is reserved for required source tools that have not run.')
                if budget.native_calls + units > budget.limits()['native_calls']:
                    budget.finish_research('native_call_limit')
                if budget.writing():
                    return ToolResult(invocation.invocation_id, spec.name, 'failed', {
                        'reason': 'research_budget_exhausted', 'executed': False, 'failure_scope': 'request',
                        'research': budget.usage(), 'next_phase': 'writing'},
                        error='Research is closed; compose the answer from retained evidence and disclose remaining gaps.')
            if spec.research_followup_arguments:
                identity = frozenset((field, invocation.arguments.get(field))
                                     for field in spec.research_followup_arguments
                                     if isinstance(invocation.arguments.get(field), str))
                metadata = budget.followup_metadata.get((invocation.principal_id, spec.name, identity))
                if metadata is not None:
                    invocation.research_followup_metadata = dict(metadata)
            budget.cache_hits += reused
            budget.native_calls += units
            budget.attempted_sources.add(spec.name)
        elif budget.active:
            if not budget.local_operations:
                budget.paused_at = time.monotonic()
            budget.local_operations.add(invocation.invocation_id)
    return None


def after_tool(spec, invocation, result):
    budget = current_budget()
    if budget is None:
        return
    with budget.lock:
        output = result.output if isinstance(result.output, dict) else {}
        validation = output.get('validation')
        if (budget.active and budget.effort == 'focused' and not budget.approved_limits
                and budget.writing_started is None and spec.name == 'browser_select_combobox'
                and result.status == 'failed' and output.get('executed') is False
                and output.get('session_id') and isinstance(validation, dict)
                and validation.get('code') in {'combobox_not_found', 'ambiguous_combobox'}):
            # The browser found a recoverable control prerequisite. Continue
            # within the normal allowance while keeping every spent call.
            budget.effort = 'standard'
            budget.control_recovery = True
        if invocation.invocation_id in budget.local_operations:
            budget.local_operations.discard(invocation.invocation_id)
            if not budget.local_operations and budget.paused_at is not None:
                now = time.monotonic()
                budget.started += now-budget.paused_at
                if budget.writing_started is not None:
                    budget.writing_started += now-max(budget.writing_started, budget.paused_at)
                budget.paused_at = None
            if (result.status == 'completed' and spec.side_effect_class.value == 'write'
                    and budget.writing_started is not None):
                # Productive requested work can span several artifact steps.
                # It never reopens discovery or resets the research counters.
                budget.writing_calls = 0
                budget.writing_started = time.monotonic()
                if budget.local_operations:
                    budget.paused_at = time.monotonic()
        budget.remember_followup_metadata(spec, invocation.principal_id, result)
        if result.status == 'completed' and is_research_tool(spec, invocation.arguments, result):
            if spec.name in budget.conditional_sources:
                result.response_requirements = {**(result.response_requirements or {}),
                                                '_native_research_observation': True}
            budget.completed_sources.add(spec.name)
        cacheable_result = result.status == 'completed' or (spec.read_batch_reuse is not None
            and result.status == 'failed' and isinstance(result.output, dict) and isinstance(result.output.get('pages'), list))
        if (spec.same_request_read_cache and cacheable_result
                and not (result.response_requirements or {}).get('_native_reused_observation')):
            key = _cache_key(spec, invocation)
            if spec.read_batch_reuse is not None:
                key = key[0], invocation.invocation_id
            budget.reads[key] = deepcopy(result)


class _FixedResearchScope:
    """The existing scope control for workflows whose tool set is already fixed.

    This view cannot expose additional tools or grant source/account access.
    It records only a primary-produced plan over the workflow's existing tools.
    """
    def __init__(self, delegate, decision=None):
        self._delegate = delegate
        # Research effort is not a replacement authorization/scheduler scope.
        # Preserve the delegate's scope identity (or absence) through __getattr__.
        self.research_scope_decision = decision

    def get_spec(self, name):
        if name == 'request_tool_scope':
            from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC
            schema = deepcopy(_SCOPE_REQUEST_TOOL_SPEC.input_schema)
            schema['required'] = list(dict.fromkeys([*schema.get('required', ()), 'research_effort']))
            if getattr(self._delegate, 'scheduled_task_execution_registry', False):
                from nullion.scheduled_artifact_contract import deliverables_schema
                schema['properties']['artifact_deliverables'] = deliverables_schema()
            available = sorted(spec.name for spec in _specs(self._delegate))
            for key in ('tool_names', 'required_tool_names'):
                schema['properties'][key]['items'] = {'type':'string', 'enum':available}
            return replace(_SCOPE_REQUEST_TOOL_SPEC, input_schema=schema, description=
                'Configure the research allowance over this workflow\'s already selected tools. '
                'Declare research_effort and material research_questions before '
                'the first source read. In scheduled runs, declare final artifact_extensions and '
                'artifact_deliverables separately from supporting files. For an executing scheduled job, '
                'the scheduler owns delivery to its channel and schedule state. Declare the required report '
                'findings and files here. '
                'This control cannot expose additional tools or change permissions.')
        return self._delegate.get_spec(name)

    def all_specs(self):
        return [*_specs(self._delegate), self.get_spec('request_tool_scope')]

    def list_specs(self):
        return self.all_specs()

    def list_tool_definitions(self, *args, **kwargs):
        spec = self.get_spec('request_tool_scope')
        return [{'name':spec.name, 'description':spec.description, 'input_schema':spec.input_schema,
                 'capability_tags':list(spec.capability_tags), 'side_effect_class':'read', 'requires_approval':False},
                *self._delegate.list_tool_definitions(*args, **kwargs)]

    def can_invoke_tool(self, name):
        return name == 'request_tool_scope' or self._delegate.can_invoke_tool(name)

    def apply_scope_request(self, invocation):
        from nullion.request_outcomes import outcome_only_scope_receipt

        effort = self.research_scope_decision.research_effort if self.research_scope_decision is not None else None
        if (receipt := outcome_only_scope_receipt(invocation, research_effort=effort)) is not None:
            return receipt, self
        from jsonschema import validate, ValidationError
        from nullion.tools import ToolResult
        from nullion.turn_context_policy import TurnToolScopeDecision, _research_scope_values
        from nullion.artifacts import normalize_artifact_extensions
        from nullion.attachment_format_graph import VALID_ATTACHMENT_EXTENSIONS
        from nullion.response_fulfillment_contract import normalize_artifact_media_required_extensions
        from nullion.scheduled_artifact_contract import extension_requirements, normalize_deliverables
        try:
            validate(invocation.arguments, self.get_spec('request_tool_scope').input_schema)
            names = tuple(invocation.arguments.get('tool_names') or ())
            required = tuple(invocation.arguments.get('required_tool_names') or ())
            available = {spec.name for spec in _specs(self._delegate)}
            if not set(names).union(required).issubset(available):
                raise ValueError('This workflow cannot expose additional tools')
            requested_extensions = normalize_artifact_extensions(invocation.arguments.get('artifact_extensions', ()))
            excluded = normalize_artifact_extensions(invocation.arguments.get('excluded_artifact_extensions', ()))
            if not set(requested_extensions + excluded).issubset(VALID_ATTACHMENT_EXTENSIONS):
                raise ValueError('The workflow declared an unsupported artifact format')
            rows = (normalize_deliverables(invocation.arguments['artifact_deliverables'])
                    if 'artifact_deliverables' in invocation.arguments else None)
            if rows is not None and any(row['extension'] in excluded for row in rows):
                raise ValueError('A deliverable cannot use an excluded format')
            requested_extensions = tuple(dict.fromkeys((*requested_extensions, *extension_requirements(rows or ()))))
            requested_extensions = tuple(extension for extension in requested_extensions if extension not in excluded)
            embedded = normalize_artifact_media_required_extensions([
                *(invocation.arguments.get('embedded_media_artifact_extensions') or ()),
                *(invocation.arguments.get('required_embedded_media_extensions') or ())])
            embedded = tuple(extension for extension in embedded if extension in requested_extensions)
            # Reconcile before publishing the receipt. Both the writer and
            # final fulfillment consume this same scope-derived media contract.
            flow = invocation.flow_context or {}
            if ".html" in embedded and flow.get("scheduled_task_run") is True:
                html_slots = [slot for slot in flow.get("saved_scheduled_artifact_deliverables") or ()
                              if slot["extension"] == ".html"]
                if html_slots and not any(slot["role"] == "embedded_html" and slot["required"] for slot in html_slots):
                    embedded = tuple(extension for extension in embedded if extension != ".html")
        except (ValidationError, ValueError, TypeError) as error:
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed',
                {'reason':'invalid_tool_arguments','executed':False}, error=str(error)), self
        decision = TurnToolScopeDecision(valid=True, requested_tool_names=names, required_tool_names=required,
            requested_artifact_extensions=requested_extensions, excluded_artifact_extensions=excluded,
            required_embedded_media_extensions=embedded, **_research_scope_values(invocation.arguments))
        view = _FixedResearchScope(self._delegate, decision)
        if (budget := current_budget()) is not None:
            budget.configure(view, decision)
            if invocation.arguments.get('research_refresh') is True:
                budget.reads.clear()
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'scope_requested':True, 'research_effort':decision.research_effort,
            'research_questions':list(decision.research_questions), 'available_tools':sorted(available),
            'required_tool_names':list(required), 'fixed_tool_set':True,
            'artifact_extensions':list(requested_extensions), 'excluded_artifact_extensions':list(excluded),
            'embedded_media_artifact_extensions':list(embedded),
            **({'artifact_deliverables':list(rows)} if rows is not None else {})}), view

    def invoke(self, invocation):
        if invocation.tool_name == 'request_tool_scope':
            return self.apply_scope_request(invocation)[0]
        return self._delegate.invoke(invocation)

    def __getattr__(self, name):
        return getattr(self._delegate, name)


def ensure_research_scope(registry):
    if callable(getattr(registry, 'apply_scope_request', None)):
        return registry
    return _FixedResearchScope(registry) if any(is_research_tool(spec) for spec in _specs(registry)) else registry


class ModelAttemptDeadlineExceeded(TimeoutError):
    """Nullion stopped waiting before the provider call returned."""

    def __init__(self, seconds: float):
        super().__init__("The model call exceeded its attempt timeout")
        self.seconds = seconds


_MODEL_SLOW_WAIT_NOTICE_SECONDS = 10


def call_model(create, kwargs, *, cancellation_checker=None, production=False, time_limit=None, on_slow_wait=None):
    """Bound active research even when a provider ignores its timeout option."""
    budget = current_budget()
    active_budget = budget if budget is not None and budget.active else None
    if active_budget is None and time_limit is None:
        return create(**kwargs)
    remaining = active_budget.writing_remaining() if active_budget is not None else None
    timeout = kwargs.get('timeout')
    if timeout is None and time_limit is None:
        from nullion.agent_turn.limits import _agent_model_timeout_seconds
        timeout = _agent_model_timeout_seconds()
    limit = min(float(value) for value in (timeout, time_limit) if value is not None)
    if remaining is not None and not production:
        limit = min(limit, remaining)
    deadline = max(.001, limit)
    started = time.monotonic()
    done, values = threading.Event(), []
    context = copy_context()
    def run():
        try:
            values.append((True, context.run(create, **kwargs)))
        except BaseException as error:
            values.append((False, error))
        finally:
            done.set()
    threading.Thread(target=run, name='research-model-call', daemon=True).start()
    end = time.monotonic()+deadline
    while not done.wait(min(.05, max(.001, end-time.monotonic()))):
        if callable(cancellation_checker) and cancellation_checker():
            from concurrent.futures import CancelledError
            raise CancelledError('request_cancelled')
        now = time.monotonic()
        if now >= end:
            raise ModelAttemptDeadlineExceeded(deadline)
        if on_slow_wait is not None and now - started >= _MODEL_SLOW_WAIT_NOTICE_SECONDS:
            notify, on_slow_wait = on_slow_wait, None
            notify()
    success, value = values[0]
    if not success:
        raise value
    if active_budget is None:
        return value
    budget.model_returned(time.monotonic() - started)
    if production and budget.writing_started is not None and isinstance(value, dict):
        calls = [block for block in value.get('content', ()) if isinstance(block, dict) and block.get('type') == 'tool_use']
        def selects_source(block):
            name = block.get('name')
            arguments = block.get('input') or {}
            if name == 'code_mode':
                return bool(budget.source_names.intersection(arguments.get('tool_names') or ()))
            if classify := budget.conditional_sources.get(name):
                return classify(arguments, None) is True
            return name in budget.source_names

        if calls and not any(selects_source(block) for block in calls):
            # Artifact production does not spend the composition window.
            now = time.monotonic()
            with budget.lock:
                if budget.writing_started is not None:
                    budget.writing_started += now-max(started, budget.writing_started)
    return value

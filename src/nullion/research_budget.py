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

from nullion.request_start import RequestStart

_current = ContextVar('research_budget', default=None)
_EFFORT = {'standard': 1, 'extended': 2, 'exhaustive': 4}
RESEARCH_EFFORTS = ('focused', *_EFFORT)
_FOCUSED_NATIVE_CALLS = 12
_FOCUSED_MODEL_CALLS = 8
_BROWSER_FORM_TOOLS = frozenset({'browser_select_combobox', 'browser_click_id', 'browser_type_id'})
_PAUSE_REASONS = frozenset({'model_call_limit', 'native_call_limit'})
# With one of these, the next call is the answer.
_ANSWER_ONLY_REASONS = frozenset({'focused_limit', 'retained_inspection_limit', 'verified_public_outcomes',
                                  'scope_selection_stalled', 'code_mode_stopped', 'proof_refused'})
# These requests went in circles, so more of the same is not offered for them.
_CIRCLE_REASONS = frozenset({'scope_selection_stalled', 'proof_refused'})
QUESTION_LIMIT = 'question_limit'
JOB_TOKEN_LIMIT = 'job_token_limit'
# Previously saved checkpoints can carry a deadline-only writing phase.
_LEGACY_DEADLINES = {1, 2}
_APPROVED_LIMIT_KEYS = ('native_calls', 'model_calls')
_DELIVERY_RESERVE_SECONDS = 2.
# Seconds and tokens one Standard request should need in each stage. Going over
# is reported with the run. It never stops work or shortens an answer.
STAGE_LIMITS = {'planning': (15, 15_000), 'reading': (40, None), 'review': (15, 25_000),
                'writing': (40, 25_000), 'between_stages': (10, None)}
# What one Standard request may use in all: model calls, model tokens and seconds spent
# waiting for the model. A request without research, such as switching something on, gets the same.
# Past any of them research ends and only the final answer is left,
# or the unfinished file or action within the writing limits. Scheduled jobs keep theirs.
# Model calls made inside a browser tool are recorded as their own stage and left out of
# these limits. The tool has its own for steps and time.
QUESTION_LIMITS = {'calls': 22, 'tokens': 700_000, 'seconds': 300}
# A request that reaches a limit goes on by itself while it still gets somewhere. Each addition is half of
# its allowance, and MOST_ALLOWANCE times the allowance is the end.
_ADDITION = .5
MOST_ALLOWANCE = 2
_MODEL_STAGES = frozenset({'planning', 'review', 'writing'})
BROWSER_MODEL = 'browser_model'
# Reading a long document from beginning to end has its own limit too (`document_portions.MOST_QUESTIONS`).
DOCUMENT_READING = 'document_reading'
_ANSWERS_PAST_LIMIT = 2
# Once an alert has used up its model calls, this many more steps may work on what was
# read. The rest is kept for the answer and its corrections.
_ALERT_STEPS_AFTER_READING = 3
# A scheduled job may look things up as often as it may take steps before Doctor asks.
_JOB_READS = 128
# Model tokens one portion of a scheduled job may use. NULLION_JOB_TOKENS sets another number.
_JOB_TOKENS = 1_500_000
# A scheduled alert is only settled once every relevant message was read. It gets the
# reads of Extended research. Its model calls stay those of the chosen effort.
_ALERT_READ_SCALE = _EFFORT['extended']
# Once every requested item has an answer, one more round may improve it for
# this long. Then the answer in hand is sent with what it could not confirm.
SECOND_ROUND_SECONDS = 60.
# What that round has done: checked the captured text again, planned a lookup,
# or run one. It never goes back a step.
ROUND_RECHECKED, ROUND_PLANNED, ROUND_LOOKED_UP = 1, 2, 3
_RESEARCH_USAGE_COUNTERS = frozenset({
    'research_second_round_ms', 'research_second_round_step',
    'research_tantivy_queries', 'research_native_calls', 'research_model_calls', 'research_writing_calls', 'research_cache_hits',
    'research_writing_phase', 'research_effort_scale', 'research_elapsed_ms', 'research_writing_elapsed_ms',
    'research_model_latency_high_water_ms', 'research_focused', 'research_control_recovery', 'research_additions',
    *(f'research_continued_from_{key}' for key in QUESTION_LIMITS),
    *(f'research_spent_{key}' for key in QUESTION_LIMITS),
})


def _number(name, default):
    try:
        value = float(os.environ.get(name, default))
        return max(1., value) if math.isfinite(value) else float(default)
    except (TypeError, ValueError):
        return float(default)


def _writing_calls():
    return int(_number('NULLION_RESEARCH_WRITING_CALLS', 8))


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
    # How long a call may go on that still sends its answer. The rest is for a shorter second try.
    writing_limit: float | None = None


@dataclass
class ResearchBudget:
    effort: str = 'standard'
    control_recovery: bool = False
    questions: tuple[str, ...] = ()
    active: bool = False
    started: float | None = None
    writing_started: float | None = None
    second_round_started: float | None = None
    second_round_step: int = 0
    reason: str | None = None
    native_calls: int = 0
    # Reads charged to a call that has not returned yet.
    charged_reads: dict = field(default_factory=dict)
    model_calls: int = 0
    writing_calls: int = 0
    cache_hits: int = 0
    tantivy_queries: int = 0
    writer_forced_stop: bool = False
    source_names: set = field(default_factory=set)
    conditional_sources: dict = field(default_factory=dict)
    required_sources: set[str] = field(default_factory=set)
    attempted_sources: set[str] = field(default_factory=set)
    completed_sources: set[str] = field(default_factory=set)
    reads: dict = field(default_factory=dict)
    # Extra links already searched for this request, see agent_turn/link_lookup.py.
    link_lookup: object = None
    # The first searches of a plan that was still being written, see agent_turn/early_search.py.
    early_read: object = None
    # What this question's model requests already sent at their start.
    request_start: RequestStart = field(default_factory=RequestStart, repr=False)
    local_operations: set = field(default_factory=set)
    paused_at: float | None = None
    approved_limits: dict = field(default_factory=dict)
    # What the request had used at the last Continue. The next portion starts there.
    continued_from: dict = field(default_factory=dict)
    model_latency_high_water: float = 0.
    model_effort: str | None = None
    followup_metadata: dict = field(default_factory=dict)
    stage_spans: list = field(default_factory=list)
    scheduled: bool = False
    # A scheduled job that only reports verified matches.
    scheduled_alert: bool = False
    # The research model calls that this scheduled job was given for itself.
    job_model_calls: int | None = None
    spent: dict = field(default_factory=lambda: dict.fromkeys(QUESTION_LIMITS, 0))
    # How often the allowance was raised, and what the request had achieved by then.
    additions: int = 0
    progress_at_addition: int = 0
    new_results: int = 0
    closed_goals: int = 0
    seen_words: set = field(default_factory=set, repr=False)
    done_actions: set = field(default_factory=set, repr=False)
    # The steps this turn may take at all.
    most_steps: int | None = None
    answers_past_limit: int = 0
    # A list whose items couldn't be proven was given up once, so the answer is written from the pages.
    list_given_up: bool = False
    # Reading had ended for another reason, and then the total limit forced the final answer while an action or a
    # file was still open.
    left_unfinished: bool = False
    finishing: bool = False
    # A part of the answer was shown while it was written. Only the final message replaces it.
    answer_shown: bool = False
    reply_shown: bool = False  # Plain words of a first step are on the screen, and nothing has followed them yet.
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
        portion = self.portion()
        return {key: limit + int(portion[key] * _ADDITION * self.additions)
                for key, limit in self._granted_limits().items()}

    def _granted_limits(self):
        return dict(self.approved_limits) if self.approved_limits else self.portion()

    def note_result(self, spec, invocation, result, *, source):
        """Count what brought the request further: a read with new text, whatever it read, or an action not done before."""
        if result.status != 'completed' or (result.response_requirements or {}).get('_native_reused_observation'):
            return
        if source or spec.side_effect_class.value == 'read':
            if spec.code_mode_allowed is False:
                return  # Nullion's own controls, such as choosing tools, read nothing for the request.
            from nullion.retained_work_context import words

            # The same page read again differs in a time or an id. That is not new.
            found = words(result.output)
            self.new_results += len(found - self.seen_words) > len(found) // 10
            self.seen_words |= found
        else:
            action = (spec.name, json.dumps(invocation.arguments, sort_keys=True, default=str))
            self.new_results += action not in self.done_actions
            self.done_actions.add(action)

    def _add_allowance(self):
        """Raise the limits once more, if the request got somewhere since the last time."""
        progress = self.new_results + self.closed_goals
        if (self.writing_started is not None or progress <= self.progress_at_addition
                or 1 + _ADDITION * (self.additions + 1) > MOST_ALLOWANCE):
            return False
        self.additions += 1
        if self.most_steps and self.limits()['model_calls'] + _writing_calls() > self.most_steps:
            self.additions -= 1  # The turn would end on its steps, without room for the answer.
            return False
        self.progress_at_addition = progress
        return True

    def _past(self, reached):
        """Whether a limit is reached and the request does not go on by itself."""
        with self.lock:
            while reached():
                if not self._add_allowance():
                    return True
            return False

    def past_reads(self, units=1):
        return self._past(lambda: self.native_calls + units > self.limits()['native_calls'])

    def portion(self):
        """The research calls one portion of this request may use."""
        scale = _EFFORT.get(self.effort, 1)
        native_calls = int(_number('NULLION_RESEARCH_TOOL_CALLS', 48) * scale)
        model_calls = int(_number('NULLION_RESEARCH_MODEL_CALLS', 16) * scale)
        if self.effort == 'focused':
            native_calls = min(native_calls, _FOCUSED_NATIVE_CALLS)
            model_calls = min(model_calls, _FOCUSED_MODEL_CALLS)
        if self.scheduled_alert:
            native_calls = max(native_calls, int(_number('NULLION_RESEARCH_TOOL_CALLS', 48) * _ALERT_READ_SCALE))
        if self.scheduled and 'NULLION_RESEARCH_TOOL_CALLS' not in os.environ:
            native_calls = max(native_calls, _JOB_READS)
        if self.scheduled and self.job_model_calls:
            model_calls = self.job_model_calls
        return {'native_calls': native_calls, 'model_calls': model_calls}

    def record_stage(self, stage, seconds, tokens=0):
        ended = time.monotonic()
        with self.lock:
            self.stage_spans.append((stage, ended - max(0., seconds), ended, tokens))
            if stage in _MODEL_STAGES:
                for key, amount in (('calls', 1), ('tokens', tokens), ('seconds', max(0., seconds))):
                    self.spent[key] += amount

    def question_limits(self):
        scale = _EFFORT.get(self.effort, 1) * (1 + _ADDITION * self.additions)
        if self.continued_from:
            return {key: self.continued_from[key] + limit * scale for key, limit in QUESTION_LIMITS.items()}
        approved = self.approved_limits.get('model_calls', 0) / _number('NULLION_RESEARCH_MODEL_CALLS', 16)
        scale = max(scale, approved * (1 + _ADDITION * self.additions))
        return {key: limit * scale for key, limit in QUESTION_LIMITS.items()}

    def past_job_tokens(self):
        """Whether a scheduled job used up its tokens. After a Continue the next portion starts at what it had used."""
        return self.scheduled and self._past(
            lambda: self.spent['tokens'] - self.continued_from.get('tokens', 0)
            >= _number('NULLION_JOB_TOKENS', _JOB_TOKENS) * (1 + _ADDITION * self.additions))

    def job_portion(self):
        """What one more portion adds to a scheduled job, and the limit that ended it. No reason if it stayed within all."""
        if not self.scheduled or not self.active:
            return None
        reached = self.reason in {*_PAUSE_REASONS, 'focused_limit', JOB_TOKEN_LIMIT}
        return {'reason': self.reason if reached else None, 'limits': self.limits(), 'portion': self.portion()}

    def past_question_limit(self):
        return not self.scheduled and self._past(
            lambda: any(self.spent[key] >= limit for key, limit in self.question_limits().items()))

    def stage_usage(self):
        """Time and tokens by stage. Parallel work counts once, and the rest is between stages."""
        with self.lock:
            spans = sorted(self.stage_spans, key=lambda span: span[1])
        if not spans:
            return {}

        def covered(rows):
            total, reached = 0., 0.
            for _stage, start, end, _tokens in rows:
                total += max(0., end - max(start, reached))
                reached = max(reached, end)
            return total

        stages = {}
        for name in dict.fromkeys(span[0] for span in spans):
            rows = [span for span in spans if span[0] == name]
            stages[name] = {'calls': len(rows), 'ms': covered(rows) * 1000, 'tokens': sum(row[3] for row in rows)}
        idle = time.monotonic() - spans[0][1] - covered(spans)
        stages['between_stages'] = {'calls': 0, 'ms': max(0., idle) * 1000, 'tokens': 0}
        scale = _EFFORT.get(self.effort, 1)
        for name, row in stages.items():
            row['ms'] = round(row['ms'])
            seconds, tokens = STAGE_LIMITS.get(name, (None, None))
            limits = {'ms': seconds and seconds * 1000 * scale, 'tokens': tokens and tokens * scale}
            row['limits'] = {key: value for key, value in limits.items() if value}
            row['over'] = [key for key, value in row['limits'].items() if row[key] > value]
        return stages

    def finish_research(self, reason):
        if self.writing_started is None:
            # A bounded assessment can report what the sources establish at
            # this point without turning ordinary uncertainty into a budget ask.
            self.reason = ('focused_limit' if self.effort == 'focused' and not self.approved_limits
                           and reason in _PAUSE_REASONS else reason)
            self.writing_started = time.monotonic()
        elif reason == JOB_TOKEN_LIMIT and not self.answer_only():
            # Reading ended for another reason, and the steps after it used up the tokens.
            self.reason = reason

    @property
    def reached_call_limit(self):
        return self.active and (self.reason in _PAUSE_REASONS or self.reason == QUESTION_LIMIT)

    def writing(self, *, reserve_answer=False):
        """Enter writing once. A new model turn needs one slot for its answer."""
        with self.lock:
            if self.past_question_limit():
                self.activate()
                self.finish_research(QUESTION_LIMIT)
            if self.past_job_tokens():
                self.activate()
                self.finish_research(JOB_TOKEN_LIMIT)
            if not self.active:
                return False
            if self.past_reads():
                self.finish_research('native_call_limit')
            elif self._past(lambda: self.model_calls + int(reserve_answer) >= self.limits()['model_calls']):
                self.finish_research('model_call_limit')
            return self.writing_started is not None

    def continue_second_round(self, step):
        with self.lock:
            if self.second_round_started is None:
                self.second_round_started = time.monotonic()
            self.second_round_step = max(self.second_round_step, step)

    def read_again(self, *, visit=False):
        """Open reading once more after the planned pages, for what they left open.

        A visit to a website can take longer than the whole round, so the time of the round starts when it is back.
        """
        with self.lock:
            self.writing_started = self.reason = None
            self.continue_second_round(ROUND_LOOKED_UP)
            if visit:
                self.second_round_started = None

    def second_round_remaining(self):
        if self.second_round_started is None:
            if not self.second_round_step:
                return None
            self.continue_second_round(self.second_round_step)
        return max(0., SECOND_ROUND_SECONDS - (time.monotonic() - self.second_round_started))

    def second_round_over(self):
        remaining = self.second_round_remaining()
        return remaining is not None and remaining < 1

    def writing_window(self):
        """An explicit setting wins. Otherwise allow for the writer's effort."""
        from nullion.agent_turn.limits import model_seconds_for_effort
        return _number('NULLION_RESEARCH_WRITING_SECONDS', model_seconds_for_effort(self.model_effort))

    def writing_remaining(self):
        if not self.writing():
            return None
        now = max(self.writing_started, self.paused_at or time.monotonic())
        return max(0., self.writing_window()-(now-self.writing_started))

    def exhausted_writer(self):
        return self.writing() and (self.answers_past_limit >= _ANSWERS_PAST_LIMIT
                                   if self.past_question_limit() and not self.finishing else self.writing_calls >= _writing_calls()
                                   or self.writing_remaining() <= 0)

    def job_reading_closed(self):
        """Whether a scheduled job has no lookups or tokens left. Its next step is the answer, from all that it read."""
        return self.scheduled and self.reason in {'native_call_limit', 'focused_limit', JOB_TOKEN_LIMIT}

    def answer_only(self, *, ahead=0):
        """Whether a step of this phase gets no tools besides its answer, because looking and reading have ended.

        `ahead` counts the step that is being prepared, before its call is counted.
        """
        return (self.job_reading_closed() or self.reason in _ANSWER_ONLY_REASONS
                or self.scheduled_alert and self.reason in _PAUSE_REASONS
                and self.writing_calls + ahead > _ALERT_STEPS_AFTER_READING)

    def job_can_open_nothing(self):
        """Whether the next step of a scheduled job has to work from what stands in front of it."""
        return self.scheduled and self.writing(reserve_answer=True) and (
            self.answer_only(ahead=1)
            or self.discretionary_writing_seconds(self.writing_remaining(), None, next_attempt=True) is None)

    def job_writes_from_mail(self):
        """Whether this step of a scheduled job works on what was read, because its reading has closed."""
        # The next call decides this with one slot kept for the answer, so ask the same way.
        return self.scheduled and self.writing(reserve_answer=True) and (
            self.job_reading_closed() or self.reason in _PAUSE_REASONS)

    def answer_seconds(self, attempt_timeout=None):
        writing_window = self.writing_window()
        # Short evidence-selection responses must not shrink the time already
        # reserved for synthesis from the full retained context.
        reserve = max(writing_window / 2, self.model_latency_high_water * 1.5)
        return min(writing_window * .75, float(attempt_timeout or writing_window), reserve)

    def discretionary_writing_seconds(self, remaining, attempt_timeout, *, next_attempt=False, required_action=False):
        if self.writing_calls + int(next_attempt) >= _writing_calls():
            return None
        delivery_reserve = min(_DELIVERY_RESERVE_SECONDS, remaining / 4)
        available = remaining - self.answer_seconds(attempt_timeout) - delivery_reserve
        writing_window = self.writing_window()
        # Skip optional work when its allowance is shorter than a response
        # this run already needed. Give the remaining time to composition.
        minimum = min(1., writing_window / 10)
        if not required_action:
            minimum = max(minimum, min(self.model_latency_high_water, float(attempt_timeout or writing_window)))
        return available if available >= minimum else None

    def model_returned(self, elapsed):
        self.model_latency_high_water = max(self.model_latency_high_water, elapsed)

    def explains_a_stop(self):
        """Whether the answer has to say what a stopped request really did, and what it didn't.

        A request can pass its total limit after its reading ended for another reason, with an action or a file open.
        """
        return self.reason in {QUESTION_LIMIT, 'proof_refused'} or self.left_unfinished

    def prompt(self, *, phase=None):
        if not self.active:
            return ''
        writing = self.writing()
        if phase == 'final_answer':
            guidance = ('Final answer pass. Answer the original request from the evidence already collected. '
                        'Give the supported findings now and name any specific missing fact.')
            if self.explains_a_stop():
                guidance += (' First say what this request really did or changed, what was not done and why, from the '
                             'step results. A completed step counts even if its goal was never recorded.')
            if self.job_reading_closed():
                guidance += (' This job reached its reading limit. Report every finding from all that was read, one line for'
                             ' each with its proof, not only a status. State each finding once, with no paragraph that'
                             ' sums them up. Say in one short sentence what was not read or checked.')
            if self.reason == QUESTION_LIMIT or self.left_unfinished:
                guidance += (' This request reached its limit. If anything it asked for is missing, say plainly that you'
                             ' stopped early and what is missing, so the person can decide whether to go on.')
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
        if (writing or phase == 'final_answer') and self.scheduled_alert:
            guidance += (' Open the message with what was found. Leave out how it was checked and compared with '
                         'earlier messages. Still say in one line what could not be read or checked.')
        # Text that differs in every call stops the provider from reusing all that follows it.
        # The runtime counts calls and enforces the limits itself.
        return ('\n\nRuntime research state (authoritative): ' + json.dumps({
            'phase': 'writing' if writing else 'research', 'effort': self.effort,
            **({'remaining_writing_seconds': round(self.writing_remaining(), 1)} if writing else {}),
            # An addition would change this text, and the provider would read everything after it anew.
            'limits': self._granted_limits(), 'required_questions': list(self.questions), 'reason': self.reason,
            'unattempted_required_source_tools': sorted(self.required_sources - self.attempted_sources)}) + '\n' + guidance)

    def usage(self):
        if not self.active:
            return {}
        return {'research_tantivy_queries': self.tantivy_queries,
                'research_native_calls': self.native_calls, 'research_model_calls': self.model_calls,
                'research_writing_calls': self.writing_calls, 'research_cache_hits': self.cache_hits,
                'research_writing_phase': int(self.writing()), 'research_effort_scale': _EFFORT.get(self.effort, 1),
                'research_focused': int(self.effort == 'focused'),
                'research_control_recovery': int(self.control_recovery),
                'research_additions': self.additions,
                **{f'research_continued_from_{key}': int(value) for key, value in self.continued_from.items()},
                'research_elapsed_ms': int(((self.writing_started or time.monotonic())-self.started)*1000),
                'research_writing_elapsed_ms': int((time.monotonic()-self.writing_started)*1000) if self.writing_started else 0,
                'research_model_latency_high_water_ms': round(self.model_latency_high_water * 1000),
                **{f'research_spent_{key}': int(value) for key, value in self.spent.items()},
                **({'research_second_round_ms': max(1, int((time.monotonic() - self.second_round_started) * 1000))}
                   if self.second_round_started is not None else {}),
                **({'research_second_round_step': self.second_round_step} if self.second_round_step else {}),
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
        self.additions = max(0, int(usage.get('research_additions', 0)))
        started = {key: usage.get(f'research_continued_from_{key}') for key in QUESTION_LIMITS}
        self.continued_from = started if all(type(value) is int for value in started.values()) else {}
        self.model_latency_high_water = max(0, int(usage.get('research_model_latency_high_water_ms', 0))) / 1000
        for attr in ('native_calls', 'model_calls', 'writing_calls', 'cache_hits'):
            setattr(self, attr, max(0, int(usage.get('research_'+attr, 0))))
        self.spent = {key: max(0, int(usage.get(f'research_spent_{key}', 0))) for key in QUESTION_LIMITS}
        if second_round := max(0, int(usage.get('research_second_round_ms', 0))):
            self.second_round_started = time.monotonic() - second_round / 1000
        self.second_round_step = max(0, int(usage.get('research_second_round_step', 0)))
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
        evidence = asdict(underlying._evidence)
    return {'allowed_tools': sorted({spec.name for spec in _specs(registry)}),
            'scope': asdict(scope) if isinstance(scope, TurnToolScopeDecision) else None,
            'scope_evidence': evidence,
            'personal_data': _personal_data_allowed(registry)}


def _personal_data_allowed(registry):
    """Whether this chat may use the owner's saved chats, facts and to-do list."""
    from nullion.conversation_history_tools import chat_tools, others_can_read_this_chat

    return chat_tools(registry) is not None and not others_can_read_this_chat(registry)


def suspended_research_scope(rows):
    return next((row['research_scope'] for row in rows or ()
        if isinstance(row, dict) and isinstance(row.get('research_scope'), dict)), None)


def restore_research_scope(registry, saved):
    """Rebuild the saved view over the currently registered, policy-checked tools."""
    from nullion.agent_turn.recovery import _FocusedRecoveryToolRegistry
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision

    scope = saved['scope']
    evidence = saved['scope_evidence']
    if scope is not None and evidence is not None:
        scope_values = {name: tuple(value) if isinstance(value, list) else value for name, value in scope.items()}
        evidence_values = {name: tuple(value) if isinstance(value, list) else value for name, value in evidence.items()}
        evidence_values.pop("browser_skills", None)  # Saved before v0.14, when website skills were still learned.
        registry = ScopedTurnToolRegistry(registry, tool_scope_decision=TurnToolScopeDecision(**scope_values),
            evidence=TurnToolEvidence(**evidence_values))
    return _FocusedRecoveryToolRegistry(ensure_research_scope(registry), set(saved['allowed_tools']))


def research_pause(budget, *, outcomes, results, registry, unavailable=()):
    """Offer continuation only for unfinished, still actionable source work."""
    if budget is None or not budget.reached_call_limit:
        return None
    from nullion.request_outcomes import pending

    # The total covers every kind of work. The research limits cover reading only.
    whole_request = budget.reason == QUESTION_LIMIT
    unfinished = [row['description'] for row in pending(outcomes).values()
                  if whole_request or row.get('kind', 'fact') == 'fact']
    if not unfinished:
        return None
    saved_scope = capture_research_scope(registry)
    offer = {'reason': budget.reason, 'limits': budget.limits(), 'portion': budget.portion(),
             'remaining': unfinished, **saved_scope}
    if whole_request:
        return offer if set(saved_scope['allowed_tools']) - set(unavailable) else None
    viable = budget.source_names & (set(saved_scope['allowed_tools']) - set(unavailable))
    if not viable or not any(budget.source_completed(row) for row in results):
        return None
    return offer


def approved_research_usage(usage, pause, portions):
    # Continue adds portions of the same size and gives the next writing phase
    # the normal bounded composition window. Work already used still counts.
    limits = pause['limits']
    portion = pause.get('portion') or limits
    spent = without_legacy_research_deadline(usage)
    return {**spent, **{f'research_approved_{key}': limits[key] + portion[key] * portions for key in _APPROVED_LIMIT_KEYS},
            **{f'research_continued_from_{key}': spent.get(f'research_spent_{key}', 0) for key in QUESTION_LIMITS},
            'research_additions': 0,  # The limits it starts from include them.
            'research_writing_phase': 0, 'research_writing_elapsed_ms': 0, 'research_writing_calls': 0,
            'research_second_round_ms': 0, 'research_second_round_step': 0}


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


# A tool with a time limit runs in its own thread, without the request's budget. It may only add its cost there.
_counted_in = ContextVar('nullion_browser_calls_counted_in', default=None)


# Lookups that wait together are counted in the order the model asked for them. Set once this one was counted.
_when_counted = ContextVar('nullion_when_counted', default=None)


def dispatch_and_tell_when_counted(counted, dispatch, *arguments):
    """Run a lookup and set the event `counted` once its cost is known, or once it ended without one."""
    token = _when_counted.set(counted)
    try:
        return dispatch(*arguments)
    finally:
        _when_counted.reset(token)
        counted.set()


@contextmanager
def count_browser_calls_in(budget):
    token = _counted_in.set(budget)
    try:
        yield
    finally:
        _counted_in.reset(token)


def count_browser_model_call(started, response):
    """Add one model call made inside a browser tool to the request. A failed call has no response."""
    from nullion.turn_performance import response_usage, total_tokens

    if (budget := current_budget() or _counted_in.get()) is not None:
        budget.record_stage(BROWSER_MODEL, time.monotonic() - started, total_tokens(response_usage(response)) or 0)


@contextmanager
def research_context():
    if current_budget() is not None:
        yield current_budget()
        return
    token = _current.set(budget := ResearchBudget())
    try:
        yield budget
    finally:
        _current.reset(token)
        if budget.early_read is not None:
            budget.early_read.close()


@contextmanager
def separate_allowance():
    """Run reads that have their own page and time limits beside a closed research phase.

    Their receipts never become research evidence, so they cannot reopen or widen it.
    Policy, approval and scope checks are unchanged. Use it only in a copied context.
    """
    token = _current.set(None)
    try:
        yield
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
    # Results are written up by the workflow client when there is one.
    orchestrator = state.get('orchestrator')
    writer = getattr(orchestrator, 'workflow_model_client', None) or getattr(orchestrator, 'model_client', None)
    budget.model_effort = getattr(writer, 'reasoning_effort', None)
    decision = getattr(registry, 'turn_tool_scope_decision', None)
    budget.configure(registry, decision)
    checkpoint = state.get('workflow_checkpoint')
    budget.most_steps = state.get('max_iterations')
    if checkpoint is not None:
        budget.closed_goals = max(budget.closed_goals, sum(
            row['status'] == 'verified' for row in checkpoint.outcomes.values()))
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
    flow_context = state.get('tool_flow_context') or {}
    budget.scheduled = bool(flow_context.get('scheduled_task_run'))
    budget.scheduled_alert = (budget.scheduled
                              and flow_context.get('scheduled_alert_delivery_mode') == 'verified_matches_only')
    budget.job_model_calls = flow_context.get('scheduled_research_model_calls') if budget.scheduled else None
    budget.writing()
    state.setdefault('work_usage', {}).update(budget.usage())
    return budget if budget.active else None


def prepare_model_request(kwargs, budget=None, *, production=False, protect_answer=False, force_answer=False,
                          required_action=False, open_work=None):
    """Apply shared call accounting to every model attempt, including retries.

    `open_work` says whether the request still owes an action or a file. It is only asked past the total limit.
    """
    budget = budget or current_budget()
    if budget is None or not budget.active:
        return
    with budget.lock:
        phase = 'research'
        remaining = writing_limit = None
        if budget.writing(reserve_answer=True):
            phase = 'writing'
            remaining = budget.writing_remaining()
            writing_limit = remaining - budget.writing_window() / 4
            budget.writing_calls += 1
            definitions = kwargs.get('tools', ())
            budget.finishing = production or required_action
            if budget.past_question_limit() and not budget.finishing:
                phase, definitions = 'final_answer', []
                remaining = max(remaining, budget.answer_seconds(kwargs.get('timeout')))
                budget.answers_past_limit += 1
            elif protect_answer and not production:
                discretionary = budget.discretionary_writing_seconds(remaining, kwargs.get('timeout'),
                                                                      required_action=required_action)
                # Closing focused discovery normally frees the next call
                # for the answer. Outstanding deliverables and effects still
                # need the ordinary writing phase with local tools available.
                if force_answer or discretionary is None or budget.answer_only() and not required_action:
                    phase = 'final_answer'
                    remaining -= min(_DELIVERY_RESERVE_SECONDS, remaining / 4)
                    definitions = []
                else:
                    remaining = discretionary
            if budget.reason != QUESTION_LIMIT:
                budget.left_unfinished = (phase == 'final_answer' and open_work is not None
                                          and budget.past_question_limit() and open_work())
                if budget.left_unfinished and budget.reason not in _CIRCLE_REASONS:
                    # This limit is what leaves the request unfinished.
                    budget.reason = QUESTION_LIMIT
            source_names = budget.unconditional_sources()
            kwargs['tools'] = [tool for tool in definitions if tool.get('name') not in source_names]
        else:
            budget.model_calls += 1
        if production:
            remaining = writing_limit = None
        if remaining is not None:
            writing_limit = max(remaining, writing_limit)
            if isinstance(kwargs.get('timeout'), (int, float)):
                writing_limit = max(.1, min(kwargs['timeout'], writing_limit))
                kwargs['timeout'] = max(.1, min(kwargs['timeout'], remaining))
        kwargs['system'] = str(kwargs.get('system') or '') + budget.prompt(phase=phase)
        return ResearchModelAttempt(phase, remaining, writing_limit)


def _cache_key(spec, invocation):
    context = invocation.flow_context or {}
    bindings = {key: context.get(key) for _, key in getattr(spec, 'context_argument_bindings', ())}
    bindings.update({key: context.get(key) for key in getattr(spec, 'read_cache_context_keys', ())})
    scope = (id(spec), invocation.principal_id, spec.name, json.dumps(bindings, sort_keys=True, default=str))
    return scope, json.dumps(invocation.arguments, sort_keys=True, default=str)


def before_tool(spec, invocation):
    """Return a cached/denied receipt or admit exactly one native operation."""
    try:
        return _count_tool(spec, invocation)
    finally:
        if (counted := _when_counted.get()) is not None:
            counted.set()


def _count_tool(spec, invocation):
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
            reused = len(invocation.read_batch_reuse.items) if invocation.read_batch_reuse is not None else 0
            if reused:
                units -= reused
                if not units:
                    return None
            # The scheduler's single-page registry validates the exact native
            # cursor and accepts it once. Keep discovery closed and count that read.
            scheduled_page = (invocation.flow_context or {}).get('_scheduled_alert_read_existing_permissions_only') is True
            if not scheduled_page:
                budget.past_reads(units)  # Raises the allowance first, where the request still gets somewhere.
                outstanding = budget.source_reservation(spec.name)
                priority_read = spec.name in budget.required_sources and spec.name not in budget.completed_sources
                if entries and getattr(spec, 'reads_part_of_batch', False) and not budget.writing():
                    # Read what still fits instead of refusing the whole group.
                    room = (budget.limits()['native_calls'] - budget.native_calls
                            - (0 if priority_read else len(outstanding)))
                    if 0 < room < units:
                        invocation.read_batch_limit = units = room
                if (outstanding and not priority_read and not budget.writing()
                        and budget.native_calls + units + len(outstanding) > budget.limits()['native_calls']):
                    return ToolResult(invocation.invocation_id, spec.name, 'failed', {
                        'reason': 'research_reserved_for_required_sources', 'executed': False,
                        'unattempted_required_source_tools': outstanding},
                        error='The remaining research allowance is reserved for required source tools that have not run.')
                if budget.past_reads(units):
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
            budget.native_calls += units
            budget.charged_reads[invocation.invocation_id] = units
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
        charged = budget.charged_reads.pop(invocation.invocation_id, 1)
        if result.status == 'failed' and output.get('executed') is False:
            # A refused group read nothing. It counts as one call, so that repeats still end.
            budget.native_calls -= charged - 1
        else:
            # A search engine's check shows no source, and links behind it stay closed. Other pages take their place.
            rows = output.get('pages') if isinstance(output.get('pages'), list) else ()
            checked = sum(isinstance(row, dict) and row.get('failure_reason') == 'search_check' for row in rows)
            budget.native_calls -= max(0, min(checked, charged - 1))
        if invocation.read_batch_reuse is not None:
            # A candidate only becomes a hit when the adapter actually used it.
            if (result.response_requirements or {}).get('_native_reused_observation'):
                budget.cache_hits += len(invocation.read_batch_reuse.items)
            else:
                records = output.get('messages') or output.get('pages') or ()
                budget.cache_hits += sum(1 for row in records if isinstance(row, dict) and row.get('reused_from'))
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
        source = is_research_tool(spec, invocation.arguments, result)
        budget.note_result(spec, invocation, result, source=source)
        if result.status == 'completed' and source:
            if spec.name in budget.conditional_sources:
                result.response_requirements = {**(result.response_requirements or {}),
                                                '_native_research_observation': True}
            budget.completed_sources.add(spec.name)
        from nullion.source_context_projection import partial_mail_read
        cacheable_result = result.status == 'completed' or partial_mail_read(result) or (spec.read_batch_reuse is not None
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
                from nullion.nothing_new import add_field, is_offered

                if is_offered(self._delegate):
                    add_field(schema['properties']['outcome_updates'])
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
    """Stop waiting as soon as the request is cancelled, or at the deadline of active research.

    A provider may ignore its timeout option. A cancelled call can end later on its own, but nobody waits for it.
    """
    budget = current_budget()
    active_budget = budget if budget is not None and budget.active else None
    bounded = active_budget is not None or time_limit is not None
    if not bounded and not callable(cancellation_checker):
        return create(**kwargs)
    remaining = active_budget.writing_remaining() if active_budget is not None else None
    timeout = kwargs.get('timeout') if bounded else math.inf
    if timeout is None and time_limit is None:
        from nullion.agent_turn.limits import _agent_model_timeout_seconds
        timeout = _agent_model_timeout_seconds(budget.model_effort if budget is not None else None)
    limit = min(float(value) for value in (timeout, time_limit) if value is not None)
    if remaining is not None and not production:
        limit = min(limit, remaining)
    deadline = max(.001, limit)
    started = time.monotonic()
    done, values, left = threading.Event(), [], threading.Event()
    context = copy_context()
    if callable(emit := kwargs.get('text_delta_callback')):
        def emit_while_awaited(delta):
            # A call that nobody waits for anymore must not go on writing into the chat.
            if not left.is_set() and not (callable(cancellation_checker) and cancellation_checker()):
                emit(delta)

        kwargs = {**kwargs, 'text_delta_callback': emit_while_awaited}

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
            left.set()
            raise CancelledError('request_cancelled')
        now = time.monotonic()
        if now >= end:
            left.set()
            raise ModelAttemptDeadlineExceeded(deadline)
        if bounded and on_slow_wait is not None and now - started >= _MODEL_SLOW_WAIT_NOTICE_SECONDS:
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

"""Decide eligibility, completeness and missing detail once per record and request.

Input fields have already been bound to captured sources. This module never
opens sources, interprets user prose, or determines whether a tool executed.
"""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field as dataclass_field, replace
from nullion.research_presentation import ResearchItem
from nullion.workflow_recovery import fingerprint as _digest

from pydantic import BaseModel, ConfigDict


# One primary answer plus the two bounded lists in the planner schema.
MAX_RESEARCH_ITEMS = 32
PLAN_FIELDS_PER_GROUP = 11
MAX_RESEARCH_FIELDS = 1 + 2 * PLAN_FIELDS_PER_GROUP


def _open_itemized_shortlist(plan):
    return bool(plan.get('allow_alternative_items') and not (
        plan.get('one_item_per_explicit_url') or plan.get('item_sources') or plan.get('requested_subjects')))


def _itemized_field_qualifies(definition):
    return bool(definition.get('required', True) and definition.get('qualifies_item'))


def contradiction_excludes(plan, definition):
    """A negative comparison detail cannot retire a recommendation."""
    return (_open_itemized_shortlist(plan) and definition.get('kind') == 'fact'
            and _itemized_field_qualifies(definition))


class _ItemizedFieldStatus(BaseModel):
    model_config = ConfigDict(frozen=True, extra='forbid')
    eligible: bool
    missing_eligibility: tuple[str, ...]
    missing_fields: tuple[dict, ...]
    outside_required_time: bool = False
    dated_fields: frozenset[str] = frozenset()
    approximate_fields: frozenset[str] = frozenset()
    has_fact: bool = False
    confirmed_fields: frozenset[str] = frozenset()
    qualifying_fields: frozenset[str] = frozenset()
    outside_window_fields: frozenset[str] = frozenset()

    @property
    def dated(self):
        return bool(self.dated_fields)

    @property
    def unanswered_fields(self):
        return tuple(spec for spec in self.missing_fields if spec.get('required', True))

    @property
    def complete(self):
        return self.eligible and not self.unanswered_fields


@dataclass(frozen=True)
class _FieldReview:
    plan: dict
    fields: tuple
    subject: str | None
    status: _ItemizedFieldStatus
    slot: int | None = None

    @classmethod
    def assess(cls, plan, fields, subject):
        frozen = tuple(fields)
        snapshot = deepcopy(plan)
        return cls(snapshot, frozen, subject, _itemized_field_status(snapshot, frozen, subject=subject),
                   planned_slots(snapshot).get(subject))

    def same_targets(self, plan):
        return all(self.plan.get(key) == plan.get(key) for key in
                   ('requested_subjects', 'item_sources', 'one_item_per_explicit_url'))

    def realign(self, plan, fields):
        """Keep a retained field by ID and source semantics, never by its old position."""
        from nullion.research_presentation import ResearchItemField

        if self.plan == plan or not self.plan:
            return fields
        # Only requirement strength and ordering can change without a new proof.
        def identity(spec):
            return bool(spec.get('order_by_date')), {k: v for k, v in spec.items() if k not in (
                'required', 'order_by_date', 'qualifies_item', 'exclude_if_contradicted')}

        previous = {spec['id']: (identity(spec), field)
                    for spec, field in zip(self.plan['fields'], fields, strict=True)}
        def align(spec):
            prior = previous.get(spec['id'])
            if prior and prior[0] == identity(spec):
                return prior[1]
            return ResearchItemField(spec['label'], spec.get('kind', 'fact'), None,
                                     link_authority=spec.get('link_authority'))
        return tuple(map(align, plan['fields']))

    def matches(self, plan, fields, subject):
        return self.subject == subject and self.fields == fields and self.plan == plan


def field_applies_to(spec, subject):
    return not spec.get('applies_to') or subject in spec['applies_to']


def _itemized_field_status(plan, fields, *, subject=None):
    """Track only the details requested for this subject, including on resume."""
    pairs = tuple((spec, field) for spec, field in zip(plan['fields'], fields, strict=True)
                  if field_applies_to(spec, subject))
    missing, eligibility = [], []
    confirmed, qualifying, outside, dated = set(), set(), set(), set()
    approximate = set()
    has_fact = has_item_page = outside_required_time = False
    for spec, field in pairs:
        fact = spec.get('kind', 'fact') == 'fact' and spec.get('presentation') != 'item_identity'
        if spec.get('order_by_date'):
            if field.confirmed and field.source_day:
                dated.add(spec["id"])
            elif field.ordering_year:
                approximate.add(spec["id"])
                if not spec.get('required', True):
                    continue
        if field.outside_date_window:
            outside.add(spec['id'])
            outside_required_time |= _itemized_field_qualifies(spec) and 'start_time' in spec.get('date_window', {})
        if not field.confirmed:
            missing.append(spec)
            if _itemized_field_qualifies(spec):
                eligibility.append('Date range' if field.date_unconfirmed and not field.year_missing
                                   and spec.get('date_window') else field.label)
            continue
        confirmed.add(spec["id"])
        if _itemized_field_qualifies(spec):
            qualifying.add(spec["id"])
        if fact:
            has_fact = True
        elif spec.get('kind') == 'source_link' and spec.get('link_authority') == 'item_page':
            has_item_page = True
    open_list = _open_itemized_shortlist(plan)
    supported = open_list and (has_fact or has_item_page)
    complete = not any(spec.get('required', True) for spec in missing)
    eligible = bool(pairs) and not eligibility and (supported or complete)
    return _ItemizedFieldStatus(eligible=eligible, missing_eligibility=eligibility, missing_fields=missing,
                                has_fact=has_fact, confirmed_fields=confirmed, qualifying_fields=qualifying,
                                outside_window_fields=outside, approximate_fields=approximate,
                                outside_required_time=outside_required_time, dated_fields=dated)


def plan_slot_identity(outcome, plan, slot):
    return outcome, 'plan_slot', slot, _digest(plan)


def open_lookup_id(identity, plan, field_id):
    # Changing list size or permission to add alternatives leaves the same detail on the same record.
    return lookup_id((identity, {k: v for k, v in plan.items() if k not in ('minimum', 'allow_alternative_items')}), field_id)


def lookup_id(identity, field_id):
    return 'G' + _digest((identity, field_id))[:24]


def planned_slots(plan):
    """Index the structured request once at binding. Page titles are never retry keys."""
    assignments = plan.get('item_sources') or plan.get('requested_subjects') or ()
    return {entry.get('name', entry.get('title')): index for index, entry in enumerate(assignments)}


@dataclass(frozen=True)
class _VerifiedResearchItem:
    presentation: ResearchItem
    outcome_id: str
    title_evidence: dict
    review: _FieldReview = dataclass_field(repr=False)
    record_key: tuple[str, str, tuple]
    unverified_discovery_lead: bool = False
    disqualified: bool = False
    candidate_destination: str | None = None
    requested_subject: str | None = None
    linked_destinations: tuple[str, ...] = ()
    evidence_issues: tuple[tuple[str, str], ...] = ()
    capture_parent: str | None = None
    document_title: bool = False
    # Only while applying a writer patch to a receipt-checked retained row.
    update_of: tuple | None = None
    field_evidence: dict[str, dict] = dataclass_field(default_factory=dict, repr=False)

    @property
    def publishable(self):
        return not (self.disqualified or self.unverified_discovery_lead)

    @property
    def eligible(self):
        return self.publishable and self.review.status.eligible

    @property
    def complete(self):
        return self.publishable and self.review.status.complete

    @property
    def supports_follow_up(self):
        status = self.review.status
        return self.eligible or (self.publishable and status.has_fact and not status.missing_eligibility)

    def for_plan(self, plan):
        """Reuse only a matching review, keeping the display and decision together."""
        fields = self.presentation.fields
        if self.review.matches(plan, fields, self.requested_subject):
            return self
        fields = self.review.realign(plan, fields)
        review = _FieldReview.assess(plan, fields, self.requested_subject)
        kept = {spec['id']: self.field_evidence[spec['id']]
                for spec, field in zip(plan['fields'], fields, strict=True)
                if spec['id'] in self.field_evidence and (field.value is not None or field.statement)}
        return replace(self, review=review, field_evidence=kept, presentation=replace(
            self.presentation, fields=review.fields, unconfirmed_eligibility=review.status.missing_eligibility))

    def field_status(self, plan):
        return self.for_plan(plan).review.status

    @property
    def slot(self):
        return self.review.slot

    def search_gap_id(self, field_id: str) -> str:
        if self.slot is None:
            return open_lookup_id(self.identity, self.review.plan, field_id)
        return lookup_id(self.identity, field_id)

    @property
    def identity(self):
        """One subject and occurrence for grouping, progress and follow-up gaps."""
        if self.slot is not None:
            return plan_slot_identity(self.outcome_id, self.review.plan, self.slot)
        return self.outcome_id, *_research_display_subject(self)


def reviewed_gaps(items):
    """Summarize existing decisions only over subjects to which each field applies."""
    groups = {}
    for item in items:
        review = item.review
        subject = _research_display_subject(item)
        missing = {spec['id'] for spec in review.status.missing_fields}
        applicable_ids = missing | review.status.confirmed_fields | review.status.approximate_fields
        for spec in review.plan['fields']:
            if spec['id'] not in applicable_ids:
                continue
            if spec['kind'] == 'source_link':
                report = item.eligible if spec['required'] else spec.get('link_authority') in {None, 'publisher'}
            else:
                report = (item.eligible and _open_itemized_shortlist(review.plan)
                          and (spec.get('required', True) or spec.get('order_by_date')))
            if report:
                key = spec['kind'], spec['label']
                applicable, absent = groups.setdefault(key, (set(), set()))
                applicable.add(subject)
                if spec['id'] in missing:
                    absent.add(subject)
    links, details, partial = {}, {}, {}
    for (kind, label), (applicable, absent) in groups.items():
        if absent == applicable:
            (links if kind == 'source_link' else details)[label] = None
        elif absent:
            partial[label, len(absent), len(applicable)] = None
    return tuple(links), tuple(details), tuple(partial)


def _research_display_subject(item):
    from nullion.research_evidence_nodes import publication_subject_key

    if item.requested_subject is not None:
        return 'requested_subject', item.requested_subject
    _, source, scope = item.record_key
    subject = publication_subject_key(item.candidate_destination, source, scope)
    # A publisher may use one destination for multiple shows. Carry the
    # confirmed occurrence through both evidence merging and rendering.
    schedule = item.presentation.starts
    return (*subject, schedule) if schedule else subject


def select_source_items(items, exact_source_urls, *, diagnostics=None):
    """For an explicit source list, keep one reviewed record per URL in request order."""
    if diagnostics is not None:
        diagnostics['reviewed_items'] = len(items)
    if not exact_source_urls:
        return items
    by_source = {}
    for item in items:
        source = item.presentation.source_url
        if source not in exact_source_urls:
            continue
        prior = by_source.get(source)
        if prior is None or (item.complete, item.eligible) > (prior.complete, prior.eligible):
            by_source[source] = item
    admitted = tuple(by_source[url] for url in exact_source_urls if url in by_source)
    if diagnostics is not None and len(admitted) != len(items):
        diagnostics['exact_source_selection_omissions'] = len(items) - len(admitted)
    return admitted


def ranking_shortfall(plan, field, dated, approximate):
    """A relative ordering needs a pair. Catalog availability also needs an actual addition date."""
    minimum = min(2, plan.get('minimum', 1))
    return max(0, minimum - dated - approximate, int(field.get('event') == 'catalog_addition' and not dated))


@dataclass(frozen=True)
class RankingCoverage:
    outcome: str
    field: dict
    dated: int
    approximate: int
    shortfall: int
    targets: tuple[_VerifiedResearchItem, ...]

    def diagnostics(self):
        return {'outcome': self.outcome, 'field': self.field['id'], 'dated_items': self.dated,
                'approximate_date_items': self.approximate, 'remaining': self.shortfall}


def ranking_coverage(items, outcomes):
    """Review one ordering field per outcome, counting each complete display identity once."""
    for key, outcome in outcomes.items():
        plan = outcome.get('itemized')
        if not plan or not _open_itemized_shortlist(plan):
            continue
        for field in plan.get('fields', ()):
            if (not field.get('order_by_date') or field.get('required', True) or field.get('date_window')
                    or field.get('kind', 'fact') != 'fact'):
                continue
            dated, approximate, undated = set(), {}, {}
            for item in items:
                if item.outcome_id != key or not item.complete or not field_applies_to(field, item.requested_subject):
                    continue
                subject = _research_display_subject(item)
                status = item.review.status
                if field['id'] in status.dated_fields:
                    dated.add(subject)
                elif field['id'] in status.approximate_fields:
                    approximate.setdefault(subject, item)
                else:
                    undated.setdefault(subject, item)
            for subject in dated:
                approximate.pop(subject, None)
            missing = ranking_shortfall(plan, field, len(dated), len(approximate))
            choices = [item for subject, item in undated.items() if subject not in dated and subject not in approximate]
            ready = len(dated) + len(approximate) + len(choices) >= plan.get('minimum', 1)
            # Upgrade a coarse year only when all choices are already ranked.
            if not choices and missing:
                choices.extend(approximate.values())
            yield RankingCoverage(key, field, len(dated), len(approximate), missing,
                                  tuple(choices[:missing]) if ready else ())


def reviewed_selection(items, outcomes, *, diagnostics=None, ranking_reviews=None):
    """Return one set of completion receipts and the rows safe to show.

    A missing detail does not erase an eligible record. A discovery lead
    has no publishable claim. Keep tentative alternatives separate from
    confirmed matches independently of whether the minimum has been reached.
    """
    from collections import Counter

    anchors = {key: [] for key in outcomes}
    for item in items:
        if item.complete:
            anchors[item.outcome_id].append(item.title_evidence)
    completed = {
        key for key, row in outcomes.items()
        if len(anchors[key]) >= max(row['itemized'].get('minimum', 1), len(row['itemized'].get('item_sources', ())))
    }
    rankings = tuple(ranking_coverage(items, outcomes))
    if ranking_reviews is not None:
        ranking_reviews.extend(rankings)
    visible = []
    omissions = Counter()
    for item in items:
        if not item.publishable:
            omissions['discovery_only_items'] += 1
        elif item.review.status.outside_required_time:
            omissions['outside_window_items'] += 1
        elif (item.outcome_id in completed and _open_itemized_shortlist(item.review.plan)
              and not item.complete and not item.review.status.has_fact):
            omissions['link_only_items'] += 1
        else:
            visible.append(item)
    if diagnostics is not None:
        missing = Counter((item.outcome_id, field['id']) for item in items
                          for field in item.review.status.unanswered_fields)
        dated = {_research_display_subject(item) for item in visible if item.review.status.dated}
        approximate = {_research_display_subject(item) for item in visible if item.review.status.approximate_fields}
        diagnostics.update(dated_items=len(dated), approximate_date_items=len(approximate - dated),
                           ranking_coverage=[review.diagnostics() for review in rankings],
                           eligible_items=sum(item.eligible for item in items),
                           complete_items=sum(map(len, anchors.values())),
                           visible_items=len(visible),
                           missing_required_fields=[{'outcome': key, 'field': field, 'count': count}
                                                    for (key, field), count in sorted(missing.items())],
                           discovery_only_items=omissions['discovery_only_items'],
                           outside_window_items=omissions['outside_window_items'])
        if omissions['link_only_items']:
            diagnostics['link_only_items'] = omissions['link_only_items']
    # Count recommendations before appending witnesses. A second source
    # for one recommendation must never count as a second recommendation.
    dependencies = {key: {ref.get('invocation_id') for ref in anchors[key]} for key in completed}
    for item in items:
        key = item.outcome_id
        if key not in completed or not item.complete:
            continue
        for spec in item.review.plan.get('fields', ()):
            ref = item.field_evidence.get(spec['id'])
            if ref and (spec.get('required', True) or spec.get('order_by_date')) and ref['invocation_id'] not in dependencies[key]:
                anchors[key].append(ref)
                dependencies[key].add(ref['invocation_id'])
    return {key: anchors[key] if key in completed else [] for key in outcomes}, tuple(visible)

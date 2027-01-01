"""Decide eligibility, completeness and missing detail once per record and request.

Input fields have already been bound to captured sources. This module never
opens sources, interprets user prose, or determines whether a tool executed.
"""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field as dataclass_field, replace
from datetime import date, timedelta
import re
from urllib.parse import urlsplit

from nullion.research_presentation import ResearchItem, ResearchItemField
from nullion.workflow_recovery import fingerprint as _digest

from pydantic import BaseModel, ConfigDict


# One primary answer plus the two bounded lists in the planner schema.
MAX_RESEARCH_ITEMS = 32
PLAN_FIELDS_PER_GROUP = 11
MAX_RESEARCH_FIELDS = 1 + 2 * PLAN_FIELDS_PER_GROUP


def planned_field(spec, title):
    """Only an identity slot inherits the record's already verified title."""
    identity = spec.get('presentation') == 'item_identity'
    return ResearchItemField(spec['label'], spec.get('kind', 'fact'), title if identity else None,
                             included_in_listing=identity, link_authority=spec.get('link_authority'),
                             requested_kind=bool(spec.get('requested_kind')))


def _open_itemized_shortlist(plan):
    return bool(plan.get('allow_alternative_items') and not (
        plan.get('one_item_per_explicit_url') or plan.get('item_sources') or plan.get('requested_subjects')))


def _itemized_field_qualifies(definition):
    return bool(definition.get('required', True) and definition.get('qualifies_item'))


def contradiction_excludes(plan, definition):
    """A negative comparison detail cannot retire a recommendation. A failed condition can."""
    return bool(_open_itemized_shortlist(plan) and definition.get('kind') == 'fact'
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
    fields: tuple[ResearchItemField, ...]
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

    def realign(self, plan, presentation):
        """Keep a retained field by ID and source semantics, never by its old position."""
        fields = presentation.fields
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
            return planned_field(spec, presentation.title)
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
            if spec.get('one_item'):
                continue  # Another item can hold the pick. `reviewed_selection` checks the whole list.
            missing.append(spec)
            if _itemized_field_qualifies(spec):
                eligibility.append(f'{field.label} ({field.special_day})' if field.special_day else field.label)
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
                                outside_window_fields=outside,
                                approximate_fields=approximate,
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
        fields = self.review.realign(plan, self.presentation)
        review = _FieldReview.assess(plan, fields, self.requested_subject)
        kept = {}
        for spec, field in zip(plan['fields'], fields, strict=True):
            if spec.get('presentation') == 'item_identity':
                kept[spec['id']] = self.title_evidence
            elif spec['id'] in self.field_evidence and (field.value is not None or field.statement):
                kept[spec['id']] = self.field_evidence[spec['id']]
        # A diagnostic describes the attempted proof for that field only.
        issues = self.evidence_issues
        if issues and self.review.plan:
            prior = {spec["id"]: spec for spec in self.review.plan["fields"]}
            current = {spec["id"] for spec in review.status.missing_fields if prior.get(spec["id"]) == spec}
            issues = tuple(pair for pair in issues if pair[0] in current)
        return replace(self, review=review, field_evidence=kept, evidence_issues=issues, presentation=replace(
            self.presentation, fields=review.fields, unconfirmed_eligibility=review.status.missing_eligibility))

    def field_status(self, plan):
        return self.for_plan(plan).review.status

    @property
    def slot(self):
        return self.review.slot

    def gap_reference(self, field_id: str) -> dict:
        issue = dict(self.evidence_issues).get(field_id)
        return {"gap_id": self.search_gap_id(field_id),
                **({"previous_evidence_issue": issue} if issue else {})}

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


def partly_answered(item):
    """The planned details that keep their wording but have no confirmed value."""
    return [spec for spec, shown in zip(item.review.plan['fields'], item.presentation.fields, strict=True)
            if shown.statement and shown.value is None and not shown.date_unconfirmed]


def fits_only_in_part(item):
    """Whether an item of an open list answers a condition of the user, but not as asked, such as with a price for other days."""
    return (not item.eligible and _open_itemized_shortlist(item.review.plan)
            and any(_itemized_field_qualifies(spec) for spec in partly_answered(item)))


def requested_item_link(spec):
    """A requested link differs from a destination inferred to aid discovery."""
    return spec.get('kind') == 'source_link' and bool(
        spec.get('required', True) or spec.get('lookup_preference') or 'link_authority' not in spec)


def reviewed_gaps(items):
    """Summarize existing decisions only over subjects to which each field applies."""
    groups, remarks = {}, set()
    for item in items:
        review = item.review
        subject = _research_display_subject(item)
        missing = {spec['id'] for spec in review.status.missing_fields}
        applicable_ids = missing | review.status.confirmed_fields | review.status.approximate_fields
        for spec in review.plan['fields']:
            if spec['id'] not in applicable_ids:
                continue
            if spec['kind'] == 'source_link':
                report = requested_item_link(spec) and (item.eligible or not spec['required'])
            else:
                # A compared item names its own open details (`with_open_details`).
                compared = review.plan.get('requested_subjects') and item.requested_subject is not None
                # An item that no page said anything about counts too, so the answer tells what is missing for it.
                report = (item.publishable and not compared and (item.eligible or not review.status.missing_eligibility)
                          and (spec.get('required', True) or spec.get('order_by_date')))
            if report:
                key = spec['kind'], spec['label']
                applicable, absent = groups.setdefault(key, (set(), set()))
                applicable.add(subject)
                if spec['id'] in missing:
                    absent.add(subject)
                # The plan puts the main answer about an item first. A detail that the user named is a field of its own.
                if spec.get('presentation') == 'synthesis' and spec is review.plan['fields'][0]:
                    remarks.add(key)
    links, details, partial = {}, {}, {}
    for (kind, label), (applicable, absent) in groups.items():
        if absent == applicable:
            (links if kind == 'source_link' else details)[label] = None
        elif absent and (kind, label) not in remarks:
            # A general judgment that only some items have is no detail that a page left open.
            partial[label, len(absent), len(applicable)] = None
    plans = {item.outcome_id: item.review.plan for item in items if item.eligible}
    details.update(dict.fromkeys(_open_picks(plans, items).values()))
    return tuple(links), tuple(details), tuple(partial)


# When something new was asked for, an item that is certainly older than this is marked.
NEW_FOR_DAYS = 365


def with_older_date(item, plan, today):
    """Say on the item itself that it is not new, when newest items were asked for and its reviewed date is long past.

    Sorting alone never excludes an item, so it stays in the list. A year counts from its last day.
    """
    if not any(spec.get('order_by_date') == 'newest_first' and not spec.get('date_window') for spec in plan['fields']):
        return item
    fields = [field for spec, field in zip(plan['fields'], item.presentation.fields, strict=True) if spec.get('order_by_date')]
    known = next(((field.source_day.year, field.source_day.month, field.source_day.day) if field.confirmed and field.source_day
                  else (field.ordering_year, 0, 0) for field in fields
                  if field.confirmed and field.source_day or field.ordering_year), None)
    if not known or date(known[0], known[1] or 12, known[2] or 31) >= today - timedelta(days=NEW_FOR_DAYS):
        return item
    shown = date(*known).isoformat() if known[2] else str(known[0])
    return replace(item, presentation=replace(item.presentation, older_date=shown))


def with_listed_provider_link(item, plan):
    """Answer an empty preferred link with the link of the item's own entry, when it leads to a service the user named.

    Capture recorded that link for this item, so nothing is matched by title here. The result is
    for display. The stored item keeps its gap, so a later opened link can still fill it. The service must be named in the words that asked for this link.
    """
    from nullion.evidence_alignment import publisher_domain_matches, title_key

    url, fields = item.presentation.listed_url, list(item.presentation.fields)
    if not url or not item.publishable or len(plan['fields']) != len(fields):
        return item
    for index, (spec, field) in enumerate(zip(plan['fields'], fields, strict=True)):
        excerpt = spec.get('lookup_request_excerpt')
        if (field.value is not None or field.statement or not excerpt or not spec.get('lookup_preference')
                or spec.get('kind') != 'source_link' or spec.get('link_authority') != 'publisher' or spec.get('link_site') or spec.get('link_word')):
            continue
        names = {*re.findall(r'\w+', excerpt), *(source['name'] for source in plan.get('named_sources') or ()
                                                 if title_key(source['quote']) in title_key(excerpt))}
        if any(publisher_domain_matches(url, name) for name in names):
            fields[index] = replace(field, value=url, source_url=item.presentation.source_url, included_in_listing=True)
    if fields == list(item.presentation.fields):
        return item
    return replace(item, presentation=replace(item.presentation, fields=tuple(fields))).for_plan(plan)


def _comparison_details(plan, subject):
    """What was asked about one compared item: the required details, or the optional ones when there are no others."""
    details = [spec for spec in plan['fields'] if field_applies_to(spec, subject)
               and spec.get('presentation') != 'item_identity' and not spec.get('one_item')]
    return [spec for spec in details if spec.get('required', True)] or details


def _left_open(field):
    """Whether this detail is shown with a mark, because its page does not settle it."""
    return field.kind == 'fact' and bool(field.unclear or field.value is None and field.statement and not field.ordering_year)


def with_marked_judgment(item, plan):
    """Mark the writer's own judgment about an item if it speaks of a detail that is marked itself. The judgment can't be surer than that."""
    from nullion.research_ranking import word_beginnings

    def words(text):
        return {word for word in re.findall(r'\w+', word_beginnings(text.casefold())) if len(word) > 3 and word.isalpha() or word[0] >= '\u3040'}

    fields = item.presentation.fields
    proven = set().union(*(words(field.label) for field in fields if field.kind == 'fact' and field.confirmed and not _left_open(field)))
    unsure = set().union(*(words(field.label) - proven or words(field.label) for field in fields if _left_open(field)))
    rows = tuple(replace(field, rests_on_open=True) if spec.get('presentation') == 'synthesis' and field.value is not None
                 and field.statement and unsure & words(field.statement) else field
                 for spec, field in zip(plan['fields'], fields, strict=True)) if unsure else fields
    return item if rows == fields else replace(item, presentation=replace(item.presentation, fields=rows))


def with_values_before(items, picked):
    """Keep what the answer before showed with a mark for an entry whose open details were looked up again and are still open.

    A plan can name the same detail in other words. Without any value of its own the entry then gets the earlier one under the earlier name.
    """
    from nullion.evidence_alignment import title_key

    if not picked:
        return items
    names = [title_key(item.presentation.title) for item in items]
    marked, pages = ({title_key(title): value for title, value in (picked.get(key) or {}).items()} for key in ('marked', 'open_details'))
    # Two entries of one name can't be told apart.
    return [_with_value_before(item, marked[name], pages[name]) if marked.get(name) and pages.get(name) and names.count(name) == 1 else item
            for item, name in zip(items, names, strict=True)]


def _with_value_before(item, before, page):
    from nullion.evidence_alignment import title_key

    rows, left = [], {title_key(label): (label, text) for label, text in before.items()}
    for field in item.presentation.fields:
        known = left.pop(title_key(field.label), None) if field.kind == 'fact' else None
        empty = field.value is None and not field.statement and not field.unclear
        rows.append(replace(field, statement=known[1], source_url=page) if known and empty else field)
    # A name or a judgment is no value.
    if not any(field.kind == 'fact' and (field.value or field.statement or field.unclear) and not spec.get('presentation')
               for spec, field in zip(item.review.plan['fields'], rows, strict=True)):
        rows += [ResearchItemField(label, 'fact', None, statement=text, source_url=page) for label, text in left.values()]
    return replace(item, presentation=replace(item.presentation, fields=tuple(rows)))


def with_open_details(item, plan):
    """Name what a compared item leaves open. Any other list says it below the items instead."""
    if not plan.get('requested_subjects') or item.requested_subject is None:
        return item
    missing = {spec['id'] for spec in item.review.status.missing_fields}
    labels = tuple(dict.fromkeys(spec['label'] for spec in _comparison_details(plan, item.requested_subject) if spec['id'] in missing))
    return replace(item, presentation=replace(item.presentation, open_details=labels)) if labels else item


def fewer_than_asked(outcomes, items, request):
    """How many entries each shown list has, of the number the user asked for, where it has fewer.

    A number counts if the user wrote it, gave that many addresses, or listed the entries. Then two of the shown
    names stand in the request. Any other number is Nullion's own. A comparison names its missing entries itself.
    """
    from nullion.request_outcomes import research_title_occurs

    names = {}
    for item in items:
        names.setdefault(item.outcome_id, []).append(item.presentation.title)
    counted = []
    for key, row in outcomes.items():
        plan, shown = row['itemized'], names.get(key, ())
        if not 0 < len(shown) < plan.get('minimum', 0) or plan.get('requested_subjects'):
            continue
        if (plan.get('minimum_stated') or plan.get('one_item_per_explicit_url') or not _open_itemized_shortlist(plan)
                and sum(research_title_occurs(name, request) for name in shown) >= min(2, len(shown))):
            counted.append((len(shown), plan['minimum']))
    return tuple(counted)


def subjects_without_items(outcomes, items, submitted=()):
    """The things the user named that no shown item is about, with the details asked for each.

    The plan names what is compared. In any other list of named things, the writer hands in one that no page showed anything
    about with its name alone (``submitted``), so it is never left out silently. In a list of picks, such an entry is just no pick.
    """
    from nullion.evidence_alignment import requested_names
    from nullion.item_values import names_same

    shown = {}
    for item in items:
        shown.setdefault(item.outcome_id, set()).add(item.requested_subject)
    missing = {}
    for key, row in outcomes.items():
        for entry in row['itemized'].get('requested_subjects') or () if key in shown else ():
            if entry['name'] not in shown[key]:
                labels = missing.setdefault(entry['name'], {})
                labels.update((spec['label'], None) for spec in _comparison_details(row['itemized'], entry['name']))
    titles = [item.presentation.title for item in items]
    for entry in submitted:
        name, key = (entry.get('name') or '')[:120], entry.get('outcome')
        if name and key in shown and not _open_itemized_shortlist(outcomes[key]['itemized']) and not requested_names(
                outcomes[key]['itemized'].get('requested_subjects') or (), name) and not (entry.get('facts') or entry.get('links') or entry.get('retained_item')) and not any(
                names_same(name, other) for other in (*titles, *missing)):
            missing[name] = {spec['label']: None for spec in _comparison_details(outcomes[key]['itemized'], name)}
    anywhere = set().union(*shown.values()) if shown else set()
    return tuple((name, tuple(labels)) for name, labels in missing.items() if labels and name not in anywhere)


def sources_without_items(outcomes, items):
    """Services or sites the user named that no shown item came from.

    This speaks only when every shown item of the list states one of the named sources as a whole
    value or is on its site. An item from an unknown place proves nothing about the others.
    Any trace of a source in any shown item keeps it out, so a doubt never becomes a claim.
    """
    import re
    from nullion.evidence_alignment import _publisher_domains, publisher_domain_matches, title_key

    def traces(item):
        fields = item.presentation.fields
        texts = [text for field in fields for text in (field.value, field.statement) if isinstance(text, str)]
        urls = [url for url in (item.presentation.source_url, item.presentation.listed_url,
                                *(field.source_url for field in fields), *texts)
                if url and url.startswith(('https://', 'http://'))]
        return texts, urls

    def words(name):
        site = _publisher_domains()(name)
        return [title_key(site.domain)] if site.suffix and site.domain else re.findall(r'\w+', title_key(name))

    def on_site(url, name):
        site = _publisher_domains()(url)
        return publisher_domain_matches(url, name) or f'{site.domain}.{site.suffix}' == name.casefold()

    shown = [(item.outcome_id, *traces(item)) for item in items]
    # The address without its path, so a word in an article's link is no trace.
    everything = title_key(' '.join(text for _, texts, urls in shown for text in (
        *(text for text in texts if text not in urls), *(_publisher_domains()(url).fqdn for url in urls))))
    empty = {}
    for key, row in outcomes.items():
        sources = row['itemized'].get('named_sources') or ()
        names = {name for source in sources for name in (source['name'], source['quote'])}
        keys = {title_key(name) for name in names} - {''}
        listed = [(texts, urls) for outcome, texts, urls in shown if outcome == key]
        if sources and listed and all(
                any(title_key(part) in keys for text in texts for part in re.split(r'[,;/|、，；・\n]', text))
                or any(on_site(url, name) for url in urls for name in names) for texts, urls in listed):
            empty.update((source['name'], None) for source in sources if not any(
                word in everything for name in (source['name'], source['quote'])
                for word in words(name)))
    return tuple(empty)


def _research_display_subject(item):
    from nullion.evidence_alignment import title_key
    from nullion.research_evidence_nodes import publication_subject_key

    if item.requested_subject is not None:
        return 'requested_subject', item.requested_subject
    _, capture_id, scope = item.record_key
    # Replayed records also carry the document ID in the parent relation.
    subject = publication_subject_key(item.capture_parent or capture_id, scope)
    # One section, card or line can list several items. Their names tell them
    # apart, wherever each name was quoted, so they never share each other's facts.
    if scope[:1] in {('section',), ('linked_listing',), ('sentence',)}:
        subject = (*subject, ('titled', title_key(item.presentation.title)))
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


def _open_picks(plans, items):
    """Required single picks that no item, or more than one item, claims."""
    winners = {}
    for item in items:
        if item.eligible:
            for field in item.review.status.confirmed_fields:
                winners.setdefault((item.outcome_id, field), set()).add(_research_display_subject(item))
    return {(key, spec['id']): spec['label'] for key, plan in plans.items() for spec in plan.get('fields', ())
            if spec.get('one_item') and spec.get('required', True) and len(winners.get((key, spec['id']), ())) != 1}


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
    # Every item without a date, for a reader that opens their pages in one batch.
    undated: tuple[_VerifiedResearchItem, ...] = ()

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
                                  *((tuple(choices[:missing]), tuple(choices)) if ready and missing else ((), ())))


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
    filled = {
        key for key, row in outcomes.items()
        if len(anchors[key]) >= max(row['itemized'].get('minimum', 1), len(row['itemized'].get('item_sources', ())))
    }
    # A list without its requested pick is unfinished, but its rows are settled.
    completed = filled - {key for key, _ in _open_picks({key: row['itemized'] for key, row in outcomes.items()}, items)}
    rankings = tuple(ranking_coverage(items, outcomes))
    if ranking_reviews is not None:
        ranking_reviews.extend(rankings)
    visible = []
    omissions = Counter()
    for item in items:
        if not item.publishable:
            omissions['discovery_only_items'] += 1
        elif item.review.status.outside_required_time or (
                anchors[item.outcome_id] and _open_itemized_shortlist(item.review.plan) and any(
                    (field.surely_other_day or field.other_day and item.outcome_id in filled) and not field.confirmed
                    and _itemized_field_qualifies(spec)
                    for spec, field in zip(item.review.plan['fields'], item.presentation.fields, strict=True))):
            # Without a year a day stays open, but a full list does not need an item of another day. One that the writer
            # says is on other days only fills the list up, as soon as another item fits.
            omissions['outside_window_items'] += 1
        elif (item.outcome_id in filled and _open_itemized_shortlist(item.review.plan)
              and not item.complete and not item.review.status.has_fact and not any(
                  field.kind == 'fact' and (field.statement or field.unclear or field.outside_date_window) for field in item.presentation.fields)):
            # A bare link says nothing beside a complete list.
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


@dataclass(frozen=True, slots=True)
class Work:
    """What a matching page title can repeat about one item."""

    name: str
    details: frozenset = frozenset()
    years: frozenset = frozenset()


def _without(text, words):
    from nullion.evidence_alignment import title_span

    for word in words:
        while span := title_span(word, text):
            text = text[:span[0]] + ' ' + text[span[1]:]
    return text


def names_link_target(field):
    """Whether a wanted link says enough about its page to look for it."""
    return bool(field.get('link_site') and field.get('link_word'))


def link_target_on(field, urls):
    """The wanted link with its site and title word, when its own label names the site of one of these addresses.

    The saved words can name a site that the plan gave no address for. An address that was really seen on it settles which
    site is meant, so no name is ever turned into an address. The words beside the site's name are what the page title shows.
    """
    from nullion.evidence_alignment import publisher_domain_matches, publisher_key, title_span

    label = re.findall(r'[\w-]+', field.get('label') or '')
    excerpt = field.get('lookup_request_excerpt') or ''
    spans = [(start, end) for size in (3, 2, 1) for start in range(len(label) - size + 1) for end in [start + size]
             if size < len(label) <= 4 and title_span(' '.join(label[start:end]), excerpt)]
    for start, end in spans if urls else ():
        if url := next((url for url in urls if publisher_domain_matches(url, ' '.join(label[start:end]))), None):
            *others, word = label[:start] + label[end:]
            return {**field, 'link_site': publisher_key(url), 'link_word': word, **({'link_qualifier': others[0]} if len(others) == 1 else {})}
    return None


def link_matches(work, field, title, url, *, proven=True):
    """Every part of the page title has to be about this item. One unexplained part rejects the page.

    Without `proven`, a title that shows no year or detail can still be worth opening.
    """
    from nullion.evidence_alignment import publisher_domain_matches, same_publisher, title_key, title_span
    from nullion.research_dates import _YEAR

    if not (field.get('link_site') and field.get('link_word')):
        return False
    site = f"https://{field['link_site']}/"
    if not title or not same_publisher(site, url) or not (span := title_span(work.name, title)):
        return False
    words = [field['link_word'], *filter(None, [field.get('link_qualifier')])]
    # The site's own name is on all of its pages, so it says nothing about one item.
    details = [detail for detail in work.details if title_key(detail) not in map(title_key, words)
               and not publisher_domain_matches(site, detail)]
    # An older work can share the name. Ignore years that are part of the name.
    rest = title[:span[0]] + '\0' + title[span[1]:]
    shown = set(_YEAR.findall(rest))
    if not shown <= work.years and (proven or work.years):
        return False  # Before anything is known about the item, a year says nothing against it.
    if proven and not shown and not any(title_span(detail, rest) for detail in details):
        return False
    worded = False
    for part in re.split(r'\s*[|\n·•]\s*|\s+[–—-]\s+', _YEAR.sub(' ', rest)):
        # A sequel, a season, a person or a reaction adds words of its own.
        left = _without(part, words if '\0' in part else [*words, *details])
        has_word = bool(title_span(words[0], part))
        worded = worded or has_word
        if '\0' not in part and (has_word and not re.search(r'[^\W\d]', left)
                                 or publisher_domain_matches(site, left.strip())):
            continue
        if re.search(r'\w', left):
            return False
    return worded

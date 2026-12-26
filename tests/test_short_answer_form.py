"""A supported detail needs no status. A partial one, and a condition that decides on the item, still do."""
from collections import Counter
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st
from jsonschema import Draft202012Validator

from nullion.request_outcomes import research_answer_definition

REF = {'evidence_ref': 'E' + '0' * 16}


def _decoded(slot, *, verdicts=(), retained=False):
    decisions = Counter()
    fields = _normalize_field_slots({'값': slot}, ('값',), _slot_adapter(('값',)), decisions, retained=retained, verdicts=verdicts)
    return [field['publication_status'] for field in fields], decisions


@pytest.mark.parametrize(('slot', 'expected'), [
    ({'statement': '¥990', 'evidence': REF}, ['supported']), ({'evidence': REF}, ['supported']),
    ({'status': 'partial', 'statement': '¥990', 'evidence': REF}, ['partial']),
    ({'status': 'contradicted', 'evidence': REF}, ['contradicted']),
    ({'status': 'missing'}, []), ({'statement': '¥990'}, []), ({}, []), ({'status': 'unsure', 'evidence': REF}, []), (None, []), ('¥990', [])])
def test_only_a_cited_detail_counts_as_supported_without_a_status(slot, expected):
    assert _decoded(slot)[0] == expected


def test_a_condition_without_a_status_decides_nothing():
    values, decisions = _decoded({'statement': 'ドラマ', 'evidence': REF}, verdicts=('값',))
    assert values == [] and decisions['값', 'invalid'] == 1


@settings(max_examples=60, deadline=None)
@given(st.sampled_from(['supported', 'partial', 'contradicted', 'missing']), st.booleans(), st.booleans())
def test_a_given_status_is_never_changed(status, condition, retained):
    slot = {'status': status} if status == 'missing' else {'status': status, 'evidence': REF}
    assert _decoded(slot, verdicts=('값',) if condition else (), retained=retained)[0] == ([] if status == 'missing' else [status])


CONDITION = {'id': 'kind', 'label': '種別', 'kind': 'fact', 'required': True, 'qualifies_item': True}
DAY = {'start': '2026-12-25', 'end': '2026-12-25'}


@pytest.mark.parametrize(('field', 'plan', 'needed'), [
    ({}, {}, True), ({'source_scope': 'schedule_venue'}, {}, True), ({'source_labels': ['ジャンル']}, {}, True),
    ({'date_window': DAY, 'day_only': True}, {}, True), ({'order_by_date': 'newest'}, {}, True),
    ({}, {'one_item_per_explicit_url': True}, True), ({}, {'allow_alternative_items': False}, True),
    ({}, {'allow_alternative_items': False, 'requested_subjects': [{'name': '夜', 'evidence_name': '夜'}]}, True),
    ({'qualifies_item': False, 'requested_kind': True}, {}, True),
    ({'qualifies_item': False}, {}, False), ({'required': False}, {}, False)])
def test_form_and_reader_ask_for_a_status_wherever_it_decides(field, plan, needed):
    note = {'id': 'note', 'label': '補足', 'kind': 'fact', 'required': False}
    itemized = {'minimum': 1, 'allow_alternative_items': True, 'fields': [{**CONDITION, **field}, note], **plan}
    outcomes = {'r': {'required': True, 'kind': 'fact', 'status': 'pending', 'description': '資料', 'itemized': itemized}}
    tool = _publication_tool_with_slots(
        research_answer_definition(SimpleNamespace(outcomes=outcomes, open_issues={})),
        {'r': _slot_adapter(('kind', 'note'))}, {'E1': {'page_title': '夜'}}, {}, outcomes)
    item = Draft202012Validator(tool['input_schema']['properties']['items']['items'])

    def offered(slot):
        return any(item.is_valid({'outcome': 'r', 'candidate_id': 'E1', 'fields': {'kind': kind, 'note': {'statement': '문장', 'evidence': REF}}})
                   for kind in (slot, {**slot, 'statement': '장르'}))

    assert offered({'status': 'supported', 'evidence': REF})
    assert offered({'evidence': REF}) is not needed
    assert ('kind' in explicit_verdicts(itemized)) is needed and 'note' not in explicit_verdicts(itemized)

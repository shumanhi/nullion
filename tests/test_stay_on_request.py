"""An answer holds what was asked for: no other kind, no other day, and no website visit for more of the same."""
import pytest

from nullion.page_answer import PageEvidence, items_schema, readable_items
from nullion.request_outcomes import apply_research_answer
from nullion.research_item_review import reviewed_selection
from nullion.workflow_recovery import WorkflowCheckpoint
from tests.test_page_answer import NOTE, SITE, answer, item, page, plan, read, when

KINDS = [('Töpferkurs in Graz', 'Töpfermarkt'), ('陶芸教室', '陶器市')]


def _kind(label):
    return {'id': 'requested_kind', 'label': label, 'kind': 'fact', 'required': False, 'requested_kind': True, 'role': 'optional_if_available'}


@pytest.mark.parametrize('asked, other', KINDS)
def test_only_a_clear_no_leaves_an_item_out(asked, other):
    rows = [item(name, ('note', 'Text', f'P{n}', 'Text'), **judged) for n, (name, judged) in enumerate((
        ('Nord', {'is_requested_kind': 'yes'}), (other, {'is_requested_kind': 'no'}), ('West', {'is_requested_kind': 'unclear'}),
        ('Ost', {}), ('Mitte', {'is_requested_kind': ['?']})), 1)]
    pages = [page(f"{row['name']}\nText", url=SITE + str(n), title=row['name']) for n, row in enumerate(rows)]
    found = answer(plan(NOTE, _kind(asked), minimum=5), rows, read(*pages))
    assert [row.presentation.title for row in found if not row.disqualified] == ['Nord', 'West', 'Ost', 'Mitte']


def test_the_form_asks_for_the_kind_only_if_one_was_named():
    asked = items_schema({'list': plan(NOTE, _kind('陶芸教室'))['list']['itemized']})
    assert 'is_requested_kind' in asked['required'] and '陶芸教室' in asked['properties']['is_requested_kind']['description']
    assert 'requested_kind' not in asked['properties']['facts']['items']['properties']['field']['enum']
    assert 'is_requested_kind' not in items_schema({'list': plan(NOTE)['list']['itemized']})['properties']


DAYS = {**when('2026-12-10', '2026-12-10', match='schedule'), 'event': 'schedule'}


def _names(quote, judged, *, fits=True, start=()):
    rows = [item('Nord', ('day', '10 December 2026', 'P1', '10 December 2026', '2026-12-10')),
            item('West', ('day', quote, 'P2', quote, *start), **judged)][0 if fits else 1:]
    pages = [page('Nord\n10 December 2026', url=SITE + '1', title='Nord'), page('West\n' + quote, url=SITE + '2', title='West')]
    outcomes = plan(DAYS, minimum=5)
    return [row.presentation.title for row in reviewed_selection(answer(outcomes, rows, read(*pages)), outcomes)[1]]


@pytest.mark.parametrize('judged', [{}, {'is_on_requested_days': 'unclear'}, {'is_on_requested_days': 'yes'}, {'is_on_requested_days': ['no']}])
@pytest.mark.parametrize('quote, start', [
    ('Opens December 3', ()), ('Ab 3. Dezember', ()), ('Since December 3', ('2026-12-03',)), ('Through January 4', ()),
    ('Every Thursday from September 3, 7 pm', ()), ('Every Thursday from September 3, 7 pm', ('2026-12-10',)),
    ('Every Thursday until December 17', ()), ('December 3, 10 and 17', ()), ('3., 10. und 17. Dezember', ()),
    ('12月3日、10日、17日', ()), ('12月3日〜20日', ()), ('December 3', ())])
def test_an_item_that_can_be_on_the_day_stays(quote, start, judged):
    assert _names(quote, judged, start=start) == ['Nord', 'West']


@pytest.mark.parametrize('quote', ['December 3', '3. Dezember', '12月3日'])
def test_an_item_of_another_day_does_not_fill_up_a_short_list(quote):
    said = {'is_on_requested_days': 'no'}
    assert _names(quote, said) == ['Nord']
    # If nothing fits, it is still told with its day. A no that the page itself speaks against changes nothing.
    assert _names(quote, said, fits=False) == ['West'] and _names('December 3 – 20', said) == ['Nord', 'West']


def test_the_form_asks_for_the_days_only_if_the_plan_has_some():
    asked = items_schema({'list': plan(DAYS)['list']['itemized']})
    assert 'is_on_requested_days' in asked['required'] and '2026-12-10' in asked['properties']['is_on_requested_days']['description']
    for spec in (NOTE, {**DAYS, 'date_window': {**DAYS['date_window'], 'match': 'opening_hours'}}):
        assert 'is_on_requested_days' not in items_schema({'list': plan(spec)['list']['itemized']})['properties']


def _whole_answer(rows, lists=('list',)):
    """The reply after every check, from rows as the writer sends them."""
    made = plan(DAYS, _kind('陶芸教室'), minimum=5)['list']
    outcomes = {key: {**made, 'id': key, 'itemized': {**made['itemized']}} for key in lists}
    result = read(*(page(f"{row['name']}\n{row['facts'][0]['quote']}", url=SITE + str(n), title=row['name']) for n, row in enumerate(rows)))
    return apply_research_answer({'items': readable_items(rows, outcomes)}, WorkflowCheckpoint('run', 'chat', 'goal', outcomes=outcomes),
                                 [result], None, lambda row: row.status == 'completed', pages=PageEvidence([result]), request_day='2026-12-01')


def _row(name, at, day='10 December 2026', **judged):
    start = ('2026-12-10',) if day.startswith('10 ') else ()
    row = {**item(name, ('day', day, f'P{at}', day, *start)), **judged}
    return {key: value for key, value in row.items() if key != 'outcome' or 'outcome' in judged}


YES = {'is_requested_kind': 'yes', 'is_on_requested_days': 'yes'}


@pytest.mark.parametrize('question', ['is_requested_kind', 'is_on_requested_days'])
@pytest.mark.parametrize('said', [{}, 'yes', 'unclear', 'maybe', ['no'], None])
def test_a_missing_or_unreadable_answer_never_costs_the_list(question, said):
    judged = {key: value for key, value in YES.items() if key != question}
    text = _whole_answer([_row('Nord', 1, **YES), _row('West', 2, **judged, **({} if said == {} else {question: said}))])
    assert 'Nord' in text and 'West' in text


@pytest.mark.parametrize('west', [_row('West', 2, **{**YES, 'is_requested_kind': 'no'}),
                                  _row('West', 2, 'December 3', **{**YES, 'is_on_requested_days': 'no'})], ids=['kind', 'days'])
def test_a_clear_no_costs_only_its_own_item(west):
    text = _whole_answer([_row('Nord', 1, **YES), west])
    assert 'Nord' in text and 'West' not in text


def test_two_lists_keep_their_items():
    text = _whole_answer([_row('Nord', 1, outcome='list', **YES), _row('West', 2, outcome='別', is_on_requested_days='yes')], ('list', '別'))
    assert 'Nord' in text and 'West' in text

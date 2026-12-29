"""The rows of a browser worker keep their items, and a filter that is set holds for each result."""
import pytest

from test_page_answer import NOTE, PRICE, SITE, TODAY, answer, item, plan, shown
from nullion.page_answer import PageEvidence
from nullion.tools import ToolResult


def worked(*rows, sources=None, url=SITE + 'search'):
    """A browser worker's result. A row is (role, quote, index of its item, its page)."""
    observations = []
    for index, (role, quote, *rest) in enumerate(rows):
        owner, source = (*rest, None, None)[:2]
        observations.append({'label': 'Gesehen', 'quote': quote, 'value': quote, 'semantic_role': role, 'source_index': source or 0,
                             'native_observation_index': index, **({'native_entity_index': owner} if type(owner) is int else {}),
                             **({'native_entity_indices': owner} if isinstance(owner, list) else {})})
    return ToolResult('worker', 'browser_run_task', 'completed', {
        'result_kind': 'source_observations', 'report_status': 'completed', 'page_url': url, 'observations': observations,
        'sources': sources or [{'source_id': 3, 'captured_at': 1.0, 'page_url_ref': True}]})


def test_two_items_of_a_browser_worker_can_have_the_same_times():
    slots = '19:15\n19:30\n19:45'
    result = worked(('entity', 'Trattoria Nove'), ('attribute', slots, 0), ('entity', 'Giano'), ('attribute', slots, 2),
                    ('context', '8. Januar 2027', [0, 2]))
    shown_page, = PageEvidence([result]).pages
    assert [text for _, text in shown_page.parts].count(slots) == 2
    assert '(Gesehen of Giano)\n' + slots in PageEvidence([result]).message()
    found = answer(plan(NOTE), [item('Trattoria Nove', ('note', '19:15, 19:30, 19:45', 'P1', slots)),
                                item('Giano', ('note', '19:15, 19:30, 19:45', 'P1', 'Giano\n' + slots))], result)
    assert [row.presentation.title for row in found] == ['Trattoria Nove', 'Giano']
    assert [shown(row, 'Hinweis') for row in found] == ['19:15, 19:30, 19:45'] * 2



@pytest.mark.parametrize('count, length', [(3, 5), (18, 12), (40, 60)])
def test_a_shared_detail_names_its_items_whatever_their_number(count, length):
    names = [f'館{n}'.ljust(length, 'の') for n in range(count)]
    result = worked(*(('entity', name) for name in names), ('context', '棚にあり', list(range(count))))
    head = next(line for line in PageEvidence([result]).message().splitlines() if line.startswith('(Gesehen of 館0'))
    told = [name for name in names if name in head]
    assert told == names if count < 40 else told and head.endswith(f' and {count - len(told)} more of the items here)')


@pytest.mark.parametrize('name, quote, kept', [
    ('Hotel Adler', '$251', True), ('Hotel Adler', 'Hotel Adler $251', True), ('Hotel Krone', '$251', False),
    ('Hotel Krone', '$180', True), ('Hotel Adler', 'Hotel Krone\n$180', False), ('Hotel Adler', '$99', False)])
def test_a_price_of_a_browser_worker_belongs_to_the_item_it_was_seen_with(name, quote, kept):
    result = worked(('entity', 'Hotel Adler'), ('attribute', '$251', 0), ('entity', 'Hotel Krone'), ('attribute', '$180', 2), ('attribute', '$99'))
    stats = {}
    found = answer(plan(PRICE), [item(name, ('price', quote.split()[-1], 'P1', quote))], result, stats=stats)
    assert any(field.label == 'Preis' and field.value for row in found for field in row.presentation.fields) is kept, stats


@pytest.mark.parametrize('price, kept', [('$166', True), ('$138', False)])
def test_rooms_that_differ_in_one_word_keep_their_own_prices(price, kept):
    result = worked(('entity', '1 King Junior Suite Hearing Accessible'), ('attribute', '$166', 0),
                    ('entity', '1 King Studio Suite Hearing Accessible'), ('attribute', '$138', 2))
    found = answer(plan(PRICE), [item('1 King Junior Suite Hearing Accessible', ('price', price, 'P1', price))], result)
    assert any(field.label == 'Preis' and field.value for row in found for field in row.presentation.fields) is kept


def checked(result, name, text, quote, *others):
    """How a fact of a browser worker's result comes out: 'proven', 'unclear' or why it is doubted or refused."""
    from nullion.page_answer import _ItemCheck

    proof = _ItemCheck(PageEvidence([result]), {result.invocation_id: result}, name, TODAY, 'America/New_York', (name, *others)).prove(
        {'field': 'x', 'text': text, 'page': 'P1', 'quote': quote})
    return proof if isinstance(proof, str) else proof.doubt or ('unclear' if proof.fact.get('unclear') else 'proven')


def test_a_longer_name_is_another_item():
    result = worked(('entity', 'Laden 5'), ('attribute', '$10', 0), ('entity', 'Laden 5 Nord'), ('attribute', '$20', 2))
    assert [checked(result, 'Laden 5', price, price) for price in ('$10', '$20')] == ['proven', 'value_of_another_item']
    # Without rows of its own the name fits two others.
    result = worked(('entity', 'Laden 5 Nord'), ('attribute', '$10', 0), ('entity', 'Laden 5 Ost'), ('attribute', '$20', 2))
    assert checked(result, 'Laden 5', '$20', '$20') == 'unclear'
    assert checked(result, 'Laden 5', '$20', '$20', 'Laden 5 Nord', 'Laden 5 Ost') == 'value_of_another_item'
    # A quote that joins two rows of one of them doesn't say which one is meant.
    result = worked(('entity', 'Laden 5 Nord'), ('attribute', '256 GB', 0), ('attribute', '$10', 0),
                    ('entity', 'Laden 5 Ost'), ('attribute', '512 GB', 3), ('attribute', '$20', 3))
    assert checked(result, 'Laden 5', '$10', '256 GB\n$10') == 'unclear'


def test_a_name_counts_as_the_worker_gave_it_not_with_all_of_its_line():
    result = worked(('entity', 'Hotel Adler · 4 Sterne'), ('attribute', '$10', 0), ('entity', 'Hotel Adler Nord'), ('attribute', '$20', 2))
    result.output['observations'][0]['value'] = 'Hotel Adler'
    assert [checked(result, 'Hotel Adler', price, price) for price in ('$10', '$20')] == ['proven', 'value_of_another_item']


def test_an_item_that_the_worker_calls_by_its_number_is_known_by_its_line():
    result = worked(('entity', '2190\nAcela\nab 5:27'), ('attribute', '$95', 0), ('entity', '2150\nAcela\nab 7:57'), ('attribute', '$117', 2))
    for index, number in ((0, '2190'), (2, '2150')):
        result.output['observations'][index]['value'] = number
    assert [checked(result, 'Acela 2190', price, price) for price in ('$95', '$117')] == ['proven', 'value_of_another_item']
    assert checked(result, 'Acela', '$95', '$95') == 'unclear'


def test_a_row_that_nobody_gave_to_the_item_is_shown_as_unclear():
    result = worked(('entity', 'Trattoria Nove'), ('attribute', '19:15', 0), ('attribute', '20:30'), ('attribute', '21:45'))
    result.output['observations'][3]['not_confirmed_for'] = 'Giano'
    assert checked(result, 'Giano', '19:15', '19:15') == 'unclear'
    assert checked(result, 'Giano', '19:15', '19:15', 'Trattoria Nove') == 'value_of_another_item'
    assert checked(result, 'Giano', '21:45', '21:45') == 'unclear'
    assert checked(result, 'Trattoria Nove', '21:45', '21:45') == 'value_of_another_item'
    # The page has only this item.
    assert checked(result, 'Trattoria Nove', '20:30', '20:30') == 'proven'


def test_what_holds_for_the_whole_page_holds_for_each_item():
    result = worked(('entity', 'Giano'), ('entity', 'Trattoria Nove'), ('context', '8. Januar 2027'), ('context', '$30'), ('attribute', '20:30'))
    assert checked(result, 'Giano', '8. Januar 2027', '8. Januar 2027') == 'proven'
    assert checked(result, 'Giano', '20:30', '20:30') == 'unclear'
    # A price needs its item all the same.
    assert checked(result, 'Giano', '$30', '$30') == 'price_of_another_item'


def test_two_items_with_one_name_stay_two():
    result = worked(('entity', 'Filiale'), ('attribute', 'Hauptstr. 5', 0), ('attribute', '$10', 0),
                    ('entity', 'Filiale'), ('attribute', 'Marktplatz 1', 3), ('attribute', '$20', 3))
    assert checked(result, 'Filiale', '$10', '$10') == 'unclear'
    assert checked(result, 'Filiale', '$10', 'Hauptstr. 5\n$10') == 'proven'
    assert checked(result, 'Filiale', '$20', 'Hauptstr. 5\n$20') == 'quote_not_on_page'


def test_a_price_in_the_row_below_its_room_is_found():
    result = worked(('entity', 'Hotel Adler'), ('attribute', 'Deluxe room', 0), ('attribute', '$251', 0))
    assert checked(result, 'Hotel Adler', 'Deluxe room $251', 'Deluxe room\n$251') == 'proven'


def test_a_browser_worker_names_the_page_of_each_row_and_its_own_words_prove_nothing():
    result = worked(('entity', 'Hotel Adler', None, 0), ('attribute', '$251', 0, 0), ('entity', 'Museum', None, 1), sources=[
        {'source_id': 1, 'captured_at': 1.0, 'source_url': SITE + 'hotel'}, {'source_id': 2, 'captured_at': 2.0, 'source_url': SITE + 'museum'}])
    evidence = PageEvidence([result])
    assert {page.url: [text for _, text in page.parts] for page in evidence.pages} == {
        SITE + 'hotel': ['Hotel Adler', '$251'], SITE + 'museum': ['Museum']}
    assert not any(evidence.places(page, 'Gesehen') for page in evidence.pages)


def _with_filter(label, *, owner=None, **more):
    rows = worked(('entity', 'Haus A'), ('attribute', '$10', 0), ('entity', 'Haus B'), ('attribute', '$20', 2), ('interface_control', label, owner))
    rows.output['observations'][4].update({'control_index': 0, 'applies_to_results': True, 'control_state': {
        'tag': 'BUTTON', 'role': 'checkbox', 'label': label, 'text': label, 'checked': True, 'observed_property': 'checked'}, **more})
    return rows


@pytest.mark.parametrize('result', [_with_filter('Kamin'), _with_filter('Kamin', owner=0), _with_filter('Kamin', not_confirmed_for='Haus B')])
def test_a_filter_that_is_set_holds_for_each_result(result):
    assert [checked(result, name, 'Kamin', 'Kamin', 'Haus A', 'Haus B') for name in ('Haus A', 'Haus B')] == ['proven'] * 2
    # Without the page's proof, it says nothing about them.
    result.output['observations'][4].pop('applies_to_results')
    assert checked(result, 'Haus B', 'Kamin', 'Kamin', 'Haus A', 'Haus B') != 'proven'


def test_the_limit_of_a_filter_is_no_price_or_rating_of_a_result():
    assert checked(_with_filter('Bis $600'), 'Haus A', '$600', 'Bis $600') == 'price_of_another_item'
    assert checked(_with_filter('4.5 stars & up'), 'Haus A', '4.5 stars', '4.5 stars & up') == 'number_of_another_item'


def test_a_choice_of_a_menu_that_nobody_chose_is_not_shown():
    menu = {'tag': 'SELECT', 'label': 'Zimmer', 'text': 'Alle\n2 Zimmer\n3 Zimmer', 'value': '2', 'observed_property': 'value',
            'options': [{'text': '2 Zimmer', 'value': '2', 'selected': True}, {'text': '3 Zimmer', 'value': '3', 'selected': False}]}
    result = _with_filter('2 Zimmer', control_state=menu)
    assert checked(result, 'Haus A', '2 Zimmer', '2 Zimmer') == 'proven'
    assert checked(result, 'Haus A', '3 Zimmer', '3 Zimmer') == 'quote_not_on_page'


def test_an_item_that_a_visit_reported_stays_if_none_of_its_details_is_settled():
    """A hotel was dropped from the list because its price and its rating both had only a mark."""
    result = worked(('entity', 'Hotel Adler'), ('attribute', '$251', 0), ('entity', 'Hotel Krone'), ('attribute', '$180', 2), ('attribute', '$199'))
    krone, unknown = (answer(plan({**PRICE, 'required': True}), [item(name, ('price', '$251', 'P1', '$251'))], result) for name in ('Hotel Krone', 'Hotel Linde'))
    assert [(row.unverified_discovery_lead, row.eligible) for row in krone] == [(False, False)]
    assert not unknown


@pytest.mark.parametrize(('text', 'kept'), [
    ('$253 plus $39.14 Steuer, zusammen $292.14', True), ('$253, zusammen $292.14', False), ('$292.14', False),
    ('$253 plus $39.14 Steuer, zusammen $300', False), ('$253 plus $40 Steuer, zusammen $293', False)])
def test_a_total_is_right_if_the_visit_gives_the_parts_that_it_names(text, kept):
    """A page can write the same currency in two ways."""
    price = '$253\n2 Nächte\nOhne: US$ 39.14 Steuer'
    result = worked(('entity', 'Hotel Adler'), ('attribute', price, 0), ('attribute', 'Mit Garten', 0), ('entity', 'Hotel Krone'), ('attribute', '$180', 3))
    facts = [('price', text, 'P1', price), ('note', 'Mit Garten', 'P1', 'Mit Garten')]
    adler, = answer(plan(PRICE, NOTE), [item('Hotel Adler', *facts)], result)
    assert shown(adler, 'Preis') == (text if kept else None)
    assert not any(shown(row, 'Preis') for row in answer(plan(PRICE, NOTE), [item('Hotel Krone', *facts)], result))

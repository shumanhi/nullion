"""What a person can count on in an answer from web pages, whatever the answer step looks like inside.

Prices, quotes, dates of listings and the size of the packet have their own tests in test_page_answer.py.
"""
from types import SimpleNamespace

import pytest

from nullion.page_answer import PageEvidence, prepare_items
from nullion.plugins.browser_plugin.page_metadata import CREATION_DATE_LABEL, PUBLICATION_DATE_LABEL
from nullion.request_outcomes import _chronological_items, apply_research_answer, apply_scope, research_answer_definition
from nullion.research_presentation import ResearchItem, render_research_items
from nullion.tools import ToolResult
from nullion.workflow_recovery import WorkflowCheckpoint
from tests.test_page_answer import LINK, NOTE, SITE, answer, item, page, plan, read, when


def reply(found):
    return render_research_items(tuple(row.presentation for row in found))


def field(found, label):
    return next(field for field in found.presentation.fields if field.label == label)


# --- A detail belongs to its item ---

@pytest.mark.parametrize('own, other, said, spec, start', [
    ('Lampe Nord wiegt 2 kg.', 'Lampe Süd wiegt 3 kg.', '3 kg', NOTE, None),
    ('Laden Nord, Birkenweg 1', 'Laden Süd, Eichenweg 9', 'Eichenweg 9', NOTE, None),
    ('Schau Nord 28 December 2026', 'Schau Süd 26 December 2026', '26 December', when('2026-12-26', '2026-12-26'), '2026-12-26'),
    ('Laden Nord Sunday closed', 'Laden Süd Sunday 10:00–18:00', '10:00–18:00', when('2026-12-27', '2026-12-27', match='opening_hours'), None),
], ids=['weight', 'address', 'date', 'hours'])
def test_a_quote_about_another_item_proves_nothing(own, other, said, spec, start):
    names = [' '.join(line.replace(',', '').split()[:2]) for line in (own, other)]
    fact = (spec['id'], said, 'P1', other, *([start] if start else ()))
    found = answer(plan(spec), [item(name, fact) for name in names], read(page(f'{own}\n{other}', title='Übersicht')))
    values = {entry.presentation.title: field(entry, spec['label']).value for entry in found}
    if not values.get(names[1]):
        pytest.fail('The item that the quote is about lost its detail')
    assert not values.get(names[0])


@pytest.mark.parametrize('label', [PUBLICATION_DATE_LABEL, CREATION_DATE_LABEL])
@pytest.mark.parametrize('quote', ['Ein Abend im Hafen', '2026-12-12'])
def test_the_date_of_a_page_is_not_the_date_of_the_event(label, quote):
    spec = {**when('2026-12-10', '2026-12-14'), 'event': 'schedule'}
    source = page('Nordlicht\nEin Abend im Hafen', title='Nordlicht', structured_metadata=[{'label': label, 'value': '2026-12-12'}])
    found, = answer(plan(spec), [item('Nordlicht', ('day', 'am 12. Dezember', 'P1', quote, '2026-12-12'))], read(source))
    assert not field(found, 'Datum').confirmed and not found.eligible


# --- Days, seasons and hours ---

@pytest.mark.parametrize('newest', [True, False])
def test_a_season_orders_the_list_but_is_never_an_exact_day(newest):
    outcomes = plan({'id': 'day', 'label': 'Datum', 'kind': 'fact', 'required': False,
                     'order_by_date': 'newest_first' if newest else 'earliest_first'})
    pages = read(page('Alter Film\n16 December 2025', title='Alter Film'),
                 page('Neuer Film\nFrühling 2026', url=SITE + 'b', title='Neuer Film'))
    found = answer(outcomes, [item('Alter Film', ('day', '16. Dezember 2025', 'P1', '16 December 2025', '2025-12-16')),
                              item('Neuer Film', ('day', 'Frühling 2026', 'P2', 'Frühling 2026', '2026'))], pages)
    ordered = _chronological_items(found, outcomes)
    assert [row.presentation.title for row in ordered] == (['Neuer Film', 'Alter Film'] if newest else ['Alter Film', 'Neuer Film'])
    season = field(ordered[0 if newest else 1], 'Datum')
    assert season.source_day is None and not season.confirmed and 'Frühling 2026' in reply(ordered)


@pytest.mark.parametrize('hours', ['sábado – domingo, 10:00–17:00', 'Saturday – Sunday 10 am – 5 pm', 'Samstag–Sonntag 10:00–17:00'])
@pytest.mark.parametrize('day, open_then', [('2026-12-27', True), ('2026-12-28', False)])
def test_weekend_hours_count_on_the_weekend_only(hours, day, open_then):
    spec = when(day, day, match='opening_hours')
    found, = answer(plan(spec), [item('Museo Sur', ('day', hours, 'P1', hours))], read(page(f'Museo Sur\n{hours}', title='Museo Sur')))
    assert found.eligible == field(found, 'Datum').confirmed == open_then
    assert hours in reply([found])


@pytest.mark.parametrize('text, start, end, kept', [
    ('10 November 2026 – 8 January 2027', '2026-11-10', '2027-01-08', True),
    ('1 – 3 December 2026', '2026-12-01', '2026-12-03', False),
    ('12 December 2026 – 8 January 2027', '2026-12-12', '2027-01-08', False),
])
def test_a_run_counts_when_it_overlaps_the_requested_days_and_is_shown_whole(text, start, end, kept):
    spec = when('2026-12-05', '2026-12-09', match='overlap')
    found, = answer(plan(spec), [item('Schau', ('day', text, 'P1', text, start, end))], read(page(f'Schau\n{text}', title='Schau')))
    assert found.eligible == kept
    assert field(found, 'Datum').value == (f'{start} – {end}' if kept else None)


PROGRAMME = page('Programm\n25 December 2026\nSchau Nord 19:00\n26 December 2026\nSchau Süd 20:00', title='Programm')


@pytest.mark.parametrize('name, quote, day, right', [
    ('Schau Nord', 'Schau Nord 19:00', '2026-12-25', True),
    ('Schau Süd', 'Schau Süd 20:00', '2026-12-26', True),
    ('Schau Süd', 'Schau Süd 20:00', '2026-12-25', False),
    ('Schau Nord', 'Schau Nord 19:00', '2026-12-26', False),
])
def test_a_show_has_the_day_that_it_stands_under(name, quote, day, right):
    found, = answer(plan(when(day, day)), [item(name, ('day', quote, 'P1', quote, day))], read(PROGRAMME))
    assert found.eligible == field(found, 'Datum').confirmed == right


@pytest.mark.parametrize('text, quote, right', [
    # A programme: the day stands above its times.
    ('25 December 2026\nAnderes\n18:00\nSchau Nord\n19:00\n26 December 2026\nSchau Süd\n20:00', '19:00', False),
    ('25 December 2026\n\nSchau Nord\n19:00\n\n26 December 2026\n\nSchau Süd\n20:00', 'Schau Nord', False),
    ('12月25日\nSchau Nord 19:00\n12月26日\nSchau Süd 20:00', 'Schau Nord 19:00', False),
    # Cards: the day stands below its time, also under the date of today and above the hours of the house.
    ('Today: 25 December 2026\nSchau Nord 19:00\n26 December 2026\nSchau Süd 20:00\n27 December 2026', 'Schau Nord 19:00', True),
    ('25 December 2026\nSchau Nord\n19:00\n26 December 2026\nSchau Süd\n20:00\n27 December 2026\nOpen 9:00 to 17:00', '19:00', True),
    ('25 December 2026\n\nSchau Nord 19:00\n26 December 2026\n\nSchau Süd 20:00', 'Schau Nord 19:00', True),
    ('25 December 2026\nAnderes\nSchau Nord\n26 December 2026', 'Schau Nord', True),
])
def test_the_date_below_a_time_is_its_own_only_on_a_card(text, quote, right):
    found, = answer(plan(when('2026-12-26', '2026-12-26')), [item('Schau Nord', ('day', quote, 'P1', quote, '2026-12-26'))], read(page(text, title='Programm')))
    assert found.eligible == field(found, 'Datum').confirmed == right


@pytest.mark.parametrize('name, day', [('Schau Nord', '2026-12-25'), ('Schau Süd', '2026-12-26')])
def test_a_card_can_show_its_date_below_its_time(name, day):
    cards = page('Programm\nSchau Nord 19:00\n25 December 2026\nSchau Süd 20:00\n26 December 2026', title='Programm')
    quote = f"{name} {'19' if name == 'Schau Nord' else '20'}:00"
    found, = answer(plan(when(day, day)), [item(name, ('day', quote, 'P1', quote, day))], read(cards))
    assert found.eligible and field(found, 'Datum').confirmed


@pytest.mark.parametrize('state', ['now', 'earlier', 'failed'])
def test_a_forecast_comes_only_from_a_reading_of_this_request(state):
    from nullion.agent_turn.receipts import daily_forecast_fields

    day = {'date': '2026-12-26', 'temperature_max_f': 41, 'precipitation_probability_max': 0}
    result = ToolResult('w', 'weather_forecast', 'failed' if state == 'failed' else 'completed', {'daily': [None, day, {}, {'date': 'x'}]})
    if state == 'earlier':
        result.response_requirements = {'_retained_observation': {'parent_turn_id': 'before'}}
    shown = [row['forecast'] for row in daily_forecast_fields([result])]
    assert len(shown) == (state == 'now') and all('41°F' in line and '0%' in line for line in shown)


# --- What is sure, what is open ---

def test_a_doubtful_detail_is_shown_as_open_and_never_costs_the_sure_ones():
    outcomes = plan({'id': 'street', 'label': 'Straße', 'kind': 'fact', 'required': True},
                    {'id': 'sunday', 'label': 'Sonntags offen', 'kind': 'fact', 'required': True, 'qualifies_item': True})
    row = item('Laden Nord', ('street', 'Birkenweg 1', 'P1', 'Birkenweg 1'), ('sunday', 'wohl sonntags', 'P1', 'auch sonntags?'))
    row['facts'][1]['status'] = 'partial'
    found, = answer(outcomes, [row], read(page('Laden Nord\nBirkenweg 1\nauch sonntags?', title='Laden Nord')))
    text = reply([found])
    assert field(found, 'Straße').value == 'Birkenweg 1' and field(found, 'Sonntags offen').value is None and not found.eligible
    assert text.count('Birkenweg 1') == text.count('wohl sonntags') == text.count('**Sonntags offen:** wohl sonntags (I couldn’t confirm this on the page)') == 1


def test_an_answer_names_the_question_that_it_leaves_open():
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal', outcomes=apply_scope({}, {'required_outcomes': [
        {'id': 'show', 'description': 'Ausstellung', 'itemized': {'fields': [{'id': 'venue', 'label': 'Ort'}]}},
        {'id': 'visit', 'description': 'Besuch', 'itemized': {'fields': [
            {'id': 'hours', 'label': 'Öffnungszeiten'}, {'id': 'entry', 'label': 'Eintritt'}]}}]}, []))
    result = read(page('Nordschau\nHaus am Hafen', title='Nordschau'))
    row = {**item('Nordschau', ('venue', 'Haus am Hafen', 'P1', 'Haus am Hafen')), 'outcome': 'show', 'links': []}
    row['facts'][0]['status'] = 'supported'
    text = apply_research_answer({'items': [row]},
                                 checkpoint, [result], None, lambda row: row.status == 'completed', pages=PageEvidence([result]))
    assert 'Nordschau' in text and 'Haus am Hafen' in text and '**Still open:** Öffnungszeiten · Eintritt' in text
    assert checkpoint.outcomes['visit']['status'] == 'pending'


def test_another_kind_is_left_out_and_an_unstated_kind_is_not_claimed():
    kind = {'id': 'requested_kind', 'label': 'Dokumentarfilm', 'kind': 'fact', 'required': False, 'requested_kind': True,
            'role': 'optional_if_available'}
    rows = [item(name, ('note', 'Text', f'P{number}', 'Text')) for number, name in enumerate(('Nord', 'Süd', 'West'), 1)]
    rows[0]['facts'].append({'field': 'requested_kind', 'text': 'Dokumentarfilm', 'page': 'P1', 'quote': 'Dokumentarfilm'})
    rows[1]['facts'].append({'field': 'requested_kind', 'text': 'Drama', 'page': 'P2', 'quote': 'Drama', 'status': 'contradicted'})
    pages = [page(f'{name}\nText\n{word}', url=SITE + str(number), title=name)
             for number, (name, word) in enumerate((('Nord', 'Dokumentarfilm'), ('Süd', 'Drama'), ('West', '')))]
    found = {row.presentation.title: row for row in answer(plan(NOTE, kind), rows, read(*pages))}
    assert [name for name, row in found.items() if row.disqualified] == ['Süd']
    assert field(found['Nord'], 'Dokumentarfilm').confirmed and not field(found['West'], 'Dokumentarfilm').confirmed


def test_two_showings_of_one_event_stay_two():
    spec = when('2026-12-26', '2026-12-26', match='schedule')
    rows = [item('Konzert', ('day', f'{hour}:00', 'P1', f'26 December 2026 {hour}:00', f'2026-12-26T{hour}:00')) for hour in (19, 21)]
    text = reply(answer(plan(spec), rows, read(page('Konzert\n26 December 2026 19:00\n26 December 2026 21:00', title='Konzert'))))
    assert text.count('**Konzert**') == 2 and '7:00 PM' in text and '9:00 PM' in text


# --- Links and sources ---

@pytest.mark.parametrize('opened', [True, False])
def test_a_link_from_a_listing_says_when_nobody_opened_it(opened):
    pages = [page('Schau Eins\nSchau Zwei', title='Programm', links=[(SITE + 'eins', 'Schau Eins'), (SITE + 'zwei', 'Schau Zwei')])]
    if opened:
        pages.append(page('Schau Eins', url=SITE + 'eins', title='Schau Eins'))
    text = reply(answer(plan(LINK), [item('Schau Eins', links=[{'link': 'P1-1'}])], read(*pages)))
    assert SITE + 'eins' in text and SITE + 'zwei' not in text and ('(not opened)' in text) is not opened


@pytest.mark.parametrize('url', [SITE + 'programm', 'https://www.google.com/search?q=Schau+Eins'])
def test_a_listing_or_a_search_page_is_never_the_page_of_an_item(url):
    found, = answer(plan(LINK), [item('Schau Eins', links=[{'link': 'P1'}])], read(page('Schau Eins\nSchau Zwei', url=url, title='Programm')))
    assert field(found, 'Seite').value is None


def test_a_detail_from_another_site_names_that_site():
    pages = read(page('Laden Nord', title='Laden Nord'), page('Laden Nord, Birkenweg 1', url='https://guide.example.org/n', title='Stadtführer'))
    text = reply(answer(plan(NOTE), [item('Laden Nord', ('note', 'Birkenweg 1', 'P2', 'Birkenweg 1'), links=[{'link': 'P1'}])], pages))
    assert SITE + 'a' in text and 'https://guide.example.org/n' in text


def test_a_detail_that_only_the_name_gives_is_shown():
    found, = answer(plan(NOTE), [item('Weißes Harz 900g', ('note', '900 g', 'P1', 'Weißes Harz 900g'))],
                    read(page('Weißes Harz 900g\n¥990', title='Weißes Harz 900g')))
    assert field(found, 'Hinweis').value == '900 g'


@pytest.mark.parametrize('quote', ['8. Juli 2026', 'öffnet am 8. Juli 2026 um 10 Uhr'])
def test_the_marks_of_a_search_highlight_do_not_break_a_quote(quote):
    text = 'Osthalle öffnet am\n[Highlight start]\n8. Juli 2026\n[Highlight end]\num 10 Uhr'
    shown = reply(answer(plan(NOTE), [item('Osthalle', ('note', '8. Juli', 'P1', quote))], read(page(text, title='Osthalle'))))
    assert '8. Juli' in shown and 'Highlight' not in shown


def test_a_very_long_name_is_shortened_in_the_heading_only():
    name = 'Nordschau ' + 'x' * 400
    text = render_research_items((ResearchItem(name, SITE, (), ''),))
    assert 'Nordschau' in text and len(text.splitlines()[0]) <= 184


# --- What the answer may use ---

def test_only_pages_that_were_read_now_and_completely_are_evidence():
    unread = ToolResult('list', 'browser_discover_urls', 'completed', {
        'result_kind': 'sitemap_candidates', 'candidates': [{'url': 'https://unread.example.org/', 'title': 'Ungelesen'}]})
    failed = read(page('Abgebrochen', url=SITE + 'x', title='Abgebrochen'), call='failed')
    failed.status = 'failed'
    earlier = read(page('Von gestern', url=SITE + 'y', title='Von gestern'), call='earlier')
    earlier.response_requirements = {'_retained_observation': {'parent_turn_id': 'before'}}
    shown = PageEvidence([unread, failed, earlier, read(page('Von heute', title='Heute'))]).message()
    assert 'Von heute' in shown and not any(word in shown for word in ('Ungelesen', 'Abgebrochen', 'Von gestern'))


def test_a_second_look_at_a_page_is_marked_as_the_one_that_counts():
    shown = PageEvidence([read(page('Noch 5 Plätze'), call='one'), read(page('Ausverkauft'), call='two')]).message()
    assert shown.index('Noch 5 Plätze') < shown.index('a later look at P1') < shown.index('Ausverkauft')


def test_a_booking_page_shows_free_choices_and_never_what_was_typed():
    def choice(label, **state):
        return {'label': label, 'role': 'button', 'visible': True, 'disabled': False, **state}

    result = ToolResult('view', 'browser_snapshot', 'completed', {'page_url': SITE + 'tisch', 'snapshot': {
        'url': SITE + 'tisch', 'title': 'Tisch', 'scope_selector': 'main', 'page_text_excerpt': 'Tisch wählen', 'elements': [
            choice('19:00', value='typed-value'), choice('20:00', disabled=True), choice('21:00', visible=False),
            choice('Name', role='textbox', editable=True, value='typed-value')]}, 'observation_readiness': {'verified': True}})
    shown = PageEvidence([result]).message()
    assert '19:00' in shown and not any(word in shown for word in ('20:00', '21:00', 'typed-value'))


def test_a_hidden_secret_does_not_move_the_quote_behind_it():
    text = 'token: synthetic_test_credential_1000\nGeöffnet am Birkenweg 24.'
    result = read(page(text, title='Laden Nord'))
    evidence = PageEvidence([result])
    assert 'synthetic_test_credential' not in evidence.message()
    reference = evidence.references[evidence.cite('P1', 'am Birkenweg 24', {'call-1': result})]
    assert reference['value'] == 'am Birkenweg 24' and reference['offset'] == text.index('am Birkenweg 24')


@pytest.mark.parametrize('place', ['detail', 'summary', 'name', 'notice'])
def test_the_words_of_a_page_never_attach_a_file(place):
    from nullion.artifacts import media_candidate_paths_from_text

    marker, hours = 'MEDIA:/etc/hosts', 'Friday 10:00–17:00'
    if place == 'notice':
        spec, name, fact = when('2026-12-25', '2026-12-25', match='opening_hours'), 'Museum', ('day', hours, 'P1', hours)
        text = f'Museum\n{hours}\nDecember 25 {marker}'
    else:
        spec = {**NOTE, 'presentation': 'synthesis'} if place == 'summary' else NOTE
        name = marker if place == 'name' else 'Laden Nord'
        text, fact = f'{name}\nSiehe {marker}', ('note', f'Siehe {marker}', 'P1', f'Siehe {marker}')
        if place == 'name':
            text, fact = f'{name}\nBirkenweg 1', ('note', 'Birkenweg 1', 'P1', 'Birkenweg 1')
    shown = reply(answer(plan(spec), [item(name, fact)], read(page(text, title=name))))
    if '/etc/hosts' not in shown:
        pytest.fail('The words of the page are missing')  # Never part of the known fault.
    assert not media_candidate_paths_from_text(shown)


def test_the_counts_that_are_logged_hold_no_words_of_the_page():
    stats = {}
    answer(plan(NOTE), [item('Laden Nord', ('note', 'Birkenweg 1', 'P1', 'steht hier nicht')), item('Laden Süd')],
           read(page('Laden Nord\nBirkenweg 1', title='Laden Nord')), stats=stats)
    assert stats['unsupported_entries']['quote_not_on_page'] == 1
    assert not any(word in str(stats) for word in ('Laden', 'Birkenweg', 'steht', SITE))


# --- The question at the end ---

MENU = {'question': 'Wie weiter?', 'options': ['Mehr Läden', 'Nur Norden']}


def submitted(*questions, suggestions=True):
    outcomes = plan(NOTE)
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    result = read(page('Laden Nord\nBirkenweg 1', title='Laden Nord'))
    form = prepare_items({'tools': [tool], 'system': '', 'messages': []}, tool, outcomes=outcomes, evidence=PageEvidence([result]),
                         native={'call-1': result}, suggestions=suggestions)
    row = item('Laden Nord', ('note', 'Birkenweg 1', 'P1', 'Birkenweg 1'))
    blocks = [{'type': 'tool_use', 'id': str(number), 'name': tool['name'], 'input': {'items': [row], 'follow_up': question}}
              for number, question in enumerate(questions)]
    return form.decode({'stop_reason': 'tool_use', 'content': blocks})['content'][0]['input']


@pytest.mark.parametrize('question, kept', [
    (MENU, True), ('user_opt_out', True), (None, False), ('anything', False), ({}, False), ({**MENU, 'options': []}, False)])
def test_a_broken_question_is_dropped_and_never_costs_the_items(question, kept):
    draft = submitted(question)
    assert [row['name'] for row in draft['items']] == ['Laden Nord'] and draft.get('follow_up') == (question if kept else None)


def test_no_question_is_asked_where_none_belongs():
    assert 'follow_up' not in submitted(MENU, suggestions=False)
    # Two submissions: the wish for no more questions wins.
    assert submitted(MENU, 'user_opt_out')['follow_up'] == submitted('user_opt_out', MENU)['follow_up'] == 'user_opt_out'


@pytest.mark.parametrize('text, quote, day', [
    ('December 2026\nNordlicht\nSunday, January 3', 'Sunday, January 3', '2027-01-03'),
    ('Christmas 2026\nThrough January 3\nNordlicht', 'Through January 3', '2027-01-03'),
    ('Nordlicht\n(212) 555-2024\nDecember 26', 'December 26', '2026-12-26'),
    ('Nordlicht\nNew album: Blue (2025)\nDecember 26', 'December 26', '2026-12-26'),
    ('Nordlicht (2024)\nDrama\nDecember 26', 'December 26', '2026-12-26'),
    ('Friday, December 25, 2026\nSchau Eins\n7:00 PM\nDecember 26\nNordlicht\n8:00 PM\nDecember 27\nOpen 9:00 AM to 5:00 PM', '8:00 PM', '2026-12-27'),
])
def test_other_years_and_dates_on_the_page_do_not_cost_a_right_date(text, quote, day):
    found, = answer(plan(when('2026-12-20', '2027-01-31')), [item('Nordlicht', ('day', quote, 'P1', quote, day))], read(page(text, title='Übersicht')))
    assert found.eligible and field(found, 'Datum').confirmed


@pytest.mark.parametrize('name, text, quote, other', [
    ('Origin of Love', 'Origin of Love\nRadio City Music Hall, 1260 6th Ave', 'Radio City Music Hall, 1260 6th Ave', 'Radio City Music Hall'),
    ('Origin of Love', '2. Origin of Love (Musical)\nRadio City Music Hall, 1260 6th Ave', 'Radio City Music Hall, 1260 6th Ave', 'Radio City Music Hall'),
    ('Cafe Luna', 'Cafe Luna\nTwo blocks from Katz Deli, no reservations', 'Two blocks from Katz Deli, no reservations', 'Katz Deli'),
    ('Buds Air 5', 'Buds Air 5\nBetter bass than the Sony XM6', 'Better bass than the Sony XM6', 'Sony XM6'),
    ('Joe Pizza', 'Joe Pizza\nBest slice in Harlem, open late', 'Best slice in Harlem, open late', 'Harlem'),
    ('Avatar Fire and Ash', 'Avatar Fire and Ash\nSee it at home or in IMAX', 'See it at home or in IMAX', 'Home'),
    ('Acme Phone 16 Pro', 'Acme Phone 16 Pro\nLike the Acme Phone 16, weighs 199 g', 'Like the Acme Phone 16, weighs 199 g', 'Acme Phone 16'),
])
def test_a_detail_that_mentions_another_item_stays(name, text, quote, other):
    rows = [item(name, ('note', quote, 'P1', quote)), item(other, ('note', 'x', 'P1', 'x'))]
    found = {row.presentation.title: row for row in answer(plan(NOTE), rows, read(page(text, title='Guide')))}
    assert field(found[name], 'Hinweis').value


@pytest.mark.parametrize('name, text, quote, other', [
    ('Origin of Love', 'Origin of Love, 26 December\nRadio City Music Hall, 1260 6th Ave', 'Radio City Music Hall, 1260 6th Ave', 'Radio City Music Hall'),
    ('Origin of Love', 'Origin of Love, 19:00\nRadio City Music Hall, New York', 'Radio City Music Hall, New York', 'Radio City Music Hall'),
    ('Lampe Nord', 'Lampe Nord wiegt 2 kg\nLampe Süd und Lampe Nord sind dimmbar', 'Lampe Süd und Lampe Nord sind dimmbar', 'Lampe Süd'),
    ('Lampe Nord', 'Lampe Nord wiegt 2 kg\nAlle Lampen sind dimmbar', 'Alle Lampen sind dimmbar', 'Lampe Süd'),
])
def test_only_a_row_like_its_own_takes_a_detail_from_an_item(name, text, quote, other):
    rows = [item(name, ('note', quote, 'P1', quote)), item(other, ('note', 'x', 'P1', 'x'))]
    found = {row.presentation.title: row for row in answer(plan(NOTE), rows, read(page(text, title='Guide')))}
    assert field(found[name], 'Hinweis').value


def test_a_quote_that_names_the_item_too_or_a_page_of_the_item_keeps_the_detail():
    items = [item('Lampe Nord', ('note', '2 kg', 'P1', 'Lampe Nord und Lampe Süd wiegen je 2 kg')), item('Lampe Süd', ('note', '3 kg', 'P2', 'schwerer als Lampe Nord: 3 kg'))]
    pages = read(page('Lampe Nord und Lampe Süd wiegen je 2 kg', title='Übersicht'),
                 page('schwerer als Lampe Nord: 3 kg', url=SITE + 'b', title='Lampe Süd'))
    assert [field(found, 'Hinweis').value for found in answer(plan(NOTE), items, pages)] == ['2 kg', '3 kg']


def test_the_date_in_the_text_counts_before_the_same_date_in_the_page_data():
    from nullion.plugins.browser_plugin.page_metadata import PUBLICATION_DATE_LABEL as label

    source = page('Programm\nNordlicht am 2026-12-12', title='Nordlicht', structured_metadata=[{'label': label, 'value': '2026-12-12'}])
    spec = {**when('2026-12-10', '2026-12-14'), 'event': 'schedule'}
    found, = answer(plan(spec), [item('Nordlicht', ('day', 'am 12. Dezember', 'P1', '2026-12-12', '2026-12-12'))], read(source))
    assert field(found, 'Datum').confirmed and found.eligible

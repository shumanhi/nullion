"""A link that nobody showed is taken out. The answer around it stays."""
from types import SimpleNamespace

import pytest

from nullion.agent_turn.reply import _drop_unknown_links
from nullion.request_outcomes import answer_without_links, ground_research_links
from nullion.tools import ToolResult

READ, GUESSED, GIVEN = 'https://zoo.test/panda', 'https://made.test/up', 'https://mine.test/list?a=1&b=2'


def _publish(text, unverified):
    page = {'status': 'completed', 'requested_url': READ, 'page_url': READ, 'read_kind': 'text'}
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'pages': [page],
        'documents': [{'url': READ, 'text': 'Der Rote Panda.', 'links': []}]}, None)
    turn = SimpleNamespace(results=[read], state={'user_message': f'Vergleiche mit {GIVEN}'})
    parsed = SimpleNamespace(content=[{'type': 'text', 'text': text}])
    attempt = SimpleNamespace(response={'stop_reason': 'end_turn', 'content': parsed.content})
    _drop_unknown_links(turn, attempt, parsed, unverified)
    assert attempt.response['content'] is parsed.content or attempt.response['content'] == parsed.content
    return parsed.content[0]['text']


def test_only_the_unknown_link_goes():
    text = f'Der Rote Panda lebt im [Himalaya]({GUESSED}).\n\n- [Zoo]({READ})\n- {GUESSED}\n\nDeine Liste: {GIVEN}'
    assert _publish(text, {READ, GUESSED, GIVEN}) == (
        f'Der Rote Panda lebt im Himalaya.\n\n- [Zoo]({READ})\n\nDeine Liste: {GIVEN}')


@pytest.mark.parametrize('text', ['Zwei Bilder von Roten Pandas.', f'Bild vom [Zoo]({READ})'])
def test_an_answer_with_nothing_unknown_goes_out_unchanged(text):
    assert _publish(text, {READ} if READ in text else set()) == text


def test_an_answer_of_nothing_but_unknown_links_says_so():
    assert _publish(f'- {GUESSED}\n- <{GUESSED}>', {GUESSED}) == 'I couldn’t verify those source links.'


def test_words_and_other_lines_stay_as_they_are():
    text = f'Eins\n\n---\n\n**[Zwei]({GUESSED})** und {GUESSED}.\n| a | b |'
    kept = answer_without_links(text, {GUESSED})
    assert kept.startswith('Eins\n\n---\n\n') and 'Zwei' in kept and 'made.test' not in kept and kept.endswith('| a | b |')


@pytest.mark.parametrize('line, kept', [
    # Seen in a deadline report on 2026-12-28: "ESPP: ." and "Review the statement and ; amount not in email."
    (f'- **31. Dez., 20 Uhr — Plan:** [Jetzt anmelden]({GUESSED}).', '- **31. Dez., 20 Uhr — Plan:** Jetzt anmelden.'),
    (f'- **1月10日:** [試用終了]({GUESSED}); $5', '- **1月10日:** 試用終了; $5'),
    (f'Review the statement and [pay the minimum]({GUESSED}); amount not in email.',
     'Review the statement and pay the minimum; amount not in email.'),
    (f'- [Best tacos]({GUESSED}) — $5', '- Best tacos — $5'),
    ('- [Mail](http://127.0.0.1/x) — $5', '- Mail — $5'),
    (f'Try [Bistro]({GUESSED}).', 'Try Bistro.'),
    (f'- **Plan** — [Jetzt anmelden]({GUESSED})', '- **Plan** — Jetzt anmelden'),
    (f'| [Bar]({GUESSED}) | $5 |', '| Bar | $5 |'),
    (f'- [Name]({GUESSED}) (not opened) – $5', '- Name – $5'),
    # At the end of a line, a cell or a bracket, words only name a source that nobody saw.
    (f'- **Preis:** $5 [Source]({GUESSED})', '- **Preis:** $5'),
    (f'- Bar, $5 [1]({GUESSED})', '- Bar, $5'),
    (f'| Bar | $5 | [Source]({GUESSED}) |', '| Bar | $5 |  |'),
    (f'Kosten: $5 ([Quelle]({GUESSED}))', 'Kosten: $5 ()'),
    # A line of nothing but unknown links says nothing.
    (f'Bars:\n- [Bistro]({GUESSED})\n- **[Adega]({GUESSED})**', 'Bars:'),
    # These words only say where something comes from, or are an address of their own.
    (f'It costs $5. [Source]({GUESSED})', 'It costs $5.'),
    (f'Pay at [made.test/up]({GUESSED})', 'Pay at'),
])
def test_the_words_of_a_removed_link_stay_when_the_sentence_or_the_line_needs_them(line, kept):
    assert ground_research_links(line, (), lambda _: False) == kept


LONG = 'https://www.laden.test/Feder-Stahl-20/dp/B0C5K2DJZT/ref=sr_1_1?dib=eyJ2&keywords=feder%2Bstahl&th=1'
OTHER = 'https://www.laden.test/ばね-8/dp/B0D7H3QGGP/ref=sr_1_4?dib=eyJ2&th=1'


def _from_saved_chat(line, *urls):
    saved = ToolResult('h', 'chat_history_search', 'completed', {
        'matches': [{'structured_refs': [{'type': 'url', 'url': url} for url in urls]}]}, None)
    return ground_research_links(line, [saved], lambda _: False)


@pytest.mark.parametrize('written, seen', [
    ('https://www.laden.test/dp/B0C5K2DJZT', LONG),
    ('https://laden.test/dp/B0C5K2DJZT/', LONG),
    ('https://www.laden.test/dp/B0D7H3QGGP?th=1', OTHER),
    (LONG.split('?')[0], LONG),
])
@pytest.mark.parametrize('line', ['- [Feder, 20 Stück]({}) – 0,8 mm', 'ばねは {} です'])
def test_a_shortened_link_becomes_the_one_that_was_seen(written, seen, line):
    shown = _from_saved_chat(line.format(written), LONG, OTHER)
    assert shown.count(seen) == 1 and f'({written})' not in shown and '(not opened)' in shown


@pytest.mark.parametrize('written, seen', [
    # Another record, another site and another value were never shown.
    ('https://www.laden.test/dp/B0XXXXXXXX', (LONG, OTHER)),
    ('https://www.markt.test/dp/B0C5K2DJZT', (LONG,)),
    ('https://www.laden.test/dp/B0C5K2DJZT?th=2', (LONG,)),
    # Two seen pages fit, so nobody can tell which one is meant.
    ('https://www.laden.test/dp/B0C5K2DJZT', (LONG, 'https://www.laden.test/reviews/dp/B0C5K2DJZT')),
    # A section or a year is a page of its own, and so is the start page.
    ('https://blatt.test/news', ('https://blatt.test/news/turm-eröffnet',)),
    ('https://blatt.test/news/2026', ('https://blatt.test/news/2026/turm-eröffnet',)),
    ('https://blatt.test/', ('https://blatt.test/news/turm-eröffnet',)),
    # A number can be a section, too, and a single part can belong to anything.
    ('https://blatt.test/forum/12345', ('https://blatt.test/forum/12345/thema/678',)),
    ('https://blatt.test/programm/2026-12-29', ('https://blatt.test/programm/2026-12-29/konzert-7',)),
    ('https://blatt.test/kinos/10115', ('https://blatt.test/kinos/10115/バビロン',)),
    ('https://blatt.test/12345', ('https://blatt.test/bestellung/12345/storno', 'https://blatt.test/bestellung/12345')),
    ('https://blatt.test/events', ('https://blatt.test/events?page=3',)),
])
def test_a_link_that_fits_no_seen_one_for_certain_still_goes(written, seen):
    assert _from_saved_chat(f'- [Turm]({written}) – offen', *seen) == '- Turm – offen'


def test_an_opened_page_is_meant_before_a_listed_one():
    pages = [{'status': 'completed', 'requested_url': LONG, 'page_url': LONG, 'read_kind': 'text'}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'pages': pages, 'documents': [{'url': LONG, 'text': 'Feder', 'links': [
            {'text': 'Fragen', 'url': 'https://www.laden.test/fragen/dp/B0C5K2DJZT', 'listing_content_link': True}]}]}, None)
    shown = ground_research_links('Sie kostet 8 Euro: https://www.laden.test/dp/B0C5K2DJZT', [read], lambda _: True)
    assert LONG in shown and 'not opened' not in shown and 'fragen' not in shown


def test_two_opened_pages_that_fit_leave_the_listed_one_out():
    opened = [LONG, 'https://www.laden.test/fragen/dp/B0C5K2DJZT']
    listed = 'https://www.laden.test/angebote/dp/B0C5K2DJZT'
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'requested_url': url, 'page_url': url, 'read_kind': 'text'} for url in opened],
        'documents': [{'url': url, 'text': 'Feder', 'links': [
            {'text': 'Angebote', 'url': listed, 'listing_content_link': True}]} for url in opened]}, None)
    assert ground_research_links('- [Feder](https://www.laden.test/dp/B0C5K2DJZT) – 8 €', [read], lambda _: True) == '- Feder – 8 €'

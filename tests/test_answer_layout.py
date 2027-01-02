"""The layout of an answer: a lead line, a list of details, each said once, and the link of its own item."""
from unittest.mock import patch

from hypothesis import given, settings, strategies as st
import pytest

from nullion.chat_text import apply_presentation_preferences
from nullion.preferences import PresentationPolicy
from nullion.research_presentation import RESEARCH_LABELS, ResearchItem, ResearchItemField, render_research_items
from nullion.slack_app import _format_slack_reply
from nullion.telegram_formatting import format_telegram_text, telegram_plain_text

URL = 'https://a.test/liste'

UNSURE = '(I couldn’t confirm this on the page)'


def fact(label, value=None, statement=None, **more):
    return ResearchItemField(label, 'fact', value, statement=statement, **more)


def test_a_passage_that_settles_nothing_stands_once_with_its_label_and_a_mark():
    item = ResearchItem('Haus Nord', URL, (fact('Lage', 'Hafen', 'Direkt am Hafen'), fact('Status', None, 'Offen bis 22:00.'),
        fact('Stunden', None, 'Offen bis 22:00'), fact('Hinweis', None, 'Heute offen bis 22:00')), '',
        unconfirmed_eligibility=('Hinweis', 'Preis'))
    text = render_research_items((item,), unavailable_details=('Status', 'Hinweis', 'Garten'))
    assert text.count('ffen bis 22:00') == 1 and '- **Status / Stunden / Hinweis:** Heute offen bis 22:00 (I couldn’t confirm this on the page)' in text
    assert '- **Not confirmed:** Preis' in text and text.startswith('**Haus Nord**')
    assert text.index('Direkt am Hafen') < text.index('\n- ')
    # The link closes the item on a line of its own.
    assert text.split('\n\n')[0].endswith(f'\n[a.test]({URL})')


@pytest.mark.parametrize('label, value, line', [
    ('Open tonight', 'Open tonight until 10:00 PM', '**Open tonight** until 10:00 PM'),
    ('Table for 2 at 7:30 PM', 'table for 2 at 7:30 PM', '**table for 2 at 7:30 PM**'),
    ('予約できる', '予約できる', '**予約できる**'),
    ('Open', 'Opening at 9', '**Open:** Opening at 9'),
    ('営業', '営業 9:00', '**営業** 9:00'),
    ('Ort:', 'Hafen', '**Ort:** Hafen'),
])
def test_a_label_that_the_detail_repeats_is_said_once(label, value, line):
    assert '- ' + line in render_research_items((ResearchItem('Nord', URL, (fact(label, value),), ''),))


words = st.text(alphabet='abcdeöß日月 *_[]|`:', min_size=1, max_size=30).filter(lambda text: any(char.isalnum() for char in text))


@settings(max_examples=150, deadline=None)
@given(st.lists(st.tuples(words, words, st.booleans(), st.booleans()), min_size=1, max_size=5))
def test_every_item_keeps_its_details_and_a_link(rows):
    items = tuple(ResearchItem(f'Ding {index}', URL if shared else f'https://b.test/{index}', (
        fact('Feld', value) if sure else fact('Feld', None, value),), '') for index, (_, value, sure, shared) in enumerate(rows))
    text = render_research_items(items)
    alone = len({item.source_url for item in items}) == 1 and len(items) > 1
    # A mark that would stand in every item of a list is one line below it.
    everywhere = len(items) > 1 and not any(sure for _, _, sure, _ in rows)
    assert ('**I couldn’t confirm this on the page:** Feld' in text) is everywhere
    for item, (_, value, sure, _) in zip(items, rows, strict=True):
        block = next(part for part in text.split('\n\n') if part.startswith(f'**{item.title}**'))
        assert (UNSURE in block or ' ‡' in block) == (not sure and not everywhere)
        assert alone or f']({item.source_url})' in block
    assert text.count(f']({URL})') <= len(items) and not any(name in text for name in ('Supporting source', 'Source detail'))
    # The same layout on every surface.
    assert telegram_plain_text(text).count('• ') >= len(items) or alone
    assert '\n- ' not in _format_slack_reply(text) and '\n- ' not in format_telegram_text(text)[0]


def test_the_labels_of_the_layout_can_all_be_translated():
    item = ResearchItem('Nord', URL, (fact('Preis', None, 'ab 5'),), '')
    text = render_research_items((item, ResearchItem('Süd', URL + '2', (), '', unconfirmed_eligibility=('Tag',))),
                                 captions={key: 'ÜBERSETZT' for key in RESEARCH_LABELS})
    assert 'ab 5 (ÜBERSETZT)' in text and 'onfirmed' not in text


@pytest.mark.parametrize('style', ['plain', 'light', 'full'])
def test_the_saved_format_choice_still_holds(style):
    from dataclasses import replace

    from nullion.preferences import load_preferences

    text = render_research_items((ResearchItem('Nord', URL, (fact('Preis', '5'),), ''),))
    shown = apply_presentation_preferences(text, preferences=replace(load_preferences(), markdown_style=style))
    assert ('**' in shown) == (style != 'plain') and 'Preis' in shown


def two_items():
    return tuple(ResearchItem(name, f'https://{name.lower()}.test/', (fact('Lage', 'Hafen', f'{name} liegt am Hafen.'),), '')
                 for name in ('Nord', 'Ost'))


@pytest.mark.parametrize('emoji', ['none', 'standard'])
def test_a_list_gets_one_headline_and_only_that_line_gets_the_emoji(emoji):
    prefs = PresentationPolicy(emoji_level=emoji)
    with patch('nullion.chat_text._presentation_preferences', return_value=prefs):
        fitting = render_research_items(two_items(), headline='Kaffee in der Altstadt')
        plain = render_research_items(two_items(), headline='')
        none = render_research_items(two_items(), headline=None)
    icon = '' if emoji == 'none' else '🔎 '
    assert fitting.startswith(f'{icon}**Kaffee in der Altstadt**\n\n')
    assert plain.startswith(f'{icon}**Here’s what I found**\n\n')
    assert 'what I found' not in none and fitting.count('🔎') <= 1
    assert render_research_items((), headline='Kaffee') == ''


@given(st.text(min_size=1, max_size=90))
def test_a_headline_never_formats_the_reply(words):
    text = render_research_items(two_items(), headline=words)
    first, rest = text.split('\n\n', 1)
    assert '\n' not in first and rest == render_research_items(two_items()).removeprefix('🔎 ')


def test_a_job_keeps_its_own_title():
    from nullion.agent_turn.state import answer_headline

    assert answer_headline({'tool_flow_context': {'scheduled_task_run': True}}, {'headline': 'Kaffee'}) is None
    assert answer_headline({}, {'headline': 'Kaffee'}) == 'Kaffee' and answer_headline({}, None) == ''


@pytest.mark.parametrize('headline', [None, 'Öffnungszeiten am Sonntag'])
@pytest.mark.parametrize('allowed', [True, False])
def test_a_written_answer_takes_the_headline_it_was_given(headline, allowed):
    from nullion.page_answer import PageEvidence, prepare_prose

    form = {'name': 'answer', 'description': '', 'input_schema': {}}
    request = prepare_prose({'tools': [form], 'system': ''}, form, outcomes={}, evidence=PageEvidence(()), native={}, headline=allowed)
    offered = request.options['tools'][0]['input_schema']
    assert ('headline' in offered['properties']) is allowed and 'headline' not in offered['required']
    draft = {'answer': 'Offen bis 17 Uhr.', 'outcomes': [], **({'headline': headline} if headline else {})}
    decoded = request.decode({'content': [{'type': 'tool_use', 'id': 'a', 'name': 'answer', 'input': draft}]})
    answer = decoded['content'][0]['input']['answer']
    assert (f'**{headline}**\n\n' in answer) is bool(headline and allowed) and answer.endswith('Offen bis 17 Uhr.')


def test_an_open_detail_whose_passage_has_no_row_stays_in_the_list_of_gaps():
    # The passage equals the item's name, or a value that another detail confirms.
    for fields in ((fact('Status', None, 'Haus Nord'),), (fact('Lage', 'Hafen'), fact('Status', None, 'Hafen'))):
        text = render_research_items((ResearchItem('Haus Nord', URL, fields, '', unconfirmed_eligibility=('Status',)),),
                                     unavailable_details=('Status',))
        assert text.count('Status') == 2 and UNSURE not in text


def test_a_shared_open_passage_names_its_detail():
    items = tuple(ResearchItem(name, f'https://{name.lower()}.test/', (fact('Status', None, 'Beide Häuser öffnen später.', statement_ref='s'),), '')
                  for name in ('Nord', 'Ost'))
    text = render_research_items(items, unavailable_details=('Status',))
    assert text.count('Beide Häuser') == 1 and f'**Status:** Beide Häuser öffnen später. {UNSURE}' in text


@given(st.permutations(['Offen bis 22:00', 'Heute offen bis 22:00', 'Heute offen bis 22:00, sonntags zu']), st.integers(0, 2))
def test_merging_passages_keeps_every_label_and_the_link(passages, linked):
    other = 'https://b.test/zeiten'
    fields = tuple(fact(f'Detail{i}', None, words, source_url=other) for i, words in enumerate(passages))
    text = render_research_items((ResearchItem('Haus Nord', URL, fields, ''),))
    assert text.count(other) == 1 and all(f'Detail{i}' in text for i in range(3)) and text.count('ffen bis') == 1


def test_a_link_stays_when_a_confirmed_value_repeats_an_open_passage():
    other = 'https://b.test/zeiten'
    for order in (1, -1):
        fields = (fact('Zeit', '22:00', source_url=other), fact('Status', None, '22:00', source_url=other))[::order]
        assert render_research_items((ResearchItem('Haus Nord', URL, fields, ''),)).count(other) == 1


def test_a_count_of_open_details_goes_only_if_every_open_item_says_so():
    marked = ResearchItem('Nord', URL, (fact('Preis', None, 'Ab 9 Euro.'),), '')
    silent = ResearchItem('Ost', 'https://b.test/', (fact('Preis'),), '')
    settled = ResearchItem('West', 'https://c.test/', (fact('Preis', '9 Euro'),), '')
    assert 'Preis (missing for Ost)' in render_research_items((marked, silent), partial_gaps=(('Preis', 1, 2),))
    assert 'Preis (' not in render_research_items((marked, settled), partial_gaps=(('Preis', 1, 2),))


def test_a_long_list_of_items_with_an_open_detail_gets_their_number():
    items = tuple(ResearchItem(f'Haus {n}', f'https://a{n}.test/', (fact('Preis', '9 Euro' if n == 0 else None),), '') for n in range(5))
    assert 'Preis (missing for 4/5)' in render_research_items(items, partial_gaps=(('Preis', 4, 5),))


@pytest.mark.parametrize('headline', ['Kaffee auf https://a.test/x', 'Kaffee auf WWW.a.test', 'Kaffee ' * 20])
def test_a_headline_with_an_address_or_a_long_text_is_not_used(headline):
    from nullion.research_presentation import usable_headline

    assert usable_headline(headline) == '' and usable_headline('Kaffee [neu]') == 'Kaffee \\[neu\\]'
    assert '**Here’s what I found**' in render_research_items(two_items(), headline=headline)


def test_long_shop_names_are_shortened_unless_two_would_look_alike():
    name = 'Klebstoff ' * 12
    items = [ResearchItem(name + end, f'https://{end}.test/', (fact('Preis', '9 Euro'),), '') for end in ('rot', 'blau')]
    alike = render_research_items(tuple(items))
    assert 'rot**' in alike and 'blau**' in alike
    alone = render_research_items((items[0], ResearchItem('Leim', URL, (fact('Preis', '5 Euro'),), '')))
    assert '…**' in alone and 'rot**' not in alone


def test_an_unopened_page_is_named_by_its_site():
    item = ResearchItem('Leim [neu]', 'https://a.test/s?q=leim', (fact('Preis', '5 Euro'),), '', listed_url='https://b.test/leim')
    assert '[b.test](https://b.test/leim) (not opened)' in render_research_items((item,))
    same = ResearchItem('Leim [neu]', 'https://a.test/liste', (fact('Preis', '5 Euro'),), '', listed_url='https://a.test/leim')
    assert '[Leim neu · a.test](https://a.test/leim) (not opened)' in render_research_items((same,))


def test_a_news_headline_stays_whole():
    headline = 'Weekend pause in violent storms as skies reload for early week impact on East and West coasts'
    item = ResearchItem(headline, URL, (fact('What happened', 'A lull'),), '')
    assert f'**{headline}**' in render_research_items((item,))


def test_a_shortened_name_ends_with_a_word():
    item = ResearchItem('K' * 70 + ' neu | - und noch viel mehr Text' + ' dazu' * 4, URL, (fact('Preis', '9 Euro'),), '')
    assert f"**{'K' * 70} neu…**" in render_research_items((item,))


def test_a_note_stays_when_no_row_says_what_it_says():
    def pair(field):
        return tuple(ResearchItem(name, f'https://{name.lower()}.test/', (field,), '') for name in ('Nord', 'Ost'))

    # A date can have a value and still be open.
    dated = render_research_items(pair(fact('Datum', '2026-12-26', date_unconfirmed=True)), unavailable_details=('Datum',))
    assert '**Details not confirmed:** Datum' in dated
    # The missing link belongs to another part of the question, not to these confirmed values.
    linked = render_research_items(pair(fact('Website', 'nord.test')), unavailable_links=('Website',))
    assert '**Links I couldn’t find:** Website' in linked


@given(st.permutations([("互換性", False), ("Why", True), ("Precio", True), ("Lieferung", False)]))
def test_details_keep_the_order_of_the_plan(fields):
    """An open answer to the question stands where it was planned, not below its reasons."""
    text = render_research_items((ResearchItem("用紙", "https://shop.test/a", tuple(
        fact(label, f"{label} 1") if sure else fact(label, statement=f"{label} 1") for label, sure in fields), ""),))
    assert sorted(fields, key=lambda field: text.index(f"{field[0]}")) == fields
    assert text.count(" ‡\n") == 2 and text.endswith("\n\n‡ I couldn’t confirm this on the page")


@pytest.mark.parametrize("value,shown", [
    ("Printable card paper in folded format", "- Printable card paper in folded format"),
    ("printable card paper", None),
    ("White cardstock", "- White cardstock"),
])
def test_the_requested_kind_is_not_repeated(value, shown):
    kind = fact("Printable card paper", value, requested_kind=True)
    text = render_research_items((ResearchItem("用紙", "https://shop.test/a", (fact("Price", "$5"), kind), ""),))
    assert text.casefold().count("printable card paper") == (shown or "").casefold().count("printable card paper")
    assert shown is None or shown in text.splitlines()


def test_a_kind_that_is_open_or_shared_or_from_another_page_keeps_its_facts():
    def show(*fields):
        return render_research_items((ResearchItem("用紙", "https://shop.test/a", fields, ""),))

    assert "- **Card paper:** maybe (I couldn’t confirm this on the page)" in show(
        fact("Card paper", statement="maybe", requested_kind=True))
    assert "**Type:** Card paper" in show(fact("Card paper", "Card paper", requested_kind=True), fact("Type", "Card paper"))
    assert "https://other.test/b" in show(fact("Price", "$5"), fact(
        "Card paper", "Card paper", requested_kind=True, source_url="https://other.test/b"))


@pytest.mark.parametrize('field', [
    fact('Preis', '9 Euro'), fact('Preis', '9 Euro', 'Nur 9 Euro.'), fact('Laden', 'Leim und Farbe', requested_kind=True)])
def test_a_further_page_of_a_site_closes_the_item_and_a_search_page_is_no_source(field):
    from dataclasses import replace
    field = replace(field, source_url='https://a.test/laeden')
    search = replace(field, source_url='https://search.brave.com/search?q=leim+kaufen&source=desktop')
    with patch.dict('os.environ', {'NULLION_BROWSER_SEARCH_ENGINES': 'https://search.brave.com/search?q={searchTerms}'}):
        text = render_research_items((ResearchItem('Leim', URL, (field, search), ''),))
    assert text.splitlines()[-1] == f'[a.test]({URL}) · [a.test 2](https://a.test/laeden)' and search.source_url not in text


@pytest.mark.parametrize(('headline', 'shown'), [
    ('Konzerte am 2026-12-26', False), ('Konzerte am 26. Dezember', False), ('12月26日 のコンサート', False),
    ('Konzerte am 27. Dezember', True), ('Shows December 26–28', True), ('Shows Dec 26 & 27', True), ('Shows 25.–26. Dezember', True), ('26 Konzerte', True), ('', True), (None, True)])
def test_a_day_that_the_headline_gives_does_not_stand_below_it_again(headline, shown):
    from datetime import date
    rows = [ResearchItem(name, f'https://{name}.test/', (fact('Beginn', start.replace('T', ' '), source_day=date(2026, 12, 26), occurrence=start),), '')
            for name, start in (('nord', '2026-12-26T17:30'), ('ost', '2026-12-26T19:00'))]
    text = render_research_items(tuple(rows), headline=headline)
    assert text.count('**Beginn:**') == (3 if shown else 2), text


def test_the_timing_record_keeps_the_lengths_of_a_form_and_none_of_its_text():
    from types import SimpleNamespace
    from nullion.item_values import _Text
    from nullion.page_answer import _written_chars

    page = SimpleNamespace(texts=(('/text', _Text('Haus am See ist heute offen. Eintritt 5 €. Mit Garten. Ausverkauft. Ausverkauft.')),))
    def fact(text, quote, **more):
        return {'field': 'a', 'text': text, 'page': 'P1', 'quote': quote, **more}
    draft = {'headline': 'Museen', 'ein Satz': 1, 'items': [{'name': 'Haus', 'links': [{'link': 'P1'}], 'facts': [
        fact('Mit Garten', 'x' * 10), fact('Eintritt 5 €', 'x' * 100), fact('Ausverkauft', 'x' * 1000),
        fact('heute offen', 'x' * 10000, status='contradicted'), fact('Eigene Worte', 'x'), fact('Mit Garten', 'x', page='P9'), {'text': 3}, 'x']}, 'y']}
    sizes = _written_chars(draft, SimpleNamespace(by_id={'P1': page}), ('headline', 'items'))
    assert all(type(value) is int for value in sizes.values()) and sizes['headline'] == 6 and sizes['item_links'] == 15
    assert 'ein Satz' not in sizes
    assert sizes['fact_count'] == 7 and sizes['fact_quotes'] == 11112
    assert (sizes['unique_text_facts'], sizes['unique_text_quotes'], sizes['unique_wordy_text_quotes']) == (3, 10110, 10)
    assert (sizes['repeated_text_facts'], sizes['repeated_text_quotes']) == (1, 1000)
    assert _written_chars({'items': None}, None, ('items',))['fact_count'] == 0


def test_the_words_of_a_mark_stand_once_in_an_answer():
    """Seen on 2026-12-27: one list of museums gave the same words behind six facts."""
    def show(*facts):
        return render_research_items(tuple(ResearchItem(name, f'https://{name.lower()}.test/', (field,), '') for name, field in facts))

    alone = show(('Nord', fact('時間', statement='10時')), ('Ost', fact('時間', '11時')))
    assert f'10時 {UNSURE}' in alone and '‡' not in alone
    several = show(('Nord', fact('時間', statement='10時')), ('Ost', fact('Preis', statement='9 €')), ('West', fact('時間', '11時')))
    assert '10時 ‡' in several and '9 € ‡' in several and '11時 ‡' not in several
    assert several.count(UNSURE[1:-1]) == 1 and several.endswith(f'‡ {UNSURE[1:-1]}')


def test_a_sign_or_note_of_the_page_keeps_its_meaning():
    from nullion.research_presentation import explain_mark_once

    assert explain_mark_once(f'9 € ‡\na {UNSURE}\nb {UNSURE} [n](u)') == f'9 € ‡\na §\nb § [n](u)\n\n§ {UNSURE[1:-1]}'
    # Several in one place are one mark, and alone it keeps its words.
    assert explain_mark_once(f'a {UNSURE} {UNSURE} {UNSURE}\nb') == f'a {UNSURE}\nb'
    assert explain_mark_once(f'a {UNSURE} {UNSURE}\nb {UNSURE}') == f'a ‡\nb ‡\n\n‡ {UNSURE[1:-1]}'
    own = f'‡ § ¶\na {UNSURE}\nb {UNSURE}'
    assert explain_mark_once(own) == own
    holiday = 'Nord: 9 bis 17 (Not confirmed: 元日)\nOst: 9 bis 18 (Not confirmed: 元日)'
    assert explain_mark_once(holiday) == holiday


@pytest.mark.parametrize("name", ["Koffer Aurora", "青い スーツケース"])
@pytest.mark.parametrize("opened, included", [(True, False), (False, False), (False, True)])
@pytest.mark.parametrize("site", ["shop.test", "other.test"])
def test_the_own_page_of_an_item_stands_before_the_page_that_gave_its_price(name, opened, included, site):
    other, own = "https://shop.test/p/2", f"https://{site}/p/1"
    price = ResearchItemField("Preis", "fact", "90 €", source_url=other)
    link = ResearchItemField("Seite", "source_link", own, source_url=own if opened else other, link_authority="item_page",
                             included_in_listing=included)
    item = ResearchItem(name, other, (price, link), "", source_is_supporting=True, listed_url=None if opened else own)
    second = ResearchItem("Koffer Borealis", other, (ResearchItemField("Preis", "fact", "80 €", source_url=other), ResearchItemField(
        "Seite", "source_link", other, source_url=other, link_authority="item_page")), "")
    for items in ((item, second), (item,)):
        text = render_research_items(items)
        assert text.count(f"({own})") == 1 and text.index(f"({own})") < text.index(f"({other})"), text


@pytest.mark.parametrize("name", ["Konzert Aurora", "青い コンサート"])
def test_an_unopened_website_stays_behind_the_page_that_was_read(name):
    read, website = "https://karten.test/e/1", "https://aurora.test/"
    fields = (ResearchItemField("Preis", "fact", "30 €", source_url=read),
              ResearchItemField("Website", "source_link", website, source_url=read, link_authority="publisher", included_in_listing=True))
    items = tuple(ResearchItem(title, read, fields, "", listed_url=website) for title in (name, "Konzert Borealis"))
    for shown in (items, items[:1]):
        text = render_research_items(shown)
        assert text.index(f"({read})") < text.index(f"({website})") if shown is not items else f"({website})" in text, text

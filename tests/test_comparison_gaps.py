"""A comparison keeps a product whose page writes ® or ™, and names what is missing."""
from dataclasses import replace

import pytest

from nullion.evidence_alignment import requested_names, title_key, title_span
from nullion.request_outcomes import _research_presentations_by_subject
from nullion.research_item_review import subjects_without_items, with_open_details
from nullion.research_presentation import ResearchItem, render_research_items
from tests.test_page_answer import answer, item, page, plan, read

SIZE = {'id': 'size', 'kind': 'fact', 'label': 'Größe', 'required': True}
WEIGHT = {'id': 'weight', 'kind': 'fact', 'label': '重さ', 'required': True}
SUBJECTS = [{'name': 'Kochtopf Duo Mini', 'evidence_name': 'Duo Mini'}, {'name': 'Ninja Foodi 5 L', 'evidence_name': 'Ninja Foodi'}]


def compared(items, *pages, fields=(SIZE, WEIGHT)):
    outcomes = plan(*fields, requested_subjects=SUBJECTS, minimum=2)
    outcomes['list']['itemized'].pop('allow_alternative_items')
    found = answer(outcomes, items, read(*pages))
    shown = [with_open_details(row, outcomes['list']['itemized']) for row in found]
    return shown, render_research_items(tuple(_research_presentations_by_subject(shown).values()), headline='',
                                        missing_subjects=subjects_without_items(outcomes, shown))


@pytest.mark.parametrize('written', ['Kochtopf® Duo™ Mini 3QT', 'Kochtopf Duo ℠Mini', 'KOCHTOPF DUO™ MINI'])
def test_a_mark_beside_a_name_is_not_part_of_it(written):
    assert requested_names(SUBJECTS, written) == ['Kochtopf Duo Mini']
    text = f'Neu: {written} – 20 cm'
    start, end = title_span('Duo Mini', text)
    assert title_key(text[start:end]) == 'duo mini'


@pytest.mark.parametrize('written', ['Kochtopf® Duo™ Plus', 'Duo™ 6QT', 'Duo™ Minis', 'Duo™ Plus Mini', 'DuoTM Mini'])
def test_another_model_stays_another_one(written):
    assert requested_names(SUBJECTS, written) == []


def test_both_products_are_shown_and_a_missing_detail_stands_in_its_block():
    found, text = compared([
        item('Kochtopf® Duo™ Mini 3QT', ('size', '20 cm', 'P1', '20 cm')),
        item('Ninja® Foodi®', ('size', '35 cm', 'P2', '35 cm'), ('weight', '9 kg', 'P2', '9 kg'))],
        page('Kochtopf® Duo™ Mini 3QT\n20 cm', url='https://topf.example/mini', title='Kochtopf® Duo™ Mini 3QT'),
        page('Ninja® Foodi® 5 L\n35 cm\n9 kg', url='https://ninja.example/foodi', title='Ninja® Foodi® 5 L'))
    assert [row.requested_subject for row in found] == [row['name'] for row in SUBJECTS]
    first, second = text.split('**Ninja Foodi 5 L**')
    assert '20 cm' in first and '**Not confirmed:** 重さ' in first
    assert '35 cm' in second and '9 kg' in second and 'Not confirmed' not in second


def test_a_product_without_any_proof_is_named_with_what_is_open():
    found, text = compared([item('Ninja Foodi 5 L', ('size', '35 cm', 'P1', '35 cm'), ('weight', '9 kg', 'P1', '9 kg'))],
        page('Ninja Foodi 5 L\n35 cm\n9 kg', title='Ninja Foodi 5 L'))
    assert len(found) == 1
    assert '**Not confirmed:** Größe · 重さ' in text.split('**Kochtopf Duo Mini**')[1]
    assert text.count('Not confirmed') == 1


def test_nothing_is_added_when_no_product_was_found_or_the_list_is_open():
    assert compared([], page('leer'))[1] == ''
    outcomes = plan(SIZE, WEIGHT)
    found, = answer(outcomes, [item('Topf', ('size', '20 cm', 'P1', '20 cm'))], read(page('Topf\n20 cm', title='Topf')))
    assert with_open_details(found, outcomes['list']['itemized']) is found
    assert subjects_without_items(outcomes, [found]) == ()


@pytest.mark.parametrize('open_list', [True, False])
@pytest.mark.parametrize('known', [0, 1, 2])
def test_a_list_says_how_many_items_lack_a_requested_detail(open_list, known):
    # A plan for a number of items does not always say that others may take their place.
    from nullion.research_item_review import reviewed_gaps

    outcomes = plan(SIZE, WEIGHT, minimum=2)
    if not open_list:
        outcomes['list']['itemized'].pop('allow_alternative_items')
    names = ['Topf Rot', 'Topf Blau']
    found = answer(outcomes, [item(name, ('size', '20 cm', f'P{n}', '20 cm'), *([('weight', '9 kg', f'P{n}', '9 kg')] if n <= known else []))
                              for n, name in enumerate(names, 1)],
                   read(*(page(f'{name}\n20 cm\n9 kg', url=f'https://topf.example/{n}', title=name) for n, name in enumerate(names, 1))))
    _, details, partial = reviewed_gaps(found)
    assert (details, partial) == ((('重さ',), ()) if not known else ((), (('重さ', 1, 2),) if known == 1 else ()))


def test_an_item_that_was_only_named_says_so_and_its_link_is_called_what_it_is():
    from nullion.research_item_review import reviewed_gaps

    shop, own = 'https://topf.example/alle', 'https://topf.example/blau'
    outcomes = plan(SIZE, WEIGHT)
    found = answer(outcomes, [item('Topf Rot', links=[{'link': 'P1'}]),
                              item('Topf Blau', ('size', '20 cm', 'P2', '20 cm'), ('weight', '9 kg', 'P2', '9 kg'))],
                   read(page('Topf Rot\nTopf Blau', url=shop, title='Alle 鍋 im Laden'),
                        page('Topf Blau\n20 cm\n9 kg', url=own, title='Topf Blau')))
    # Whether a bare name is shown at all is decided elsewhere. If it is, nothing about it is left unsaid.
    shown = [replace(row, unverified_discovery_lead=False) for row in found]
    links, details, partial = reviewed_gaps(shown)
    assert (links, details, partial) == ((), (), (('Größe', 1, 2), ('重さ', 1, 2)))
    text = render_research_items(tuple(row.presentation for row in shown), partial_gaps=partial,
                                 page_titles={shop: 'Alle 鍋 im Laden', own: 'Topf Blau'})
    assert f'[Alle 鍋 im Laden · topf.example]({shop})' in text and f'[topf.example]({own})' in text
    assert 'Größe (missing for Topf Rot)' in text and '重さ (missing for Topf Rot)' in text


@pytest.mark.parametrize('general', [True, False])
@pytest.mark.parametrize('written', [0, 1, 2])
def test_a_general_judgment_is_named_as_open_only_when_no_item_has_it(written, general):
    from nullion.research_item_review import reviewed_gaps

    why = {'id': 'why', 'kind': 'fact', 'label': 'イベント', 'required': True, 'presentation': 'synthesis'}
    names = ['Topf Rot', 'Topf Blau']
    found = answer(plan(*((why, SIZE) if general else (SIZE, why))), [item(name, ('size', '20 cm', f'P{n}', '20 cm'), *([('why', 'Leicht', f'P{n}', 'Leicht')] if n <= written else []))
                                     for n, name in enumerate(names, 1)],
                   read(*(page(f'{name}\n20 cm\nLeicht', url=f'https://topf.example/{n}', title=name) for n, name in enumerate(names, 1))))
    # What the user named, such as a place without steps, is a judgment too, but never the first field.
    assert len(found) == 2 and reviewed_gaps(found) == (
        (), () if written else ('イベント',), (('イベント', 1, 2),) if written == 1 and not general else ())


def test_a_quote_without_the_mark_is_still_cited_in_the_pages_own_words():
    from nullion.item_values import _Text

    text = _Text('Der Duo™ Mini® wiegt 3 kg')
    (span,) = text.finds('duo mini wiegt')
    start, end = text.span(*span)
    assert text.raw[start:end] == 'Duo™ Mini® wiegt'


@pytest.mark.parametrize('written,name', [('Windows®11', 'Windows 11'), ('Kindle®Paperwhite', 'Kindle Paperwhite'),
                                          ('Duo™Mini', 'Duo Mini'), ('Duo™®Mini', 'Duo Mini'), ('東京™店', '東京 店')])
def test_a_mark_between_two_words_keeps_them_apart(written, name):
    from nullion.item_values import _Text, plain

    assert title_key(written) == title_key(name) and plain(written) == plain(name)
    start, end = title_span(name.split()[0], written)
    assert written[start:end] == name.split()[0]
    text = _Text(f'Neu: {written}!')
    for spans in (text.finds(name), text.finds_name(name)):
        assert [text.raw[slice(*text.span(*span))] for span in spans] == [written]


def test_marks_never_join_numbers():
    from nullion.item_values import _Text

    assert _Text('5®10').finds('510') == [] and title_span('510', '5®10') is None


def test_a_page_and_a_quote_are_read_the_same_way_wherever_marks_stand():
    import random

    from nullion.item_values import _Text, plain

    pick = random.Random(7)
    for _ in range(3000):
        raw = ''.join(pick.choice(['®', '™', '℠', 'a', 'B', '7', ' ', '-', '店', 'é', '\u200b', '[Highlight start]', '[Highlight end]'])
                      for _ in range(pick.randint(1, 9)))
        assert _Text(raw).plain.strip() == plain(raw), repr(raw)


def test_a_missing_product_is_named_when_every_detail_was_optional():
    optional = [{**field, 'required': False} for field in (SIZE, WEIGHT)]
    _, text = compared([item('Ninja Foodi 5 L', ('size', '35 cm', 'P1', '35 cm'))], page('Ninja Foodi 5 L\n35 cm', title='Ninja Foodi 5 L'), fields=optional)
    assert '**Not confirmed:** Größe · 重さ' in text.split('**Kochtopf Duo Mini**')[1]


def test_a_detail_with_a_note_of_its_own_is_not_named_twice():
    from dataclasses import replace
    from nullion.research_presentation import ResearchItem, ResearchItemField

    fields = (ResearchItemField(label='Größe', kind='fact', value='20 cm'), ResearchItemField(label='重さ', kind='fact', value=None))
    row = ResearchItem('Topf', 'https://topf.example/', fields, '', open_details=('重さ',))
    noted = replace(row, fields=(fields[0], replace(fields[1], refused=True)))
    assert render_research_items((row,)).count('重さ') == render_research_items((noted,)).count('重さ') == 1


@pytest.mark.parametrize('entry, named', [
    ({'name': 'Kessel Ost'}, True), ({'name': 'Kessel Ost', 'facts': [], 'links': []}, True),
    # Its facts were refused, or it is shown already.
    ({'name': 'Kessel Ost', 'facts': [{'field': 'size'}]}, False), ({'name': 'Kessel Ost', 'links': [{'link': 'P1'}]}, False),
    ({'name': 'Topf Nord Klassik'}, False), ({'retained_item': 1}, False), ({'name': 'Kessel Ost', 'outcome': 'andere'}, False)])
def test_an_entry_handed_in_with_its_name_alone_is_named_with_what_is_open(entry, named):
    outcomes = plan(SIZE, WEIGHT)
    outcomes['list']['itemized'].pop('allow_alternative_items')
    found = answer(outcomes, [item('Topf Nord', ('size', '20 cm', 'P1', '20 cm'))], read(page('Topf Nord\n20 cm', title='Topf Nord')))
    assert subjects_without_items(outcomes, found, [{'outcome': 'list', **entry}]) == (
        (('Kessel Ost', ('Größe', '重さ')),) if named else ())
    # Where the writer picks by itself, an entry without anything is no pick.
    assert subjects_without_items(plan(SIZE, WEIGHT), found, [{'outcome': 'list', **entry}]) == ()


@pytest.mark.parametrize('written', [0, 1, 2])
def test_a_judgment_is_named_as_open_only_when_no_item_has_it(written):
    from nullion.research_item_review import reviewed_gaps

    why = {'id': 'why', 'kind': 'fact', 'label': 'イベント', 'required': True, 'presentation': 'synthesis'}
    names = ['Topf Rot', 'Topf Blau']
    found = answer(plan(why, SIZE), [item(name, ('size', '20 cm', f'P{n}', '20 cm'), *([('why', 'Leicht', f'P{n}', 'Leicht')] if n <= written else []))
                                     for n, name in enumerate(names, 1)],
                   read(*(page(f'{name}\n20 cm\nLeicht', url=f'https://topf.example/{n}', title=name) for n, name in enumerate(names, 1))))
    assert len(found) == 2 and reviewed_gaps(found) == ((), () if written else ('イベント',), ())


@pytest.mark.parametrize('title, linked', [('Musée Lumora – site officiel', True), ('Lumora & Brimworth', False), ('Autre musée', False)])
def test_a_page_with_the_short_name_of_what_the_user_named_is_its_page(title, linked):
    subjects = [{'name': 'the Lumora', 'evidence_name': 'Lumora'}, {'name': 'the Brimworth', 'evidence_name': 'Brimworth'}]
    site = {'id': 'site', 'kind': 'source_link', 'label': 'Site', 'required': True}
    outcomes = plan(SIZE, site, requested_subjects=subjects, minimum=2)
    outcomes['list']['itemized'].pop('allow_alternative_items')
    entries = [item('Musée Lumora', ('size', '20 cm', 'P1', '20 cm'), links=[{'link': 'P1', 'field': 'site'}]), item('Brimworth')]
    found, = answer(outcomes, entries, read(page('Lumora\n20 cm', url='https://page.example/', title=title)))
    assert (found.presentation.fields[1].value == 'https://page.example/') is linked
    # The other one was handed in with its short name. It is named once.
    assert subjects_without_items(outcomes, [found], [{'outcome': 'list', **entries[1]}]) == (('the Brimworth', ('Größe', 'Site')),)


@pytest.mark.parametrize('name, site, titled', [('Haus Nord', 'https://www.haus-nord.test/', False), ('Haus Süd', 'https://haussüd.test/', False),
                                                ('Haus Nord', 'https://liste.test/', True), ('Park', 'https://parking.test/', True),
                                                ('Park', 'https://park.test/', False)])
def test_a_website_called_like_the_item_needs_no_title_in_its_link(name, site, titled):
    items = tuple(ResearchItem(title, url, (), '') for title, url in ((name, site), ('Turm', 'https://turm.test/')))
    shown = render_research_items(items, page_titles={site: 'Zimmer mit Blick'})
    assert ('Zimmer mit Blick' in shown) is titled

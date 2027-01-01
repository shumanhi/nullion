"""A value that a page does not settle keeps its mark, also after another try, and no judgment is surer than it."""
from dataclasses import dataclass, field, replace
from types import SimpleNamespace as Row

import pytest

from nullion.research_item_review import with_marked_judgment, with_values_before
from nullion.research_presentation import RESEARCH_LABELS, ResearchItem, ResearchItemField, render_research_items

@dataclass(frozen=True)
class Entry:
    presentation: ResearchItem
    review: object = field(default_factory=lambda: Row(plan={'fields': [{}]}))


MARK = RESEARCH_LABELS['unsure']


@pytest.mark.parametrize('label, said, marked', [
    ('Total for one night', 'Lowest verified total of these', True), ('Gesamtpreis', 'Günstigster Gesamtpreis der Auswahl', True),
    ('合計料金', '一番安い合計料金', True), ('Total for one night', 'Closest to the market', False)])
def test_a_judgment_about_a_marked_detail_is_marked(label, said, marked):
    price = ResearchItemField(label, 'fact', None, statement='$135', source_url='https://a.test/1')
    fields = (ResearchItemField('Pick', 'fact', said, statement=said, source_url='https://a.test/1'), price)
    plan = {'fields': [{'presentation': 'synthesis'}, {}]}
    item = Entry(ResearchItem('Haus', 'https://a.test/1', fields, ''))
    shown = render_research_items([with_marked_judgment(item, plan).presentation])
    assert (f'{said} ‡' in shown) is marked
    settled = Entry(ResearchItem('Haus', 'https://a.test/1', (fields[0], ResearchItemField(label, 'fact', '$135', source_url='https://a.test/1')), ''))
    assert with_marked_judgment(settled, plan) is settled


@pytest.mark.parametrize('label', ['Gesamtpreis', 'Preis mit Steuern'])
def test_a_value_that_stays_open_is_kept_with_its_mark(label):
    picked = {'open_details': {'北館': 'https://a.test/2'}, 'marked': {'北館': {'Gesamtpreis': '135 €'}}}
    item = Entry(ResearchItem('北館', 'https://a.test/2', (ResearchItemField(label, 'fact', None),), ''))
    shown = render_research_items([with_values_before([item], picked)[0].presentation])
    assert '135 €' in shown and MARK in shown
    for other in (ResearchItem('南館', 'https://a.test/2', (ResearchItemField(label, 'fact', None),), ''),
                  ResearchItem('北館', 'https://a.test/2', (ResearchItemField(label, 'fact', '140 €', source_url='https://a.test/2'),), '')):
        assert '135 €' not in render_research_items([with_values_before([Entry(other)], picked)[0].presentation])
    assert with_values_before([item], None) == [item] and with_values_before([item, item], picked) == [item, item]
    named = Entry(replace(item.presentation, fields=(ResearchItemField('Name', 'fact', '北館'), *item.presentation.fields)),
                  Row(plan={'fields': [{'presentation': 'item_identity'}, {}]}))
    assert '135 €' in render_research_items([with_values_before([named], picked)[0].presentation])


def test_a_judgment_about_a_proven_detail_stays_without_a_mark():
    fields = (ResearchItemField('Pick', 'fact', 'x', statement='Lowest total price of all'), ResearchItemField('Total price', 'fact', '$150'),
              ResearchItemField('Price per night', 'fact', None, statement='$135'))
    item = Entry(ResearchItem('Haus', 'https://a.test/1', fields, ''))
    assert with_marked_judgment(item, {'fields': [{'presentation': 'synthesis'}, {}, {}]}) is item

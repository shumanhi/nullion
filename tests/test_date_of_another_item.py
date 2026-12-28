"""An entry of a list keeps its own date and never gets the one of the entry beside it."""
import pytest

from tests.test_page_answer import answer, item, page, plan, read, shown, when

WEEKEND = when('2027-01-02', '2027-01-03', match='opening_hours')
OWN = 'Saturday, Jan. 2, 2027'


@pytest.mark.parametrize('title, beside, expected', [
    ('Familienkalender', 'Sunday, Jan. 3: Bastelstunde im Palmenhaus', OWN),
    # A page about the item itself can close it on the other day.
    ('Museum Nord', 'Closed January 3', f'{OWN} · Closed January 3')])
def test_only_a_page_about_the_item_adds_another_day(title, beside, expected):
    text = f'Museum Nord\n{OWN}\n{beside}'
    found, = answer(plan(WEEKEND), [item('Museum Nord', ('day', OWN, 'P1', f'Museum Nord\n{OWN}'))], read(page(text, title=title)))
    assert shown(found, 'Datum') == expected


def test_an_entry_without_a_date_of_its_own_still_gets_the_notice():
    text = 'Museum Nord\nOpen Tue-Sun 10-18\nClosed January 3'
    found, = answer(plan(WEEKEND), [item('Museum Nord', ('day', '10-18', 'P1', 'Open Tue-Sun 10-18'))], read(page(text, title='Museen')))
    assert shown(found, 'Datum') == '10-18 · Closed January 3'

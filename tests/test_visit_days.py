"""When something is on: runs of days, lists of days and weekly schedules, however the plan describes the period."""
import pytest

from nullion.page_answer import _shown_days
from tests.test_page_answer import answer, item, page, plan, read, when

NAME, DAY = 'Lumen Garden', '2026-12-27'
PLANS = [{}, {'match': 'overlap'}, {'match': 'schedule'}]


def told(text, quote, said, match, *dates, **fact):
    """The confirmed text of the detail, or None. Words that the page does not prove for that day are in [marks]."""
    row = item(NAME, ('day', said, 'P1', quote, *dates))
    row['facts'][0].update(fact)
    found = answer(plan({**when(DAY, DAY, **match), 'event': 'schedule'}), [row], read(page(f'{NAME}\n{text}')))
    fields = [field for one in found for field in one.presentation.fields if field.label == 'Datum' and field.confirmed]
    note = fields[0].schedule_note if fields else None
    return ' '.join(filter(None, (fields[0].value, f'[{note}]' if fields and fields[0].note_unsure else note))) if fields else None


@pytest.mark.parametrize('line, days', [
    ('December 5, 11, 12 & 27', {5, 11, 12, 27}), ('5, 11, 27 Dezember 2026', {5, 11, 27}), ('Dec 26 + 27', {26, 27}),
    # Hours, a year and numbers that go down are no days.
    ('Dec 27, 5, 7 pm', {27}), ('Dec 27 & 7 pm', {27}), ('Dec 27, 10, 11, 12:30', {27}), ('December 27, 2026', {27}),
    ('Dec 27, 3, 9', {27}), ('Rooms 5, 11, 27', set()),
])
def test_a_list_of_days_names_each_of_them(line, days):
    assert {number for _, _, number, _ in _shown_days(line)} == days


@pytest.mark.parametrize('match', PLANS)
def test_a_run_of_days_confirms_a_day_inside_it(match):
    line = '9 am–8 pm (December 26-30)'
    assert told(line, line, '9 am–8 pm', match, '2026-12-26', '2026-12-30')


@pytest.mark.parametrize('match', PLANS[:2])
def test_only_a_written_run_takes_in_a_day_that_the_page_does_not_write(match):
    assert told('9 am–8 pm (December 26-30)', '9 am–8 pm (December 26-30)', '9 am–8 pm', match, DAY)
    for line in ('9 am–8 pm (December 25, 26, 28, 29)', '9 am–8 pm (December 26 / December 30)', '9 am–8 pm (December 28-30)'):
        assert told(line, line, '9 am–8 pm', match, DAY) is None


@pytest.mark.parametrize('match', PLANS[:2])
def test_a_run_in_the_row_of_another_item_is_not_this_ones(match):
    other, own = 'Other Hall December 26-30', f'{NAME} December 1-10, 9 am'
    rows = [item(NAME, ('day', 'December 26-30', 'P1', other, DAY)), item('Other Hall', ('day', 'December 26-30', 'P1', other, DAY))]
    found = answer(plan({**when(DAY, DAY, **match), 'event': 'schedule'}), rows, read(page(f'{other}\n{own}')))
    dated = {one.presentation.title for one in found for field in one.presentation.fields if field.label == 'Datum' and field.confirmed}
    assert dated == {'Other Hall'}


def test_a_run_is_shown_with_both_ends_beside_its_hours():
    from datetime import date
    from nullion.research_presentation import ResearchItemField, _reading_policy, _schedule_text

    field = ResearchItemField('Datum', 'fact', '2026-12-26 – 2026-12-30', source_day=date(2026, 12, 30), listed_interval=True, schedule_note='9–20')
    text = _schedule_text(field, _reading_policy(None), {'no_clock': ''})
    assert 'Dec 26' in text and 'Dec 30' in text and '9–20' in text


@pytest.mark.parametrize('match', PLANS)
def test_a_weekly_schedule_counts_in_every_plan(match):
    text = 'Season rides\nevery Sunday from 10am to 5pm'
    assert told(text, 'every Sunday from 10am to 5pm', '10 am–5 pm', match, heading='Season rides')
    # The heading has to stand on the page, and no line may treat the day apart.
    assert told(text, 'every Sunday from 10am to 5pm', '10 am–5 pm', match, heading='Winter rides') is None
    for closed in ('December 27: closed', 'December 20-27: no rides', 'No rides December 20-27.'):
        assert told(f'{text}\n{closed}', 'every Sunday from 10am to 5pm', '10 am–5 pm', match, heading='Season rides') is None, closed


@pytest.mark.parametrize('days, between, kept', [
    ('December 5, 11, 27', '', True), ('December 5, 11, 27', 'November 27, 28, & 29\n', True),
    # Other words in between, or a single day, leave open whose hours these are.
    ('December 5, 11, 27', 'Members only\n', False), ('December 27', '', False), ('December 27', 'December 26\n', False),
])
def test_hours_above_a_list_of_days_belong_to_each_of_them(days, between, kept):
    text = f'5–8 pm\n{between}{days}\n'
    for below, right in (('Come early', kept), ('9 pm', False)):
        # The quote is checked where its longest part stands, here at the days.
        said = told(text + below, f'5–8 pm ... {days}', '5–8 pm', {'match': 'overlap'}, DAY)
        assert said.startswith(DAY) and ('5–8' in said.partition('[')[0]) is right
        # The quote leaves out the words between hours and day, so such hours are only named as not confirmed.
        assert right or said.endswith('[None]') and '5' not in said.partition('[')[2]


@pytest.mark.parametrize('dated, between, kept', [
    # The quote is checked where its longest part stands, so each day here is at least as long as the time.
    # A calendar badge writes the month above the day, and some repeat the whole date.
    ('Sunday, December 27, 2026', 'DEC\n27\n\nSunday, December 27, 2026', True), ('Sonntag, 27. Dezember 2026', '27\nDEZ', True),
    ('December 27, 2026', 'SUN\nDEC\n27', True), ('December 27, 2026', 'DEC 27', True),
    # The badge of another day, and any words of their own, still end the item.
    ('December 27, 2026', 'DEC\n28', False), ('27. Dezember', '28\nDEZ', False), ('December 27, 2026', 'Winter Choir\nDec 27', False),
    ('December 27, 2026', 'DEC\n27\n\nWinter Choir', False), ('27. Dezember', '27\nDEZ\n\nWinterchor', False), ('December 27, 2026', 'Winter Choir', False),
])
def test_a_date_badge_between_a_day_and_its_time_is_no_other_item(dated, between, kept):
    said = told(f'{dated}\n\n{between}\n\n8 PM - 10 PM\n\nMain hall', f'{dated} ... 8 PM - 10 PM', '8–10 pm', {'match': 'schedule'}, f'{DAY}T20:00')
    assert (said.startswith(f'{DAY} 20:00') and '[' not in said) is kept
    assert kept or '20:00' not in said


@pytest.mark.parametrize('dated, word', [('Sunday, December 27, 2026', 'Tomorrow'), ('Sonntag, 27. Dezember 2026', 'Morgen'),
    ('December 27, 2026', '明日'), ('December 27, 2026', '내일')])
@pytest.mark.parametrize('read_at, kept', [
    # Read late on December 26 in New York, when it was already the 27th in UTC.
    ('2026-12-27T04:30+00:00', True), ('2026-12-27T15:00+00:00', False), (None, False)])
def test_tomorrow_beside_a_day_is_counted_from_when_the_page_was_read(dated, word, read_at, kept):
    from datetime import datetime

    extra = {'captured_at': datetime.fromisoformat(read_at).timestamp()} if read_at else {}
    row = item(NAME, ('day', '8–10 pm', 'P1', f'{dated} ... 8 PM - 10 PM', f'{DAY}T20:00'))
    found = answer(plan({**when(DAY, DAY, match='schedule'), 'event': 'schedule'}), [row],
                   read(page(f'{NAME}\n{dated}\n\n{word}\n\n8 PM - 10 PM\n\nMain hall', **extra)))
    said = [field.value for one in found for field in one.presentation.fields if field.label == 'Datum' and field.confirmed]
    assert (said == [f'{DAY} 20:00']) is kept, said


def test_an_unproven_time_beside_its_day_gets_a_mark_and_any_other_is_named_as_open():
    from datetime import date
    from nullion.page_answer import _times_beside_the_day
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    day = date(2026, 12, 27)
    assert _times_beside_the_day('December 27, 5 pm ... Hall 2', day) and _times_beside_the_day('5 pm to 8 pm', day)
    assert not _times_beside_the_day('5–8 pm ... December 27', day) and not _times_beside_the_day('Dec 26, 5 pm … Dec 27', day)

    def shown(**more):
        field = ResearchItemField('Datum', 'fact', more.pop('value', '2026-12-27'), source_day=day, occurrence='2026-12-27', day_only=True,
                                  note_unsure=True, **more)
        return render_research_items((ResearchItem(NAME, 'https://a.test/', (field,), ''),))

    assert 'Dec 27 · 5 pm (I couldn’t confirm this on the page)' in shown(schedule_note='5 pm', note_has_time=False)
    assert 'Dec 27 · Times not confirmed' in shown() and 'Start time' not in shown()

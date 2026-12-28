"""A captured record owns its clocks together, irrespective of the requested window."""

from datetime import date, datetime, time, timedelta, timezone

from hypothesis import example, given, settings, strategies as st

from nullion.research_dates import (
    listing_schedule, listing_schedules, listing_start, schedule_start, schedule_starts,
)


def test_captured_movie_schedule_needs_a_verified_calendar_context():
    # Film at Lincoln Center detail under SHOWTIMES. Another heading starts
    # a different set, even though its clocks happen to repeat.
    quote = 'Thu, Dec 17\n\n12:15 PM\n4:00 PM\n7:45 PM'
    day = date(2026, 12, 17)
    assert schedule_starts(quote) == ()
    assert schedule_starts(quote, calendar_day=day) == (
        datetime(2026, 12, 17, 12, 15), datetime(2026, 12, 17, 16), datetime(2026, 12, 17, 19, 45))
    assert schedule_starts(quote + '\n\nFri, Dec 18\n\n12:15 PM', calendar_day=day) == ()
    assert schedule_starts('TOMORROW\n1:00pm\n2:00pm\n2:05pm', calendar_day=day) == ()
    assert schedule_starts('1:00pm\n2:00pm', calendar_day=day) == ()


@settings(max_examples=16, deadline=None)
@given(st.sampled_from(('Tonight', 'Hoy', '今夜', 'Heute')), st.sampled_from((
    'Wednesday, December 16, 2026', 'miércoles, 16 de diciembre de 2026', '16 décembre 2026')),
    st.booleans())
def test_labeled_clock_binds_only_to_the_captured_full_date(label, heading, reverse):
    # The two Gathry records show a labeled clock, blank line, then date.
    clock = f'{label} · 9:00 PM'
    passage = '\n\n'.join((heading, clock) if reverse else (clock, heading))
    stamp = datetime(2026, 12, 16, 21)
    assert schedule_starts(passage) == (stamp,)
    assert schedule_start(passage) == stamp
    assert schedule_starts(passage, calendar_day=date(2026, 12, 17)) == ()
    assert schedule_starts(f'{clock}\n別の催し\n{heading}') == ()


@settings(max_examples=28, deadline=None)
@given(st.dates(min_value=date(2020, 1, 1), max_value=date(2035, 12, 31)),
       st.lists(st.integers(0, 1439), min_size=1, max_size=8), st.sampled_from(('\n', '\t', '\n\n')),
       st.booleans())
def test_explicit_and_owned_schedules_agree_without_borrowing_neighbor_clocks(day, minutes, sep, shared):
    clocks = [time(*divmod(n, 60)) for n in minutes]
    values = sep.join(t.strftime('%H:%M') for t in [*clocks, clocks[0]])
    expected = tuple(datetime.combine(day, clock) for clock in sorted(set(clocks)))
    passage = f'{day}{sep}{values}'
    assert schedule_starts(passage) == expected
    assert schedule_start(passage) == (expected[0] if len(expected) == 1 else None)

    title = '上映会'
    before = f'{day}\n' if shared else ''
    card = f'{title}\n{values if shared else passage}'
    after = f'\n{title}\n{day + timedelta(days=1)}\n09:00'
    body = before + card + after
    span = len(before), len(before + card)
    actual = listing_schedules(body, title, span)
    assert tuple(datetime.combine(d, listing_start(t)) for d, t in actual) == expected
    assert listing_schedule(body, title, span) == (actual[0] if len(expected) == 1 else None)
    assert listing_schedules(body, title) == ()
    conflicting = f'{passage}\n{day + timedelta(days=1)}\n09:00'
    multi_day = f'{title}\n{conflicting}'
    assert listing_schedules(multi_day, title, (0, len(multi_day))) == ()
    assert schedule_starts(conflicting) == ()


@given(st.sampled_from(('Fri, Dec 18', '18 décembre', '18 de diciembre', 'Friday')), st.booleans())
@settings(deadline=None)
def test_another_calendar_heading_ends_the_group(other, shared):
    day = '2026-12-17\n'
    card = '上映会\n' + ('' if shared else day) + f'12:15\n{other}\n19:45'
    prefix = day if shared else ''
    assert not listing_schedules(prefix + card, '上映会', (len(prefix), len(prefix + card)))


@given(st.booleans(), st.booleans(), st.integers(1, 2), st.booleans())
def test_schedule_subset_keeps_complete_record(reverse, offset, count, ambiguous):
    from nullion.request_outcomes import _merge_local_schedule_rows
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from tests.research_review_fixtures import prior_review

    stamps = ('2026-11-01T00:15', '2026-11-01T01:15', '2026-11-01T01:45')
    url = 'https://example.org/a'
    plan = {'fields': [{'id': 'd', 'label': '時間', 'kind': 'fact', 'required': True}]}

    def row(times):
        fields = (ResearchItemField('時間', 'fact', ', '.join(times), occurrence=times[0],
                                    additional_starts=times[1:]),)
        key = ('x', url, times)
        return key, _VerifiedResearchItem(ResearchItem('北館', url, fields, ''), 'x', {}, prior_review(False), key)

    subset = stamps[-count:]
    data = [row(stamps), row(tuple(t + ('-05:00' if offset else '') for t in subset))]
    if ambiguous and offset:
        data.append(row(tuple(t + '-04:00' for t in subset)))
    rows = dict(reversed(data) if reverse else data)
    _merge_local_schedule_rows(rows, {'x': {'itemized': plan}})
    assert len(rows) == (3 if ambiguous and offset else 1)
    assert rows[data[0][0]].presentation.starts == stamps


@given(st.booleans(), st.booleans())
def test_distinct_schedule_fields_match_in_order_only(reverse, repeated):
    from nullion.request_outcomes import _merge_local_schedule_rows
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from tests.research_review_fixtures import prior_review

    stamps = ('2026-12-17T12:15', '2026-12-17T12:15' if repeated else '2026-12-17T19:45')
    url = 'https://example.org/b'
    plan = {'fields': [{'id': label, 'label': label, 'kind': 'fact', 'required': True} for label in '甲乙']}
    rows = {}
    for times in (stamps, tuple(t + '-05:00' for t in (stamps[::-1] if reverse else stamps))):
        fields = tuple(ResearchItemField(label, 'fact', t, occurrence=t) for label, t in zip('甲乙', times))
        key = ('x', url, times)
        rows[key] = _VerifiedResearchItem(ResearchItem('北館', url, fields, ''), 'x', {}, prior_review(False), key)
    _merge_local_schedule_rows(rows, {'x': {'itemized': plan}})
    assert len(rows) == (2 if reverse and not repeated else 1)


@settings(max_examples=32, deadline=None)
@given(st.integers(0, 23), st.sampled_from(['', '-05:00', '+05:30']), st.sampled_from(['12h', '24h']))
def test_local_schedule_display_keeps_venue_clock_and_offset(hour, offset, mode):
    from nullion.research_presentation import RESEARCH_LABELS, ResearchItemField, _schedule_text
    from nullion.preferences import format_calendar_date

    stamp = f'2026-12-17T{hour:02d}:05{offset}'
    field = ResearchItemField('開演', 'fact', stamp.replace('T', ' '), occurrence=stamp)
    clock = f'{hour:02d}:05' if mode == '24h' else f'{hour % 12 or 12}:05 {"AM" if hour < 12 else "PM"}'
    assert _schedule_text(field, {'day': lambda day: format_calendar_date(day, 'DD/MM/YYYY'), 'time_format': mode}, RESEARCH_LABELS) == (
        f'17/12/2026, {clock}' + (f' UTC{offset}' if offset else ''))


@given(st.booleans(), st.booleans())
def test_repeated_source_details_preserve_scope_and_status(partial, distinct):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    def item(name, fragment):
        url = 'https://example.org/' + (name if distinct else '')
        field = ResearchItemField('時期', 'fact', None if fragment else '2026', source_url=url, statement='同一の記述',
                                  statement_ref=name if distinct else 'E1')
        return ResearchItem(name, url, (field,), '', unconfirmed_eligibility=('時期',))

    visible = render_research_items((item('月', partial), item('日', partial), item('山', not partial)))
    assert visible.count('同一の記述') == 3
    assert all(name in visible for name in ('月', '日', '山'))


@settings(deadline=2000)
@given(st.sampled_from(['TOMORROW, DECEMBER 18, 2026', 'mañana, 18 diciembre 2026']),
       st.integers(min_value=1, max_value=11), st.sampled_from([' ', '\n', '\t']))
def test_decorated_schedule_day_uses_only_absolute_date(day, hour, separator):
    assert schedule_starts(f'{day}{separator}{hour}:45 AM') == (datetime(2026, 12, 18, hour, 45),)


@settings(deadline=2000)
@given(st.sampled_from(['TOMORROW', 'mañana', 'Cancelled, December 18, 2026',
                        'TOMORROW, December 18', 'TOMORROW, 03/04/2026']))
def test_schedule_labels_cannot_create_dates_or_strip_qualifiers(day):
    assert not schedule_starts(day + '\n8:45 AM')


@settings(deadline=None)
@given(st.permutations(('20:00', '8:00 PM', '18:30')), st.booleans())
def test_clock_first_listing_groups_distinct_owned_starts(values, bounded):
    title = '劇場'
    body = '\n'.join(('2026-12-17', *values, title))
    first = body.index(values[1]) if bounded else 0
    results = listing_schedules(body, title, previous_end=first)
    assert [listing_start(value) for _, value in results] == sorted(set(map(listing_start, values[int(bounded):])))
    assert all(day == date(2026,12,17) for day, _ in results)


@settings(deadline=None, max_examples=32)
@given(st.sampled_from(["€", "$", "₹", "¥", "₱"]), st.integers(1, 2100), st.booleans())
@example("€", 35, False)
def test_currency_is_neither_a_date_nor_a_calendar_boundary(symbol, amount, trailing):
    from nullion.evidence_alignment import currency_amount

    price = f"{amount} {symbol}" if trailing else f"{symbol}{amount}"
    title = "展示"
    assert currency_amount(price) and not currency_amount("Dec 17")
    for stamp in ("", "2026-12-16", "2026-12-16\n2026-12-17"):
        body = f"{title}\n{stamp}\n19:30\n{price}"
        actual = listing_schedules(body, title, (0, len(body)))
        assert actual == (((date(2026, 12, 16), "19:30"),) if stamp == "2026-12-16" else ())

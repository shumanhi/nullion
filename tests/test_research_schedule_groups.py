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


@given(st.booleans(), st.sampled_from(['Thu, Dec 17', 'Thursday, December 17', '17 décembre']))
@settings(deadline=None)
def test_prose_schedule_requires_same_page_calendar_or_preserves_only_excerpt(sibling, heading):
    from nullion.request_outcomes import _calendar_day, _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    text = f'{heading}\n\n12:15 PM\n4:00 PM\n7:45 PM'
    evidence = {'invocation_id': 'r', 'json_pointer': '/documents/0/text'}
    context = dict(evidence, value='December 2026', json_pointer=f'/documents/{int(sibling)}/primary_heading')
    day = _calendar_day(text, evidence, context, schedule=True)
    assert day == (None if sibling else date(2026, 12, 17))
    slot = ResearchItemField('時間', 'fact', None)
    field = {'date_window': {'start': '2026-12-17', 'end': '2026-12-17', 'match': 'schedule'}}
    claim = {'publication_status': 'supported', 'evidence': {'quote': text}}
    projected = _project_captured_fact(slot, field, claim, text, 'https://film.test/', calendar_day=day)
    assert projected.confirmed is not sibling
    if sibling:
        assert '2026' not in projected.statement and '7:45 PM' in projected.statement
    else:
        assert projected.value == '2026-12-17 · 12:15, 16:00, 19:45'
    conflict = text + '\n2026-12-18\n5:00 PM'
    assert not _project_captured_fact(slot, field, claim, conflict, 'https://film.test/', calendar_day=day).confirmed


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


@given(st.sampled_from(('table_text', 'observed_text', 'text')))
def test_body_calendar_context_applies_to_structured_table_only(surface):
    from nullion.request_outcomes import _calendar_day

    row = {'invocation_id': 'x', 'json_pointer': f'/documents/0/{surface}'}
    heading = dict(row, json_pointer='/documents/0/text', value='December 2026')
    assert _calendar_day('Thu, Dec 17', row, heading, schedule=True) == (
        date(2026, 12, 17) if surface == 'table_text' else None)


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


@settings(deadline=None)
@given(st.sampled_from(['Thu, Dec 17', '17 décembre']), st.sampled_from(['supported', 'partial']),
       st.sampled_from(['Showtime', '時間', 'Year']), st.booleans())
def test_yearless_schedules_preserve_clocks_and_do_not_hide_other_gaps(heading, status, label, inline):
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    text = f'{heading}\n\n12:15 PM\n4:00 PM\n7:45 PM'
    if inline:
        text = f'{heading}: 12:15 PM 4:00 PM 7:45 PM'
        assert not schedule_starts(text + ' 他 10:00 PM', calendar_day=date(2026, 12, 17), excerpt_only=True)
    slot = ResearchItemField(label, 'fact', None)
    spec = {'date_window': {'start': '2026-12-17', 'end': '2026-12-17', 'match': 'schedule'}}
    claim = {'publication_status': status, 'evidence': {'quote': text}}
    url = 'https://example.org/'
    projected = _project_captured_fact(slot, spec, claim, text, url)
    assert projected.year_missing and not projected.confirmed and not projected.occurrence
    items = [ResearchItem(name, url, (projected,), '', unconfirmed_eligibility=(label,)) for name in ('月', '日')]
    items.append(ResearchItem('山', url, (), '', unconfirmed_eligibility=('Year',)))
    reply = render_research_items(tuple(items))
    assert reply.count('7:45 PM') == 2 and '2026' not in reply
    assert reply.count('without a year') == 1 and 'Not confirmed — Year' in reply
    assert 'Date range' not in reply and 'Source detail' not in reply
    resolved = _project_captured_fact(projected, spec, {}, '2026-12-17T19:45', url)
    assert resolved.confirmed and not resolved.year_missing and not resolved.statement
    for bad in ('contradicted', None):
        assert not _project_captured_fact(slot, spec, dict(claim, publication_status=bad), text, url).statement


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


@settings(deadline=None)
@given(st.sampled_from(['OC', 'Q&A', '字幕']), st.sampled_from(['supported', 'partial']))
def test_annotations_survive_as_a_quote_only(annotation, status):
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    text = f'Thu, Dec 17\n\n3:00 PM\n6:00 PM\n{annotation}\n8:45 PM'
    spec = {'date_window': {'start': '2026-12-17', 'end': '2026-12-17', 'match': 'schedule'}}
    slot = ResearchItemField('時間', 'fact', None)
    def project(value):
        return _project_captured_fact(slot, spec, {'publication_status': status, 'evidence': {'quote': value}},
                                      value, 'https://example.org/')
    assert schedule_starts(text, calendar_day=date(2026, 12, 17)) == ()
    field = project(text + '\n')
    assert field.year_missing and field.occurrence is None and not field.confirmed
    assert annotation in field.statement and '8:45 PM' in field.statement
    assert not project(text + '\nFri, Dec 18\n7:30 PM').statement
    assert not project(text.replace('Thu, Dec 17', '2026-12-17')).year_missing


@settings(deadline=None, max_examples=24)
@given(st.sampled_from(['東館', 'Cinema', 'فيلم']), st.booleans(),
       st.sampled_from(['normal', 'missing', 'conflict', 'other_day', 'wrong_clock', 'bounded']))
def test_linked_clocks_follow_their_visible_owner(title, reverse, mode):
    from nullion.research_evidence_nodes import PublicationEvidence

    def anchor(label, value=''):
        return dict(text=label, listing_content_link=True, url='https://example.org/item?slot=' + value)

    second = anchor(title)
    times = [anchor('10:00 AM', '2026-12-17T10:00'), anchor('1:00 PM', '2026-12-17T13:00')]
    if reverse:
        times.reverse()
    body = (['2026-12-17'] if reverse else ['Dec 17', '10023, US']) + ['甲', '9:00 PM', '10:00 AM']
    if mode == 'other_day':
        body.append('Dec 18')
    body += [title, '20262h 30m', '1:00 PM']
    if mode != 'missing':
        body.append('10:00 AM')
    if mode == 'conflict':
        times.append(anchor('4:00 PM', '2026-12-18T16:00'))
    if mode == 'wrong_clock':
        times.append(anchor('2:00 PM', '2026-12-17T15:00'))
    text = '\n'.join(body)
    if mode == 'bounded':
        second['listing_spans'] = {'text': [text.index(title), text.index(title) + len(title) + 1]}
    doc = dict(atomic_text_capture=True, text=text,
               links=[anchor('甲'), anchor('9:00 PM', '2026-12-17T21:00'), second, *times, *times])
    schedule = PublicationEvidence().listed_schedule(doc, title, link=second)
    assert schedule == ('2026-12-17 · 10:00 AM, 1:00 PM' if mode == 'normal' else None)


@settings(deadline=None, max_examples=32)
@given(st.sampled_from(['昼', 'Matinée', 'عرض']), st.integers(0, 23),
       st.sampled_from(['%2B', 'T', '%20']), st.booleans(), st.booleans())
def test_dated_link_clocks_stay_with_one_heading_and_day(label, hour, separator, wrong_clock, repeated):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.source_context_projection import browser_listing_candidates

    heading = dict(text=label, url='https://arts.test/item', listing_content_link=True, listing_heading_link=True)
    clock = f'{hour % 12 or 12}:05' + ('a' if hour < 12 else 'p')
    slot = dict(text=clock, listing_content_link=True,
                url=f'https://arts.test/t?at=2026-12-18{separator}{hour:02d}%3A05')
    next_day = dict(text='1:00a', listing_content_link=True, url='https://arts.test/t?at=2026-12-19%2B01%3A00')
    other = dict(heading, text=label if repeated else '別会場', url='https://arts.test/other')
    doc = dict(url='https://arts.test/?day=2026-12-18', text='短い概要', atomic_text_capture=True,
               links=[heading, dict(slot, text='2:30p') if wrong_clock else slot, next_day, other, next_day])
    publication = PublicationEvidence()
    rows = browser_listing_candidates(doc, publication=publication, include_schedule=True)
    assert [(row.index, row.schedule) for row in rows if row.schedule] == (
        [] if wrong_clock else [(0, f'2026-12-18 · {hour:02d}:05')])
    assert not publication.listed_schedule(doc, other['text'], link=other)


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.sampled_from(['夜', 'Tarde', 'نهار']), st.booleans())
def test_visible_calendar_overrides_conflicting_query_day(span, conflict, title, after):
    from nullion.research_evidence_nodes import PublicationEvidence

    day = '2026-12-19' if conflict else '2026-12-18'
    body = f'{title}\n{day}\n2:00p' if after else f'{day}\n{title}\n2:00p'
    heading = dict(text=title, url='https://arts.test/item', listing_content_link=True, listing_heading_link=True)
    if span:
        heading['listing_spans'] = {'text': [body.index(title), len(body)]}
    slot = dict(text='2:00p', listing_content_link=True, url='https://arts.test/t?at=2026-12-18%2B14%3A00')
    doc = dict(url='https://arts.test/?day=2026-12-18', text=body, atomic_text_capture=True,
               links=[heading, slot, dict(slot, text='7:00p')])
    assert PublicationEvidence().listed_schedule(doc, title, link=heading) == (
        None if conflict else '2026-12-18 · 14:00')


@given(st.sampled_from(['夜', 'Matinée', 'عرض']), st.booleans())
def test_identical_headings_cannot_override_card_date(title, reverse):
    from nullion.research_evidence_nodes import PublicationEvidence

    doc = dict(url='https://arts.test/?day=2026-12-18', text='', atomic_text_capture=True, links=[])
    heads = {}
    for day in ([19, 18] if reverse else [18, 19]):
        start = len(doc['text'])
        doc['text'] += f'2026-12-{day}\n{title}\n2:00p\n'
        heads[day] = dict(text=title, url='https://arts.test/item', listing_content_link=True,
                          listing_heading_link=True, listing_spans={'text': [start, len(doc['text'])]})
        doc['links'].extend([heads[day], dict(text='2:00p', listing_content_link=True,
                                             url='https://arts.test/t?at=2026-12-18%2B14%3A00')])
    pub = PublicationEvidence()
    assert pub.listed_schedule(doc, title, link=heads[18]) == '2026-12-18 · 14:00'
    assert pub.listed_schedule(doc, title, link=heads[19]) is None


@given(st.integers(0, 23), st.booleans(), st.sampled_from(['映画', 'Étoile', 'مسرح']))
@settings(max_examples=32, deadline=None)
def test_table_schedule_owns_only_its_row(hour, ambiguous, title):
    from nullion.research_dates import linked_listing_times, listing_line_index

    def anchor(row, cell, text, path):
        return dict(table_row=row, table_cell=cell, text=text, url='https://example.org/' + path)
    links = [anchor('0', '1', title, 'a'), anchor('0', '3', '🎟', 'buy'),
             anchor('0', '3', f'{hour % 12 or 12}:00', f'?at=2026-12-18+{hour}:00'),
             anchor('0', '3', '2:00', '?at=2026-12-19+02:00'),
             anchor('1', '1', title, 'a'), anchor('1', '3', '7:00a', '?at=2026-12-18+7:00'),
             dict(text='8:00', url='https://example.org/?at=2026-12-18+08:00', listing_content_link=True)]
    if ambiguous:
        links.append(anchor('0', '2', '別', 'b'))
    groups, _ = linked_listing_times(links, listing_line_index(title), 'https://example.org/?d=2026-12-18')
    assert groups.get(id(links[0])) == (None if ambiguous else ((date(2026, 12, 18), f'{hour:02}:00'),))
    assert groups[id(links[4])] == ((date(2026, 12, 18), '07:00'),)


def test_table_conflicting_visible_date():
    from nullion.research_dates import linked_listing_times, listing_line_index

    links = [dict(table_row='0', table_cell='0', text='映画', url='https://example.org/a'),
             dict(table_row='0', table_cell='1', text='4:00', url='https://example.org/?at=2026-12-18+16:00')]
    groups, _ = linked_listing_times(links, listing_line_index('2026-12-19\n映画\n4:00'),
                                     'https://example.org/?day=2026-12-18')
    assert groups[id(links[0])] == ()


@given(st.sampled_from(['映画', 'موعد', 'Séance']), st.booleans(), st.booleans())
@settings(deadline=None)
def test_selected_calendar_day_owns_only_its_captured_section(title, selected, section):
    from nullion.research_evidence_nodes import PublicationEvidence

    url = 'https://example.org/list?when=2026-12-18'
    day = dict(text='明日\nDec 18', url=url if selected else url + '9')
    detail = '9:30am\n1:00pm\n4:30pm'
    body = title + '\n' + detail
    link = dict(text=title, url='https://example.org/a', listing_content_link=True,
                listing_spans={'text': [0, len(body)]})
    ticket = dict(text='9:30am', url='https://checkout.test/121?ref=source', listing_content_link=True)
    document = dict(url=url, links=[day, link, ticket], atomic_text_capture=True, text=body + '\n他\n10:30pm')
    selection = {'section': dict(title=title, detail=detail)} if section else {'link': link}
    result = PublicationEvidence().listed_schedule(document, title, **selection)
    assert result == ('2026-12-18 · 9:30am, 1:00pm, 4:30pm' if selected else None)


def test_selected_calendar_does_not_reassign_a_different_day():
    from nullion.research_evidence_nodes import PublicationEvidence

    url = 'https://example.org/?d=2026-12-18'
    body = 'Dec 19\n映画\n1:00a'
    link = dict(text='映画', url='https://example.org/a', listing_content_link=True,
                listing_heading_link=True, listing_spans={'text': [7, len(body)]})
    doc = dict(atomic_text_capture=True, url=url, text=body, links=[dict(url=url, text='Dec 18'), link])
    assert not PublicationEvidence().listing_times(doc, '映画', link=link)
    doc['links'].append(dict(text='1:00a', url='https://example.org/t?at=2026-12-19+01:00', listing_content_link=True))
    section = dict(title='映画', url=link['url'], detail='1:00a', listing_link_indices=[1])
    assert not PublicationEvidence().listing_times(doc, '映画', section=section)


@settings(deadline=2000)
@example([1], False)
@given(st.lists(st.integers(min_value=1, max_value=11), min_size=1, max_size=10, unique=True),
       st.booleans())
def test_captured_clock_fields_keep_record_boundaries(hours, grouped):
    from nullion.plugins.browser_plugin.crawl4ai_records import listing_sections
    from nullion.research_evidence_nodes import PublicationEvidence

    url = 'https://example.org/?day=2026-12-18'
    clocks = [f'{hour}:15am' for hour in hours]
    fields = ''.join(f'<time data-nullion-rendered="{clock}"></time>' for clock in clocks)
    if grouped:
        fields = '<div data-nullion-link-row="true" data-nullion-rendered="' + '&#10;'.join(clocks) + '"></div>'
    markup = ('<article data-listing-card="true"><h2 data-nullion-rendered="甲"></h2>' + fields +
              '<li><time data-nullion-rendered="5:00pm"></time></li></article>')
    (title, _, detail, _, index), = listing_sections(markup, url)
    assert index is None
    assert detail.splitlines() == clocks
    doc = dict(url=url, text=title + '\n' + detail, atomic_text_capture=True, links=[dict(url=url, text='Dec 18')])
    starts = PublicationEvidence().listing_times(doc, title, section=dict(title=title, detail=detail))
    assert [clock for _, clock in starts] == [f'{hour}:15am' for hour in sorted(hours)]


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
@given(st.sampled_from(['Today, Dec 17', 'Heute, 17 Dezember', 'Hoy, 17 diciembre']),
       st.booleans(), st.booleans())
def test_omitted_year_keeps_relative_label_as_partial_only(label, clocks, different_day):
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    text = label + (': 12:00am 12:45am 1:45am 2:30pm' if clocks else '')
    day = '2026-12-18' if different_day else '2026-12-17'
    field = _project_captured_fact(
        ResearchItemField('日', 'fact', None), dict(day_only=True, date_window=dict(start=day, end=day, match='schedule')),
        {'publication_status': 'partial', 'evidence': {'quote': text}}, text, 'https://example.org/')
    assert not field.confirmed
    assert bool(field.year_missing) == (not different_day)
    if not different_day:
        assert field.statement == text


@settings(deadline=None)
@given(st.permutations(('20:00', '8:00 PM', '18:30')), st.booleans())
def test_clock_first_listing_groups_distinct_owned_starts(values, bounded):
    title = '劇場'
    body = '\n'.join(('2026-12-17', *values, title))
    first = body.index(values[1]) if bounded else 0
    results = listing_schedules(body, title, previous_end=first)
    assert [listing_start(value) for _, value in results] == sorted(set(map(listing_start, values[int(bounded):])))
    assert all(day == date(2026,12,17) for day, _ in results)


@settings(deadline=None)
@given(st.sampled_from(['Thu, Dec 17', 'jueves, 17 dic', 'Fri, Dec 17', 'Dec 17']),
       st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_current_day_only_can_use_weekday_without_asserting_a_source_year(label, today, partial, day_only, live, aligned):
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    field = ResearchItemField('日付', 'fact', None)
    spec = dict(day_only=day_only, date_window=dict(start='2026-12-17', end='2026-12-17', match='schedule'))
    claim = dict(publication_status='partial' if partial else 'supported', evidence=dict(quote=label),
                 source_form='current_schedule' if live else 'prose')
    url = 'https://example.test/'
    got = _project_captured_fact(field, spec, claim, label, url,
                                 aligned_context=label+'\n12:15 PM' if aligned else '2020\n'+label+'\n12:15 PM',
                                 request_day='2026-12-17' if today else '2026-12-16')
    assert got.confirmed == (live and aligned and today and day_only and not partial and label in ('Thu, Dec 17', 'jueves, 17 dic'))
    if got.confirmed:
        reply = render_research_items((ResearchItem('上映会', url, (got,), ''),))
        assert label in reply and 'without a year' in reply and '2026' not in reply
        assert got.source_day is None and got.occurrence is None


@given(st.integers(2000, 2035))
@settings(deadline=None)
def test_captured_schedule_month_survives_a_narrower_quote(year):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.tools import ToolResult
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    text = f'December {year}\n\nThu, Dec 17\n12:15 PM'
    read = ToolResult('r', 'browser_read_pages', 'completed', {'documents': [{'text': text}]})
    ref = dict(json_pointer='/documents/0/text', invocation_id='r', offset=text.index('Thu'))
    month = PublicationEvidence().schedule_month(ref, {'r': read})
    assert month == date(year, 12, 1)
    read.output['documents'][0]['document_title'] = 'December 1999'
    nested = dict(ref, json_pointer='/documents/0/links/0/text')
    assert PublicationEvidence().schedule_month(nested, {'r': read}) == date(1999, 12, 1)
    spec = dict(day_only=True, date_window=dict(start='2026-12-17', end='2026-12-17', match='schedule'))
    claim = dict(publication_status='supported', evidence=dict(quote='Thu, Dec 17'), source_form='current_schedule')
    got = _project_captured_fact(ResearchItemField('日', 'fact', None), spec, claim, 'Thu, Dec 17',
                                 'https://example.test', request_day='2026-12-17', schedule_month=month,
                                 aligned_context=text[ref['offset']:])
    assert got.confirmed == (year == 2026)


@settings(deadline=None, max_examples=40)
@given(st.sampled_from(["夜の展覧会", "فنون", "Espace bleu"]), st.booleans(), st.booleans(),
       st.sampled_from(["same", "different", "separate", "hidden", "conflict", "no_date", "prefix", "suffix", "decorated"]))
@example("Espace bleu", True, True, "decorated")
@example("夜の展覧会", True, True, "prefix")
@example("فنون", False, False, "suffix")
def test_rendered_anchor_owns_only_its_own_card(title, reverse, shared, variant):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.source_context_projection import browser_listing_candidates

    first = f"{title}\n会場\n2026-12-16\n19:30\n€35"
    second = first if variant == "same" else f"{title}\n会場\n2026-12-17\n22:15\n€42"
    if variant == "decorated":
        second = second.replace("22:15", "開始 · 22:15")
    if variant == "conflict":
        second += "\n2026-12-18\n21:45"
    if variant in {"no_date", "separate"}:
        second = f"{title}\n22:15\n€42"
    if variant in {"prefix", "suffix"}:
        second = f"{title}\n会場\n2026-12-17\n22:15"
    links = [{"text": first, "url": "https://arts.test/a"}, {"text": second,
        "url": "https://arts.test/a" if shared else "https://arts.test/b"}]
    if reverse:
        links.reverse()
    text = first + "\n" + ("2026-12-17\n" if variant == "separate" else "")
    if variant != "hidden":
        text += ("Otro " if variant == "prefix" else "") + second + (":37" if variant == "suffix" else "")
    document = {"url": "https://arts.test/", "atomic_text_capture": True, "text": text, "links": links}
    publication = PublicationEvidence()
    records = browser_listing_candidates(document, include_schedule=True, publication=publication)
    expected = ["2026-12-16 · 19:30"]
    if variant in {"same", "different", "decorated"}:
        expected.append(expected[0] if variant == "same" else "2026-12-17 · 22:15")
    assert [r.schedule for r in records] == (expected[::-1] if reverse else expected)
    for row in records:
        assert row.schedule == publication.listed_schedule(document, row.lines[0], link=links[row.index])
    assert not browser_listing_candidates(document, publication=publication)



@given(st.booleans(), st.booleans())
@settings(deadline=None)
def test_heading_with_native_link_index_cannot_hide_calendar_evidence(renamed, reversed_links):
    import json
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.retained_work_context import research_document_context
    from nullion.tools import ToolResult

    label, href = "展示室", "https://museum.test/detail"
    body = f"{label}\n会場\n2026-12-18\n20:00"
    links = [{"text": body, "url": href}, {"text": "地図", "url": href}]
    url = "https://museum.test/"
    doc = {"url": url, "atomic_text_capture": True, "text": body + "\n地図", "document_title": "一覧",
           "links": links[::-1] if reversed_links else links,
           "section_records": [{"title": "展覧会" if renamed else label, "detail": "会場", "url": href,
                                "listing_link_indices": [int(reversed_links)]}]}
    receipt = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "documents": [doc], "pages": [{"page_url": url, "read_kind": "text", "status": "completed"}]})
    view = research_document_context([receipt], lambda _: True, include_inspected_text=True,
        prefer_table_records=True, include_schedule=True, publication=PublicationEvidence(), max_chars=9000)
    visible = json.loads(view["content"][0]["text"].splitlines()[-2])[0]["documents"][0]
    schedules = [row["listed_schedule"] for key in ("section_records", "linked_listing_records")
                 for row in visible.get(key, []) if row.get("listed_schedule")]
    assert schedules == ["2026-12-18 · 20:00"]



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


@settings(deadline=None, max_examples=24)
@given(st.datetimes(min_value=datetime(2001, 1, 1), max_value=datetime(2030, 12, 31)),
       st.sampled_from(["startDate", "datePublished", "endDate", "datetime"]),
       st.sampled_from(["今夜", "اليوم", "demain"]), st.booleans())
def test_timestamp_ownership_survives_listing_and_schema_capture(instant, role, text, reverse):
    import json
    from html import escape
    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings
    from nullion.plugins.browser_plugin.crawl4ai_records import extract_item_schema

    url = "https://example.org/events"
    stamp = instant.replace(tzinfo=timezone(timedelta(hours=-5))).isoformat()
    times = [{"property": role, "value": stamp}]
    attr = escape(json.dumps(times), quote=True)
    cards = [f'<article data-listing-card="true"><h2 data-nullion-rendered="{title}">{title}</h2>'
             f'<time data-nullion-rendered="{text}" data-nullion-times="{v}">{text}</time></article>'
             for title, v in [("A", attr), ("B", "[]")]]
    capture = {"url": url, "listing_markup": cards[::-1] if reverse else cards}
    _parse_captured_listings(capture, url)
    a, b = sorted(capture["section_records"], key=lambda r: r["title"])
    assert a["detail"] == b["detail"] == text
    assert a["timestamps"] == times and "timestamps" not in b
    for detail in [True, False]:
        item = extract_item_schema({"url": url, "title": "A", "coverage": {"candidate_count": 1, "truncated": False},
            "markup": f'<article data-source-index="0" data-nullion-times="{attr}">'
                      f'<span data-field="date_time">{text}</span></article>'}, None, detail=detail)["items"][0]
        assert item["date_time"] == text and item["timestamps"] == times
    from nullion.tools import ToolResult
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.retained_work_context import research_document_context

    doc = dict(capture, text="\n".join(r["title"]+"\n"+text for r in capture["section_records"]),
               atomic_text_capture=True, observed_title="展示")
    result = ToolResult("read", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [doc],
        "pages": [{"page_url": url, "status": "completed", "read_kind": "text"}]})
    if reverse:
        result = ToolResult("single", "browser_extract_text", "completed", {
            **doc, "result_kind": "browser_rendered_text", "page_url": url,
            "rendered_text_verified": True, "length": len(doc["text"])})
    candidates = {}
    packet = research_document_context([result], lambda _: True, max_chars=12000,
        include_inspected_text=True, publication=PublicationEvidence(), include_schedule=True, prefer_table_records=True,
        displayed_candidate_titles=candidates)
    view, = json.loads(packet["content"][0]["text"].splitlines()[-2])
    first, second = sorted(view["documents"][0]["section_records"], key=lambda row: row["title"])
    captured, = first["timestamps"]
    assert captured["value"] == stamp and captured["property"] == role and "timestamps" not in second
    ref = captured["evidence_ref"]
    assert ref in candidates[first["title_evidence_ref"]]["record_refs"]
    assert ref not in candidates[second["title_evidence_ref"]]["record_refs"]
    assert ("event_date_ref" in candidates[first["title_evidence_ref"]]) == (role == "startDate")

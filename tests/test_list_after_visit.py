"""After a visit to a website that showed no value, the list says so plainly and links to where the person can look."""
import pytest

from nullion.request_outcomes import details_a_visit_did_not_show, ground_research_links, name_unopened_pages_once
from nullion.research_presentation import RESEARCH_LABELS, ResearchItem, ResearchItemField, render_research_items
from nullion.search_coverage import page_of_last_visit
from nullion.tools import ToolResult

PAGE = 'https://haus.test/zimmer?an=2027-05-03'


def _visit(url, status='blocked', kind='source_observations', **output):
    return ToolResult('visit', 'browser_run_task', 'completed', {
        'result_kind': kind, 'report_status': status, 'next_action': 'report', 'blocker': 'x', 'page_url': url, 'observations': [], **output}, None)


@pytest.mark.parametrize('url, shown', [
    (PAGE, PAGE),
    # A robot check or a sign-in page has an address of its own.
    ('https://haus.test/.well-known/check?ip=192.0.2.1', 'https://haus.test/'), ('https://haus.test/login?next=/zimmer', 'https://haus.test/'),
    (None, ''),
])
def test_the_link_leads_to_where_the_visit_ended(url, shown):
    assert page_of_last_visit([_visit('https://alt.test/'), _visit(url)]) == shown


def test_a_page_that_was_only_read_is_no_visit():
    assert page_of_last_visit([_visit(PAGE, kind='browser_page_collection')]) == page_of_last_visit(()) == ''


@pytest.mark.parametrize('label, caption', [('Preis am 3. Mai', None), ('5月3日の料金', 'サイトで読めませんでした')])
def test_a_list_says_what_the_website_did_not_show(label, caption):
    items = tuple(ResearchItem(name, f'https://haus.test/{name}', (ResearchItemField(label, 'fact', None),), '') for name in ('A', 'B'))
    captions = {'unread': caption} if caption else None
    link = f'[haus.test]({PAGE})'
    told = render_research_items(items, unavailable_details=(label,), captions=captions, unread_details=(label,), visited_page=PAGE)
    assert f'**{caption or RESEARCH_LABELS["unread"]}:** {label} · {link}' in told
    assert told.count(label) == 1
    before = render_research_items(items, unavailable_details=(label,), captions=captions)
    assert RESEARCH_LABELS['details'] in before and PAGE not in before


def test_the_page_of_a_blocked_visit_is_linked_but_proves_nothing():
    checked = ground_research_links(f'x · [haus.test]({PAGE})', [_visit(PAGE)], lambda row: row.output['report_status'] != 'blocked')
    assert checked == f'x · [haus.test]({PAGE}) (not opened)'
    # Below a list, the note says already that the visit didn't show the detail.
    assert name_unopened_pages_once(checked, visited=PAGE) == f'x · [haus.test]({PAGE})'
    assert 'I haven’t opened' in name_unopened_pages_once(checked)


@pytest.mark.parametrize('label, left_open, listed, unread', [
    ('Preis', 'Preis am 3. Mai für Haus Nord', 'https://museum.test/a', True), ('料金', '5月3日の料金', 'https://museum.test/a', True),
    ('Preis', 'Tisch für zwei', 'https://haus.test/a', True),  # One of the items stands on the visited website.
    ('Öffnungszeiten', 'Tisch für zwei', 'https://museum.test/a', False), ('営業時間', '二人席', 'https://museum.test/a', False),
])
def test_a_visit_for_another_part_says_nothing_about_a_detail(label, left_open, listed, unread):
    items = (ResearchItem('A', listed, (ResearchItemField(label, 'fact', None),), ''),)
    assert details_a_visit_did_not_show((label,), items, [_visit(PAGE, unknowns=[left_open])])[0] == ((label,) if unread else ())
    assert details_a_visit_did_not_show((label,), items, []) == ((), '')


@pytest.mark.parametrize('dates, price', [('Tage', 'Preis'), ('日付', '料金')])
def test_one_line_names_every_missing_detail(dates, price):
    def item(name, *values):
        return ResearchItem(name, f'https://haus.test/{name}', tuple(
            ResearchItemField(label, 'fact', value) for label, value in zip((dates, price), values, strict=True)), '')

    gaps = {'unavailable_details': (dates,), 'partial_gaps': ((price, 1, 2),)}
    items = (item('A', None, '90 €'), item('B', None, None))
    shown = render_research_items(items, **gaps)
    assert f'**{RESEARCH_LABELS["missing"]}:** {dates} · {price} (missing for B)' in shown and RESEARCH_LABELS['details'] not in shown
    # What the visited website did not show for any item keeps its own line with the link.
    visited = render_research_items(items, **gaps, unread_details=(dates,), visited_page=PAGE)
    assert f'{dates} · [haus.test]({PAGE})' in visited and f'**{RESEARCH_LABELS["missing"]}:** {price} (missing for B)' in visited

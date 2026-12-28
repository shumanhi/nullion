"""An item that a read page lists keeps its name, also while nobody opened the item's own page."""
import pytest

from nullion.request_outcomes import ground_research_links
from nullion.search_coverage import discovery_ledger
from nullion.tools import ToolResult

LIST, ITEM = 'https://events.test/list', 'https://events.test/2252'
READ = ToolResult('read', 'browser_read_pages', 'completed', {
    'result_kind': 'browser_page_collection', 'pages': [{'page_url': LIST, 'status': 'completed', 'read_kind': 'text'}],
    'documents': [{'url': LIST, 'document_title': 'Termine', 'text': 'x',
                   'links': [{'text': name, 'url': ITEM} for name in ('PyCon  CI 2027', 'bank.test', 'https://bank.test/login')]}]}, None)


@pytest.mark.parametrize('name, shown', [
    ('PyCon CI 2027', f'[PyCon CI 2027]({ITEM}) (not opened)'),
    ('Gratis', f'Gratis ([events.test]({ITEM}) (not opened))'),
    ('bank.test', f'[events.test]({ITEM}) (not opened)'),
    ('https://bank.test/login', f'[events.test]({ITEM}) (not opened)'),
    ('evil.test', f'[events.test]({ITEM}) (not opened)')])
def test_the_name_from_the_list_stays_the_link(name, shown):
    reply = ground_research_links(f'- [{name}]({ITEM}) — 22. Januar', [READ], lambda _: True, discovery_ledger([READ]))
    assert reply == f'- {shown} — 22. Januar'

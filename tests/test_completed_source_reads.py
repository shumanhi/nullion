"""Which finished reads a job over its limit may write from."""
from types import SimpleNamespace

from hypothesis import given, settings, strategies as st

from nullion.agent_turn.recovery import _completed_source_reads
from nullion.tools import ToolResult

GOOD = {
    'page': ('site_read', {'url': 'https://example.com/a', 'text': 'Open'}),
    'number': ('site_read', {'count': 0}),
    'pages': ('browser_read_pages', {'result_kind': 'browser_page_collection', 'documents': [
        {'url': 'https://example.com/b', 'title': 'B', 'text': 'Open until nine.', 'status': 'completed'}]}),
}
BAD = {
    'empty_pages': ('browser_read_pages', {'result_kind': 'browser_page_collection', 'documents': []}),
    'pages_without_text': ('browser_read_pages', {'result_kind': 'browser_page_collection', 'documents': [
        {'url': 'https://example.com/c', 'title': 'C', 'text': '', 'status': 'completed'}]}),
    'no_results': ('web_search', {'results': []}),
    'found_only': ('web_search', {'results': [{'title': 'E', 'url': 'https://example.com/e', 'snippet': 'Open'}]}),
    'program': ('code_mode', {'result': 'https://example.com/d'}),
}


@settings(max_examples=100, deadline=None)
@given(rows=st.lists(st.tuples(st.sampled_from([*GOOD, *BAD]), st.sampled_from(['completed', 'failed'])), max_size=8))
def test_only_completed_reads_with_content_count(rows):
    names = {tool for tool, _ in (*GOOD.values(), *BAD.values())} - {'code_mode'}
    budget = SimpleNamespace(source_completed=lambda row: row.status == 'completed' and row.tool_name in names)
    results = [ToolResult(f'{kind}-{index}', *(GOOD | BAD)[kind][:1], status, (GOOD | BAD)[kind][1],
                          None if status == 'completed' else 'Failed')
               for index, (kind, status) in enumerate(rows)]
    urls, others, by_receipt, _ = _completed_source_reads(results, budget)
    wanted = {f'{kind}-{index}' for index, (kind, status) in enumerate(rows) if kind in GOOD and status == 'completed'}
    assert set(by_receipt) | others == wanted
    assert bool(urls or others) is bool(wanted)

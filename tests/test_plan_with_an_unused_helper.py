"""Which plan an answer is written from, once a later plan has asked for a helper."""
import pytest

from nullion.agent_turn.destinations import _publication_scope
from nullion.tools import ToolResult


def plan(identity, *capabilities, goal='本日の列車', tools=()):
    return ToolResult(identity, 'request_tool_scope', 'completed', {
        'capabilities': list(capabilities), 'evidence_policy': 'fresh', 'required_tool_names': list(tools),
        'request_outcomes': {'outcomes': [{'id': 'trains', 'kind': 'fact', 'required': True, 'description': goal, 'status': 'pending'}]}})


def page(identity='page', text='ハーフェン 9:35', status='completed', **output):
    return ToolResult(identity, 'browser_read_pages', status, {
        'result_kind': 'browser_page_collection', 'documents': [{'url': 'https://bahn.test/plan', 'text': text}], **output})


def used(name, status='completed'):
    return ToolResult(name, name, status, {})


PDF = 'https://bahn.test/plan'
FIRST = plan('one', 'web', tools=['browser_run_task'])
LATER = plan('two', 'web', 'local_shell', tools=['terminal_exec', 'browser_read_pages'])
FAILED = ToolResult('visit', 'browser_run_task', 'completed', {
    'result_kind': 'source_observations', 'goal_status': 'blocked', 'page_url': PDF})
FAILED_READ = ToolResult('first-read', 'browser_read_pages', 'completed', {
    'result_kind': 'browser_page_collection', 'documents': [], 'pages': [{'status': 'failed', 'requested_url': PDF, 'page_url': None}]})
PROGRAM = ToolResult('program', 'code_mode', 'completed', {'operations': []})


@pytest.mark.parametrize('results, public', [
    ([FIRST, FAILED, LATER, page()], True),
    ([FIRST, FAILED_READ, LATER, page()], True),
    ([FIRST, FAILED, LATER, page(), PROGRAM, used('inspect_retained_evidence')], True),
    # Nothing had failed, the page came before the helper was asked for, or another page was read than the one that failed.
    ([FIRST, LATER, page()], False),
    ([FIRST, FAILED, page(), LATER], False),
    ([FIRST, FAILED, LATER, page(documents=[{'url': 'https://bahn.test/other', 'text': '9:35'}])], False),
    # No text was read, or the helper took part, even if it failed.
    ([FIRST, FAILED, LATER, page(text=' ')], False),
    ([FIRST, FAILED, LATER, page(goal_status='blocked')], False),
    ([FIRST, FAILED, LATER, used('terminal_exec'), page()], False),
    ([FIRST, FAILED, LATER, page(), used('terminal_exec', 'failed')], False),
    ([FIRST, FAILED, LATER, page(), used('email_search')], False),
    # The helper belongs to the request itself: it was planned from the start or came with another goal.
    ([FAILED, LATER, page()], False),
    ([FIRST, FAILED, plan('two', 'web', 'local_shell', goal='Züge und meine Datei'), page()], False),
    # The first plan forgot a part. A file, an account, the weather or a change is never a helper, also without a goal of its own.
    ([FIRST, FAILED, plan('two', 'web', 'calendar', tools=['calendar_list', 'browser_read_pages']), page()], False),
    ([FIRST, FAILED, plan('two', 'web', 'local_files', tools=['file_read', 'browser_read_pages']), page()], False),
    ([FIRST, FAILED, plan('two', 'web', 'weather', 'local_shell'), page()], False),
    ([FIRST, FAILED, plan('two', 'web', 'local_shell', tools=['set_reminder', 'browser_read_pages']), page()], False),
    ([FIRST, FAILED, plan('two', 'web', 'local_files', tools=['file_write', 'browser_read_pages']), page()], False),
])
def test_a_helper_counts_only_if_it_was_used(results, public):
    scope = _publication_scope(results)
    assert (scope['capabilities'] == ['web']) is public
    if public:
        assert scope['required_tool_names'] == ['browser_read_pages']
    # The receipt keeps what was planned.
    assert LATER.output['required_tool_names'] == ['terminal_exec', 'browser_read_pages']


def test_a_later_browser_step_goes_on_the_same_way():
    from nullion.agent_turn.destinations import _control_handoff

    form = 'https://bahn.test/form'
    step = ToolResult('form', 'browser_run_task', 'completed', {
        'result_kind': 'source_observations', 'report_status': 'partial', 'page_url': form,
        'browser_tab_cleanup': {'verified': True, 'closed_count': 1},
        'continuation': {'kind': 'alternative_source', 'tool_names': ['browser_run_task'], 'source_url': form,
                         'pending_controls': [{'source_id': 0, 'control_index': 1}]}})
    later = plan('two', 'web', 'local_shell', tools=['browser_run_task', 'terminal_exec', 'browser_read_pages'])
    later.output['available_tools'] = ['browser_run_task', 'browser_read_pages']
    results = [FIRST, FAILED, later, page(), step]
    assert _publication_scope(results)['capabilities'] == ['web']
    handoff = _control_handoff(results, _publication_scope(results))
    assert handoff is not None and handoff == _control_handoff(results, later.output)

"""One mark on a receipt says that a file isn't there, and only commands that show something may stand in an `if`."""
import os

import pytest

from nullion.absent_files import absent_after_command, is_absent
from nullion.request_outcomes import apply_scope
from nullion.tool_boundaries import _terminal_filesystem_mutation_facts, read_only_targets
from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, _build_terminal_exec_handler, _terminal_shell_preflight_failure

GONE = '/tmp/ない/先週.json'


def _held(command):
    call = ToolInvocation('one', 'terminal_exec', 'web:admin', {'command': command})
    return _terminal_shell_preflight_failure(call) is not None


@pytest.mark.parametrize('command', [
    f'if [ -f {GONE} ]; then cat {GONE}; else echo ない; fi',
    f"if test -e {GONE}; then printf 'da\\n'; ls -l {GONE}; elif [ -d /tmp ]; then ls /tmp; else echo fehlt; fi",
    f'if [ -e {GONE} ]; then cat "$HOME/x" ${{NAME}}; echo $?; else cat {GONE}; fi',
    f'if [ -r {GONE} ]\nthen\n  head -n 5 {GONE} 2>/dev/null\nfi',
])
def test_an_if_that_only_shows_files_runs(command):
    assert not _held(command) and GONE in read_only_targets(command)


@pytest.mark.parametrize('command', [
    f'if true; then rm {GONE}; fi', 'if true; then python3 x.py; fi', 'if true; then curl -o x https://a.test; fi',
    f'if cat {GONE}; then echo x; fi > /etc/x', f'if cat {GONE}; then echo x >> /etc/x; fi', 'PATH=/x; if true; then cat y; fi',
    'if [ "$(rm x)" ]; then echo; fi', "if test -v 'a[$(rm x)]'; then echo; fi", 'if [ `rm x` ]; then echo; fi',
    'if cat < /etc/passwd; then echo; fi', 'if ./cat x; then echo; fi', '"if" [ -f x ]', 'for f in a b; do cat $f; done',
    'if printf -v PATH /x; then cat y; fi', 'if printf $o PATH /x; then cat y; fi', 'if (rm x) then cat y; fi', 'if cat y; then echo x | sh; fi',
    'if echo ${ rm x; }; then :; fi', 'if echo "${ rm x; }"; then :; fi', 'if echo ${| rm x; }; then :; fi',
    r'if test -v a[\$\(rm\ x\)]; then echo; fi', r'if [ a[\$\(rm\ x\)] -eq 1 ]; then echo; fi', r'if ls; then echo ${a[$\(rm x)]}; fi',
    'if : ${PATH:=/x}; then cat y; fi', 'if : $[PATH=5]; then cat y; fi', 'if : $((PATH=5)); then cat y; fi',
    'if true; then :(){ :|:& };:; fi', 'if cat y; then echo; fi &', 'if cat x & then echo; fi',
    'if true; then eval "rm x"; fi', 'if true; then sudo cat x; fi', 'if cat x | tee /etc/x; then echo; fi'])
def test_everything_else_in_an_if_is_still_refused(command):
    try:
        targets = read_only_targets(command)
    except ValueError:  # A command hidden in a word can't be read at all.
        targets = None
    assert targets is None and _held(command)


@pytest.mark.parametrize('command, operation', [
    ('cat() { rm x; }; cat y', 'delete'), ('cat x & rm x', 'delete'), ('cat x && rm x', 'delete'), ('cat x >& /etc/x', 'write'),
    ('echo x > /etc/x', 'write'), ('cat x | tee y > /etc/x', 'write')])
def test_a_change_is_still_seen(command, operation):
    assert operation in {fact.operation for fact in _terminal_filesystem_mutation_facts(command, tool_name='terminal_exec')}


def test_only_our_own_look_says_that_a_file_is_absent(tmp_path):
    there, broken, gone = tmp_path / 'da', tmp_path / 'link', tmp_path / 'weg'
    there.write_text('x')
    broken.symlink_to(gone)
    assert [is_absent(path) for path in (there, broken, gone, there / 'below')] == [False, False, True, True]
    for command, missing in ((f'cat {gone} {there}', [str(gone)]), ('cat weg', [str(gone)]), (f'cat {there}', None),
                             ('[ "weg" = "da" ]', None), ('head -n 5 da', None), (f'cat {tmp_path}/*.json', None),
                             (f'python3 {gone}', None), (f'rm {gone}', None), (f'cat {gone} > {tmp_path}/neu', None)):
        assert absent_after_command(command, tmp_path).get('absent_files') == missing, command


@pytest.mark.skipif(os.geteuid() == 0, reason='An administrator may look everywhere')
def test_a_place_we_may_not_look_at_is_not_absent(tmp_path):
    closed = tmp_path / 'zu'
    closed.mkdir()
    closed.chmod(0)
    try:
        assert not is_absent(closed / 'x')
    finally:
        closed.chmod(0o700)


@pytest.mark.parametrize('kind, pointer, proven', [
    ('fact', '/absent_files/0', True), ('fact', '/stderr', False), ('fact', '/absent_files', False), ('action', '/absent_files/0', False)])
def test_only_that_mark_proves_a_fact_on_a_failed_command(tmp_path, kind, pointer, proven):
    gone = tmp_path / 'weg'
    result = _build_terminal_exec_handler(tmp_path)(ToolInvocation('one', 'terminal_exec', 'web:admin', {'command': f'cat {gone}'}))
    assert result.status == 'failed' and result.output['absent_files'] == [str(gone)]
    value = {'/absent_files/0': str(gone), '/absent_files': [str(gone)], '/stderr': result.output['stderr']}[pointer]
    goals = apply_scope({}, {'required_outcomes': [{'id': 'a', 'kind': kind, 'description': 'ファイルの有無'}]}, [])
    update = {'outcome_updates': [{'id': 'a', 'status': 'verified', 'evidence': [
        {'invocation_id': 'one', 'json_pointer': pointer, 'value': value}]}]}
    if proven:
        assert apply_scope(goals, update, [result], registry=ToolRegistry())['a']['status'] == 'verified'
        # The same field on another tool's receipt proves nothing.
        other = ToolResult('one', 'connector_request', 'failed', dict(result.output), 'x')
        with pytest.raises(ValueError):
            apply_scope(goals, update, [other], registry=ToolRegistry())
    else:
        with pytest.raises(ValueError):
            apply_scope(goals, update, [result], registry=ToolRegistry())

"""A command that deletes asks first, also with a saved "always allow" and however it is wrapped. Ordinary commands stay as they are."""
from datetime import UTC, datetime

import pytest

from nullion.approvals import create_permission_grant
from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL
from nullion.runtime_store import RuntimeStore
from nullion.tools import ToolExecutor, create_core_tool_registry
from tests.test_core_tool_permission_matrix import FakeTerminalBackend, _invoke


@pytest.fixture
def run(monkeypatch, tmp_path):
    """The real gate with a saved permission. The stand-in shell runs nothing and only notes what reaches it."""
    monkeypatch.setenv('NULLION_TERMINAL_ENABLED', '1')

    def run(command):
        backend, store = FakeTerminalBackend(), RuntimeStore()
        store.add_permission_grant(create_permission_grant(approval_id='saved', principal_id=OPERATOR_PERMISSION_PRINCIPAL,
            permission='tool:terminal_exec', granted_by='test', granted_at=datetime.now(UTC)))
        executor = ToolExecutor(store=store, registry=create_core_tool_registry(workspace_root=tmp_path, terminal_executor_backend=backend))
        return _invoke(executor, 'one', 'terminal_exec', {'command': command}).output.get('reason'), len(backend.calls)
    return run


@pytest.mark.parametrize('command', [
    'timeout 5 rm 古い.txt', 'timeout -k 3 --signal=KILL 5s rm x', 'nice -n 5 rm x', 'nice -10 rm x', 'nohup rm x &', 'stdbuf -o0 rm x',
    'caffeinate -t 5 rm x', 'nohup timeout 5 sudo rm x', 'timeout 5 bash -c "rm x"', 'timeout 5 find . -delete', 'busybox rm x',
    'watch -n 2 "ls; rm x"', 'watch -dn 2 rm x', 'coproc N { rm x; }', 'unlink x', 'shred -u x', "trap 'ls; rm x' EXIT",
    'caffeinate -it 5 rm x', 'timeout $T rm x', 'timeout --signal KILL 5 rm x', 'env A=1 timeout 5 rm x', 'sudo A=1 rm x', "busybox ash -c 'rm x'", 'arch -arm64 rm x', 'script -q /dev/null rm x',
    'echo $((rm x) )', 'echo $((1+2)) "$((rm x) )"'])
def test_a_wrapped_delete_asks_first(run, command):
    assert run(command) == ('terminal_destructive_action_confirmation_required', 0)


@pytest.mark.parametrize('command', [
    'echo ${ rm x; }', 'echo "${ rm x; }"', 'echo ${| rm x; }', 'echo ${\nrm x; }', r'echo ${a[$\(rm x)]}', r'echo "${a[$\(rm x)]}"',
    "test -v 'a[$(rm x)]'", "[ 'a[$(rm x)]' -eq 1 ]", "let 'a[$(rm x)]=1'", "let 'a[`rm x`]=1'", "(( 'a[$(rm x)]=1' ))", "(( 1 + 'a[$(rm x)]' ))",
    r'(( a[\$\(rm x\)]=1 ))', "declare -i 'n=a[$(rm x)]'", "unset 'a[$(rm x)]'", "printf -v 'a[$(rm x)]' z", "mapfile -C 'rm x' -c 1 a < y",
    '''let "$(echo 1)"'a[$(rm x)]=1' ''', "let 'a[$((rm x) )]=1'", "[ 'a[$((rm x) )]' -eq 1 ]"])
def test_a_command_hidden_in_a_word_never_runs(run, command):
    assert run(command) == ('shell_syntax_unresolved', 0)


@pytest.mark.parametrize('command', [
    'timeout $OPTS 5 rm x', '{rm,x}', 'r{m,m} x', 'timeout {5,rm} x', 'find . -{delete,print}', 'find {.,-delete}', 'find . {,}-delete', 'find . {+../}delete', 'find . "-"{delete,x}', 'find . -exec {rm,x} +', 'timeout --new-option 5 rm x', 'caffeinate -Z 5 rm x', "parallel ::: 'rm x'", 'ls | parallel rm', 'alias c=rm; c x',
    "alias c='find . -delete'", "su me -c 'rm x'", 'su --command="rm x"'])
def test_what_cannot_be_read_for_certain_never_runs(run, command):
    assert run(command) == ('shell_syntax_unresolved', 0)


@pytest.mark.parametrize('command', [
    'cat "$HOME/メモ.txt" | head -20', 'echo "Heute $(date +%F)" && ls', 'D=`date +%F`; echo "$D"', 'arr=(a b); echo "${arr[1]}" "${#arr[@]}"',
    'echo ${arr[$i]} ${NAME:-none} ${NAME##*/}', ': ${NAME:=default}', 'let n=3*4', '(( n++ ))', '[ "$(basename $(pwd))" = nullion ] && echo yes',
    '[ -z "$(git status --porcelain)" ] && echo clean', 'export NOW="$(date)"', "printf '%s' '$(date)'", "grep '`code`' README.md",
    "awk '{print $1}' x | sort", 'timeout 5 grep rm README.md', 'timeout 60 brew install jq', 'nohup python3 x.py > /dev/null 2>&1 &',
    'watch -n 1 ls', 'ls {a,b}.txt', 'echo out/{a,b}', "awk '{print $1,$2}' x", 'find . -name "{a,b}"', 'find src/{a,b} -name x', 'find {src,my-tests} -name x', 'find . -name *.{js,ts}', 'timeout $T ls', 'echo $((1+2)) $(( (1+2)*3 ))', 'let "n = $((1+2))"', 'arch', 'script -q /dev/null ls', "trap 'echo bye' EXIT; ls", "trap - EXIT", "alias ll='ls -la'", 'which rm', 'man rm', 'echo rm x'])
def test_an_ordinary_command_runs_as_before(run, command):
    assert run(command) == (None, 1)

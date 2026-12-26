"""The real command line process answering an approval in a real terminal, and refusing one without it."""
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")

ROOT = Path(__file__).resolve().parents[2]
PROGRAM = '''
import sys
from pathlib import Path
from nullion import cli, turn_context_policy
from nullion.agent_orchestrator import AgentOrchestrator
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from tests.test_cli_approval_flow import Model

home = Path(sys.argv.pop(1))
registry = ToolRegistry()

def write(invocation):
    with (home / "ran.txt").open("a") as log:
        log.write("ran\\n")
    return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"message": "opaque_write done"})

registry.register(ToolSpec("opaque_write", "Fixture action", ToolRiskLevel.HIGH,
                           ToolSideEffectClass.WRITE, True, 5), write)
turn_context_policy.turn_tool_registry_for_evidence = lambda registry, **kwargs: registry
cli._load_env = lambda *args, **kwargs: None
cli._build_runtime = lambda: (bootstrap_persistent_runtime(home / "runtime.db"),
                              AgentOrchestrator(model_client=Model("opaque_write")), registry)
cli._cli_impl()
'''


def launch(tmp_path, **streams):
    program = tmp_path / "run_cli.py"
    program.write_text(PROGRAM, encoding="utf-8")
    env = {**os.environ, "PYTHONPATH": os.pathsep.join((str(ROOT / "src"), str(ROOT))),
           "NULLION_HOME": str(tmp_path / "home"), "NULLION_DATA_DIR": str(tmp_path / "data"),
           "NULLION_WORKSPACE_STORAGE_ROOT": str(tmp_path / "files"), "NULLION_MEMORY_ENABLED": "false",
           "NULLION_ACTIVITY_TRACE_ENABLED": "false", "PYTHONIOENCODING": "utf-8"}
    return subprocess.Popen([sys.executable, str(program), str(tmp_path), "--one-shot", "記録して"],
                            cwd=ROOT, env=env, **streams)


@pytest.mark.parametrize(("answer", "ran", "expected"), [("1", True, "opaque_write done"), ("3", False, "Denied")])
def test_terminal_choice_decides_whether_the_action_runs(tmp_path, answer, ran, expected):
    import pty
    import select

    parent, child = pty.openpty()
    process = launch(tmp_path, stdin=child, stdout=child, stderr=child)
    os.close(child)
    output, answered, deadline = b"", False, time.monotonic() + 90
    try:
        while time.monotonic() < deadline:
            if select.select([parent], [], [], 0.2)[0]:
                try:
                    chunk = os.read(parent, 65536)
                except OSError:  # Linux reports a closed terminal as an error.
                    break
                if not chunk:
                    break
                output += chunk
            elif process.poll() is not None:
                break
            if not answered and b"Choose 1-3:" in output:
                assert not (tmp_path / "ran.txt").exists()
                os.write(parent, answer.encode() + b"\n")
                answered = True
        assert process.wait(timeout=10) == 0, output.decode(errors="replace")
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        os.close(parent)
    assert answered and expected in output.decode(errors="replace")
    log = tmp_path / "ran.txt"
    assert (log.read_text().splitlines() if log.exists() else []) == (["ran"] if ran else [])


def test_script_use_reports_the_approval_and_runs_nothing(tmp_path):
    process = launch(tmp_path, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    output, errors = process.communicate(b"1\n", timeout=90)
    assert process.returncode == 1, errors.decode(errors="replace")
    assert "needs your approval" in errors.decode() and b"Choose" not in output
    assert not (tmp_path / "ran.txt").exists()

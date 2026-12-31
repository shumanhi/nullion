"""A terminal command can't answer for the person, whatever was allowed before."""
import http.server
import json
import subprocess
import sys
import threading

import pytest

from nullion import command_sandbox
from nullion.approval_decisions import approve_request_with_mode
from nullion.approval_display import approval_display_from_request
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tool_boundaries import command_programs
from nullion.tools import (
    TerminalBackendDescriptor, TerminalExecutionResult, ToolExecutor, ToolInvocation, create_core_tool_registry,
)


@pytest.fixture
def home(tmp_path, monkeypatch):
    home = tmp_path / "own home.x"
    (home / "workspaces").mkdir(parents=True)
    monkeypatch.setenv("NULLION_HOME", str(home))
    for name in ("NULLION_ENV_FILE", "NULLION_WEB_PORT"):
        monkeypatch.delenv(name, raising=False)
    return home


class Backend:
    def __init__(self, exit_code=0, stderr=""):
        self.ran, self.exit_code, self.stderr = [], exit_code, stderr

    def describe(self):
        return TerminalBackendDescriptor(mode="test", attested_capabilities=(), metadata={})

    def run(self, command, *, cwd, timeout, policy, shell=None):
        self.ran.append((command, policy.without_limits))
        return TerminalExecutionResult(exit_code=self.exit_code, stdout="", stderr=self.stderr)


@pytest.fixture
def terminal(home, tmp_path):
    runtime, backend = bootstrap_persistent_runtime(tmp_path / "runtime.db"), Backend()
    registry = create_core_tool_registry(workspace_root=home / "workspaces", allowed_roots=[home / "workspaces"],
                                         terminal_executor_backend=backend)
    executor = ToolExecutor(store=runtime.store, registry=registry)

    def run(number, command, principal="web:1", **more):
        return executor.invoke(ToolInvocation(f"i{number}", "terminal_exec", principal, {"command": command, **more}))

    run.executor = executor
    return runtime, backend, run


def card(runtime, result):
    return approval_display_from_request(runtime.store.get_approval_request(result.output["approval_id"]))


@pytest.mark.parametrize("command,programs", [
    ("cd /tmp && /usr/bin/gh api /x | head -3", ["cd", "gh", "head"]), ("sudo gh x", ["gh"]), ("python3 - <<'E'\nprint(1)\nE", ["python3"]),
    ("$X a", []), ("gh 'open", []), ("", []), (None, []),
])
def test_program_names_for_the_record(command, programs):
    assert command_programs(command) == programs


@pytest.mark.parametrize("principal", ["web:1", "user:member_ana"])
def test_always_allow_stays_on_the_card_and_keeps_the_limits(terminal, tmp_path, monkeypatch, principal):
    from nullion import users
    from nullion.telegram_app import _approval_card_actions

    people = tmp_path / "users.json"
    people.write_text(json.dumps({"multi_user_enabled": True, "users": [
        {"user_id": f"member_{name}", "display_name": name.title(), "role": "member", "workspace_id": f"workspace_{name}",
         "telegram_chat_id": chat} for name, chat in (("ana", "201"), ("ben", "202"))]}))
    monkeypatch.setattr(users, "_USERS_PATH", people)
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", "100")
    runtime, backend, run = terminal
    asked = run(1, "gh api /x", principal=principal)
    approval = runtime.store.get_approval_request(asked.output["approval_id"])
    assert [label for label, _ in _approval_card_actions(approval)] == ["Allow once", "Always allow", "Deny"]
    approve_request_with_mode(runtime, approval.approval_id, mode="always", source="telegram")
    assert run(2, "ls | head -3", principal=principal).status == "completed"
    assert backend.ran == [("ls | head -3", False)]
    # It belongs to this person, and the limits can still only be lifted once.
    assert run(3, "ls", principal="user:member_ben").output["requires_approval"] is True
    asked = run(4, "ls", principal=principal, without_limits=True)
    assert card(runtime, asked).choices == ("Allow once", "Deny")


def test_a_general_permission_goes_on_but_never_lifts_the_limits(terminal):
    from datetime import UTC, datetime

    from nullion.approvals import create_permission_grant

    runtime, backend, run = terminal
    runtime.store.add_permission_grant(create_permission_grant(
        approval_id="old", principal_id="global:operator", permission="tool:terminal_exec", granted_by="operator",
        granted_at=datetime.now(UTC)))
    assert run(1, "ls; gh").status == "completed"
    asked = run(2, "gh api /x", without_limits=True)
    shown = card(runtime, asked)
    assert shown.choices == ("Allow once", "Deny") and "without Nullion's own limits" in shown.copy
    approve_request_with_mode(runtime, asked.output["approval_id"], mode="once", source="web")
    assert run(2, "gh api /x", without_limits=True).status == "completed"
    assert run(3, "gh api /x", without_limits=True).output["requires_approval"] is True
    assert [limits for _, limits in backend.ran] == [False, True]


def test_a_yes_to_a_delete_does_not_lift_the_limits(terminal):
    runtime, backend, run = terminal
    shown = []
    while (asked := run(1, "rm -rf made-up-folder", without_limits=True)).status != "completed":
        assert len(shown) < 5, shown
        shown.append(runtime.store.get_approval_request(asked.output["approval_id"]))
        approve_request_with_mode(runtime, shown[-1].approval_id, mode="once", source="web")
    # As for every delete, the last question is about the folder.
    assert [approval.request_kind for approval in shown] == ["terminal_destructive_action", "capability_grant", "boundary_policy"]
    assert "without Nullion's own limits" in approval_display_from_request(shown[1]).copy
    assert backend.ran == [("rm -rf made-up-folder", True)]


def test_the_allow_all_setting_does_not_lift_the_limits(terminal):
    from nullion.policy import SentinelMode, SentinelPolicy

    _runtime, backend, run = terminal
    run.executor._sentinel_policy = SentinelPolicy(mode=SentinelMode.ALLOW_ALL)
    assert run(1, "ls").status == "completed"
    assert run(2, "ls", without_limits=True).output["requires_approval"] is True
    assert backend.ran == [("ls", False)]


def test_the_record_names_the_programs_but_not_the_command(terminal):
    runtime, _backend, run = terminal
    approve_request_with_mode(runtime, run(1, "gh api /x").output["approval_id"], mode="always", source="web")
    run(2, "gh api /private-name")
    kept = [record.details for record in runtime.store.list_audit_records() if record.action == "tool.invocation.started"]
    assert kept[-1]["programs"] == ["gh"]
    assert "private-name" not in str(kept) + str([event.payload for event in runtime.store.list_events()])


@pytest.mark.parametrize("name,own", [
    (".env", True), (".ENV.backup", True), ("chat.key", True), ("config-backups/1/.env", True), ("runtime.db", True),
    ("Config-Backups/1/.env", True), ("phone-libraries/a/b.whl", True), ("Phone-Libraries/a", True),
    ("users.json", True), ("", False), ("workspaces", False), ("workspaces/a.txt", False),
])
def test_own_files(home, name, own):
    assert command_sandbox.own_file((home / name).resolve()) is own


def test_a_settings_file_elsewhere_is_protected_too(home, tmp_path, monkeypatch):
    settings = (tmp_path / "other" / "my.env").resolve()
    monkeypatch.setenv("NULLION_ENV_FILE", str(settings))
    assert command_sandbox.own_file(settings)
    assert not command_sandbox.own_file(settings.with_name("notes.txt"))


@pytest.fixture
def files(home, tmp_path):
    from nullion.tools import create_plugin_tool_registry, register_workspace_plugin

    (home / ".env").write_text("KEY=made-up")
    (home / "users.json").write_text('[{"KEY": "made-up"}]')
    (home / "workspaces/note.txt").write_text("made-up")
    registry = create_plugin_tool_registry(workspace_root=home, allowed_roots=[home])
    register_workspace_plugin(registry, workspace_root=home, allowed_roots=[home])
    executor = ToolExecutor(store=bootstrap_persistent_runtime(tmp_path / "runtime.db").store, registry=registry)
    return lambda name, **arguments: executor.invoke(ToolInvocation("i", name, "web:1", arguments))


@pytest.mark.parametrize("path", ["{home}/.env", ".env", "{home}/users.json", "users.json"])
def test_no_file_tool_opens_nullions_own_files(files, home, path):
    path = path.format(home=home)
    for name, more in (("file_read", {}), ("file_write", {"content": "x"}), ("file_patch", {"old_string": "made-up", "new_string": "x"})):
        result = files(name, path=path, **more)
        assert result.status != "completed" and "made-up" not in str(result.output), name
    assert (home / ".env").read_text() == "KEY=made-up" and "made-up" in (home / "users.json").read_text()


def test_a_table_is_not_filled_from_nullions_own_files(files, home):
    result = files("spreadsheet_create", output_path="t.xlsx", rows_source=str(home / "users.json"))
    assert result.status != "completed" and "made-up" not in str(result.output)


def test_a_search_inside_files_leaves_the_keys_out(files):
    found = files("file_search", pattern="made-up", search_contents=True)
    assert found.status == "completed", found.error
    assert "note.txt" in str(found.output) and ".env" not in str(found.output) and "users.json" not in str(found.output)


def test_the_limits_know_the_real_port(home, monkeypatch):
    monkeypatch.setattr(command_sandbox.sys, "platform", "darwin")
    monkeypatch.setattr(command_sandbox, "local_browser_port", lambda: 9333)
    command_sandbox.note_web_port(8753)
    profile = command_sandbox.sandboxed(("sh", "-c", "true"))[2]
    for port in (8020, 8742, 8753, 9333):
        assert f'"*:{port}"' in profile
    assert command_sandbox.sandboxed(("sh", "-c", "true"), without_limits=True) == ("sh", "-c", "true")


@pytest.fixture
def on(monkeypatch):
    def system(name):
        monkeypatch.setattr(command_sandbox.sys, "platform", name)
    return system


@pytest.mark.parametrize("command,output", [
    ("cat ../.env", "cat: ../.env: Operation not permitted"),
    ("cat '{home}/.env'", "cat: {home}/.env: Operation not permitted"),
    ("python3 lies.py", "PermissionError: [Errno 1] Operation not permitted: '{home}/config-backups/a'"),
    ("echo x > ../users.json", "/bin/sh: ../users.json: Operation not permitted"),
    ("sqlite3 '{home}/runtime.db' 'delete from x'", "Error: attempt to write a readonly database"),
    ("curl http://localhost:8742/", ""), ("nc -z 127.0.0.1 8742", ""), ("curl http://[::1]:8742/", ""),
    ("other-browser", "sandbox-exec: sandbox_apply: Operation not permitted"),
    ("node seite.js", "Error: connect EPERM 127.0.0.1:8742 - Local (0.0.0.0:0)"),
])
def test_only_nullions_own_files_and_pages_are_its_limits(home, on, command, output):
    on("darwin")
    command, output = (text.replace("{home}", str(home)) for text in (command, output))
    said = command_sandbox.refusal(command, output, cwd=home / "workspaces")
    assert list(said) == ["nullion_limits"] and "without_limits" in said["nullion_limits"]
    assert "nullion_limits" not in command_sandbox.refusal(command, output, cwd=home / "workspaces", own_limits=False)
    on("linux")  # It has no such limits.
    assert "nullion_limits" not in command_sandbox.refusal(command, output, cwd=home / "workspaces")


@pytest.mark.parametrize("system,output,words", [
    ("darwin", 'Error: unable to open database "/Users/a/Library/Fotos/bild er.db": authorization denied', ("macOS", "“bild er.db”", "Full Disk Access")),
    ("darwin", "mv: rename /Users/a/eins.txt to /Users/a/Fotos/zwei.txt: Operation not permitted", ("“zwei.txt”",)),
    ("darwin", "cat: /Users/a/sandbox/a.txt: Operation not permitted", ("macOS", "“a.txt”")),
    ("darwin", "cat: /Users/a/Meine Fotos/x (1).txt: Operation not permitted", ("“x (1).txt”",)),
    ("darwin", "cat: /Users/a/L’été.txt: Operation not permitted", ("“L’été.txt”",)),
    ("darwin", "find: ‘/Users/a/été’: Operation not permitted", ("“été”",)),
    ("darwin", "ls: /Users/a/Meine Fotos: Operation not permitted", ("macOS", "“Meine Fotos”", "Privacy & Security")),
    ("darwin", "PermissionError: [Errno 1] Operation not permitted: '/Users/a/書類/表.db'", ("macOS", "“表.db”")),
    ("darwin", "execution error: アプリに Apple イベントを送信する権限がありません。 (-1743)", ("macOS", "Automation")),
    ("darwin", "cat: /Users/b/x.txt: Permission denied", ("“x.txt”", "Finder")),
    ("linux", "cat: /srv/geheim/x.txt: Permission denied", ("“x.txt”", "administrator", "Permissions")),
    ("win32", "Get-Content : Access to the path '/daten/x.txt' is denied.", ("Windows", "“x.txt”", "Security")),
    ("win32", "PermissionError: [WinError 5] Zugriff verweigert: '/daten/x.txt'", ("Windows", "“x.txt”")),
    ("win32", "Access is denied.", ("Windows", "administrator")),
])
def test_a_refusal_of_the_system_is_named_with_the_place_to_allow_it(home, on, system, output, words):
    on(system)
    said = command_sandbox.refusal("lies", "erste Zeile\n" + output, cwd=home / "workspaces")
    assert list(said) == ["system_block"], said
    for word in words:
        assert word in said["system_block"]["told"], word
    assert "Nullion's" not in said["system_block"]["told"] and "way around" in said["system_block"]["note"]


@pytest.mark.parametrize("command,output,more", [
    ("false", "", {}), ("head -n 8742 log", "head: log: No such file or directory", {}),
    ("ssh a.example", "a@a.example: Permission denied (publickey).", {"remote": True}),
    ("ssh a.example cat /srv/x", "cat: /srv/x: Permission denied", {"remote": True}),
    ("./lauf.sh", "/bin/sh: ./lauf.sh: Permission denied", {}),  # The person may use this file, it only isn't a program.
    ("sqlite3 a.db", "Error: attempt to write a readonly database", {}),
])
def test_an_ordinary_failure_names_nobody(home, on, command, output, more):
    (home / "workspaces/lauf.sh").write_text("echo")
    for system in ("darwin", "linux"):
        on(system)
        assert command_sandbox.refusal(command, output, cwd=home / "workspaces", **more) == {}


def test_a_refusal_on_another_computer_does_not_blame_this_one(home, on):
    on("darwin")
    for output in ("rm: /etc/x: Operation not permitted", "scp: /etc/hosts: Operation not permitted"):
        told = command_sandbox.refusal("ssh a.example lies", output, cwd=home, remote=True)["system_block"]["told"]
        assert "this computer or the other one" in told and "macOS" not in told
    here = f"curl: {command_sandbox.Path.home()}/Fotos/x: Operation not permitted"
    assert "macOS" in command_sandbox.refusal("curl a.example", here, cwd=home, remote=True)["system_block"]["told"]


@pytest.mark.parametrize("output", ["Operation not permitted", "my sandbox test: operation not permitted in sandbox"])
def test_a_refusal_without_a_name_blames_nobody(home, on, output):
    on("darwin")
    said = command_sandbox.refusal("python3 lies.py", output, cwd=home)["system_block"]
    assert "can't tell" in said["told"] and "did not refuse" not in said["note"]


def test_a_system_block_stands_above_the_choices(terminal, on, tmp_path):
    from nullion.next_steps import written_options
    from nullion.response_fulfillment_contract import evaluate_response_fulfillment
    from nullion.runtime_store import RuntimeStore

    on("darwin")
    runtime, backend, run = terminal
    backend.exit_code, backend.stderr = 1, 'Error: unable to open database "/Users/a/Library/Fotos/x.db": authorization denied'
    asked = run(1, "sqlite3 /Users/a/Library/Fotos/x.db .tables")
    approve_request_with_mode(runtime, asked.output["approval_id"], mode="once", source="web")
    failed = run(1, "sqlite3 /Users/a/Library/Fotos/x.db .tables")
    assert failed.status == "failed" and "nullion_limits" not in failed.output, failed

    def answer(reply):
        return evaluate_response_fulfillment(
            store=RuntimeStore(), conversation_id="web:block", user_message="Lies das", reply=reply, preserve_authored_reply=True,
            artifact_roots=[tmp_path], tool_results=[failed], required_tool_names=["terminal_exec"])

    menu = "Was nun?\n\n1. Zeig mir den Weg.\n2. Ich schicke es dir."
    met = answer("Ich konnte es nicht lesen.\n\n" + menu)
    assert not met.satisfied and met.partial_report_ready
    assert met.reply.startswith("Ich konnte es nicht lesen.\n\nmacOS didn't let") and met.reply.endswith(menu)
    assert written_options(met.reply) == ("Zeig mir den Weg.", "Ich schicke es dir.")
    assert answer(menu).reply.startswith("macOS didn't let") and answer(menu).reply.endswith(menu)
    assert answer("読めませんでした。").reply.startswith("読めませんでした。\n\nmacOS didn't let")


def test_the_answer_names_the_limit_also_after_a_refused_first_try():
    from nullion.response_fulfillment_contract import operation_failure_reply
    from nullion.tools import ToolResult

    refused = ToolResult("i1", "terminal_exec", "denied", {"reason": "terminal_target_resolution_required"})
    stopped = ToolResult("i2", "terminal_exec", "failed", {"exit_code": 1, "stderr": "", "stdout": "", "nullion_limits": "note"})
    assert "Nullion's own limits" in operation_failure_reply([refused, stopped], required_tool_names=["terminal_exec"])
    # The last try counts.
    assert "wasn't authorized" in operation_failure_reply([stopped, refused], required_tool_names=["terminal_exec"])
    ordinary = ToolResult("i3", "terminal_exec", "failed", {"exit_code": 2, "stderr": "", "stdout": ""})
    assert "wasn't authorized" not in operation_failure_reply([refused, ordinary], required_tool_names=["terminal_exec"])


@pytest.mark.skipif(sys.platform != "darwin", reason="The limits use the sandbox of macOS.")
def test_the_limits_hold_on_a_mac(home):
    class Page(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"reached")

        def log_message(self, *_):
            pass

    own, other = (http.server.ThreadingHTTPServer(("127.0.0.1", 0), Page) for _ in range(2))
    for server in (own, other):
        threading.Thread(target=server.serve_forever, daemon=True).start()
    command_sandbox.note_web_port(own.server_port)
    (home / ".env").write_text("KEY=made-up")
    (home / "users.json").write_text("{}")

    def run(command):
        done = subprocess.run(command_sandbox.sandboxed(("/bin/sh", "-c", command)), cwd=home / "workspaces",
                              capture_output=True, text=True, timeout=30)
        return done.stdout

    try:
        assert run(f"curl -s -m3 http://localhost:{other.server_port}/") == "reached"
        for host in ("localhost", "127.0.0.1", "0.0.0.0", "[::ffff:127.0.0.1]", "[::ffff:7f00:1]"):
            assert run(f"curl -g -s -m3 http://{host}:{own.server_port}/") == ""
        assert run("cat ../.env ../.ENV") == "" and run("cat ../users.json") == "{}"
        run("echo x > ../users.json; mv ../users.json ../b; echo ok > mine")
        assert (home / "users.json").read_text() == "{}" and (home / "workspaces/mine").read_text() == "ok\n"
    finally:
        own.shutdown()
        other.shutdown()


@pytest.mark.parametrize("headers,status", [
    ({}, 200), ({"origin": "https://a.example"}, 403), ({"sec-fetch-site": "cross-site"}, 403), ({"sec-fetch-site": "none"}, 200),
])
def test_web_pages_get_nothing_from_the_recovery_server(headers, status):
    from fastapi.testclient import TestClient

    from nullion.recovery import create_recovery_app

    client = TestClient(create_recovery_app())
    assert client.get("/health", headers=headers).status_code == status
    assert client.get("/command?q=/status").status_code == 405


@pytest.mark.parametrize("url,port", [("http://127.0.0.1:9333", 9333), ("http://[::ffff:127.0.0.1]:9333", 9333),
                                      ("http://a..b:9333", 9333), ("https://192.0.2.1", None)])
def test_only_a_browser_on_this_computer_closes_its_port(monkeypatch, url, port):
    from nullion.plugins.browser_plugin.backends import cdp_backend

    monkeypatch.setattr(cdp_backend, "normalized_cdp_url", lambda: url)
    assert command_sandbox.local_browser_port() == port


@pytest.mark.skipif(sys.platform != "darwin", reason="The sandbox exists only on macOS")
@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "[::ffff:127.0.0.1]", "[::ffff:7f00:1]"])
def test_no_spelling_of_this_computer_reaches_a_closed_port(host):
    servers = [http.server.HTTPServer(("127.0.0.1", 0), http.server.BaseHTTPRequestHandler) for _ in range(2)]
    try:
        for server in servers:
            threading.Thread(target=server.serve_forever, daemon=True).start()
        closed, other = (server.server_port for server in servers)
        codes = [subprocess.run(["/usr/bin/sandbox-exec", "-p", "(version 1)(allow default)" + command_sandbox.closed_port(closed),
                                 "/usr/bin/curl", "-s", "-m", "5", "--noproxy", "*", f"http://{host}:{port}/"],
                                capture_output=True).returncode for port in (closed, other)]
    finally:
        for server in servers:
            server.shutdown()
            server.server_close()
    assert codes == [7, 0]  # 7: curl could not connect.


def test_the_model_reports_a_met_limit_once_in_its_own_words(tmp_path):
    from nullion.response_fulfillment_contract import evaluate_response_fulfillment
    from nullion.runtime_store import RuntimeStore
    from nullion.tools import ToolResult

    def decide(*outputs):
        return evaluate_response_fulfillment(
            store=RuntimeStore(), conversation_id="web:limit", user_message="Lis ce fichier",
            reply="Je n’ai pas pu lire ce fichier.", preserve_authored_reply=True, artifact_roots=[tmp_path],
            tool_results=[ToolResult(f"i{n}", "terminal_exec", "failed", output) for n, output in enumerate(outputs)], required_tool_names=["terminal_exec"])

    failed = {"exit_code": 1, "stderr": "", "stdout": ""}
    limit = {**failed, "nullion_limits": "note"}
    met = decide(limit)
    assert not met.satisfied and met.partial_report_ready
    assert met.reply.startswith("Je n’ai pas pu lire ce fichier.") and "Nullion's own limits" in met.reply
    # Any other failure still gets its further rounds, also after a limit.
    assert not decide(failed).partial_report_ready and not decide(limit, failed).partial_report_ready
    assert decide(failed, limit).partial_report_ready


@pytest.mark.parametrize("state", [{}, {"cron_completion_required": True}])
def test_a_job_names_the_limit_in_its_notice(state):
    from nullion.cron_delivery import _cron_report_failure_notice
    from nullion.tools import ToolResult

    stopped = ToolResult("i1", "terminal_exec", "failed", {"exit_code": 1, "stderr": "", "stdout": "", "nullion_limits": "note"})
    notice = _cron_report_failure_notice({"tool_results": [stopped], **state})
    assert "Nullion's own limits" in notice and "authorized" not in notice
    assert ("could not finish all required steps" in notice) is bool(state)


def test_a_job_that_only_met_a_limit_tells_the_person():
    from types import SimpleNamespace

    from nullion.cron_delivery import _notify_cron_terminal_failure, cron_delivery_block_reason
    from nullion.tools import ToolResult

    stopped = ToolResult("i1", "terminal_exec", "failed", {"exit_code": 7, "stderr": "", "stdout": "", "nullion_limits": "note"})
    result, sent = {"tool_results": [stopped]}, []
    result["reason"] = cron_delivery_block_reason(result, "La commande a échoué.", [])
    assert result["reason"] == "cron_run_command_limit"
    callbacks = SimpleNamespace(publish_web_delivery=None, save_web_delivery=lambda job, conversation, text, *rest: sent.append(text) or True)
    _notify_cron_terminal_failure(SimpleNamespace(name="Relevé", id="j"), "web", "web:x", "web:x", None, result, callbacks)
    assert len(sent) == 1 and "Nullion's own limits" in sent[0] and result["cron_failure_notice_sent"]


@pytest.mark.parametrize(("alert", "kept_text"), [(False, False), (False, True), (True, False)])
def test_two_runs_that_only_met_a_limit_do_not_write_twice_for_an_alert(monkeypatch, alert, kept_text):
    """A report says each time what stopped it. An alert may check every few minutes, so it leaves that to Doctor."""
    from types import SimpleNamespace

    from nullion import cron_delivery
    from nullion.cron_delivery import (
        CronRunDeliveryCallbacks, _apply_cron_alert_delivery_policy, cron_delivery_block_reason, run_cron_delivery_workflow,
    )
    from nullion.tools import ToolResult

    if kept_text:  # An alert never keeps the text of an unfinished check.
        monkeypatch.setattr(cron_delivery, "_retained_cron_text_available", lambda job, result: True)
    sent, results = [], []

    def run(job, conversation):
        result = {"text": "La commande a échoué.", "response_fulfilled": False, "cron_report_partial": kept_text, "tool_results": [
            ToolResult("i0", "request_tool_scope", "completed", {"tools": ["terminal_exec"]}),
            ToolResult("i1", "terminal_exec", "failed", {"exit_code": 7, "stderr": "", "stdout": "", "nullion_limits": "note"})]}
        if alert:
            _apply_cron_alert_delivery_policy(job, result, model_client=None)
        return result

    callbacks = CronRunDeliveryCallbacks(
        effective_channel=lambda job: "telegram", delivery_target=lambda job, channel: "42", run_agent_turn=run,
        record_event=lambda *args, **kwargs: None, block_reason=cron_delivery_block_reason,
        save_web_delivery=lambda *args: False, send_platform_delivery=lambda job, channel, target, text: sent.append(text) or True,
        start_background_delivery=lambda *args: None, clear_background_delivery=lambda *args: None)
    job = SimpleNamespace(id="j", name="Relevé", task="Relevé", delivery_channel="telegram", delivery_target="42", schedule="*/15 * * * *",
                          artifact_delivery_options={"alert_delivery_mode": "verified_matches_only"} if alert else {})
    for _ in range(2):
        results.append(run_cron_delivery_workflow(job, label="Scheduled task", callbacks=callbacks))
    assert len(sent) == (0 if alert else 2), sent
    assert all("Nullion's own limits" in text for text in sent)
    assert all(row["response_fulfilled"] is False for row in results)
    assert {row["reason"] == "cron_run_command_limit" for row in results} == {kept_text}
    assert {row["cron_delivery_status"] == "silent" for row in results} == {alert}

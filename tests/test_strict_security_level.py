"""Strict asks before an existing file changes and before each command. Balanced and Relaxed stay as they are."""
import json
import zipfile

import pytest

from nullion import preferences
from nullion.approval_decisions import approve_request_with_mode
from nullion.approval_display import always_allowed_command, approval_display_from_request
from nullion.approvals import create_permission_grant
from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import (
    TerminalBackendDescriptor, TerminalExecutionResult, ToolExecutor, ToolInvocation, ToolSideEffectClass,
    create_plugin_tool_registry, register_media_plugin, register_workspace_plugin,
)


class Backend:
    def __init__(self):
        self.ran = []

    def describe(self):
        return TerminalBackendDescriptor(mode="test", attested_capabilities=(), metadata={})

    def run(self, command, *, cwd, timeout, policy, shell=None):
        self.ran.append(command)
        return TerminalExecutionResult(exit_code=0, stdout="", stderr="")


@pytest.fixture
def nullion(tmp_path, monkeypatch):
    work = tmp_path / "work"
    work.mkdir()
    for name in ("NULLION_HOME", "NULLION_DATA_DIR", "NULLION_WORKSPACE_STORAGE_ROOT"):
        monkeypatch.setenv(name, str(tmp_path / name))
    monkeypatch.delenv("NULLION_ENV_FILE", raising=False)
    monkeypatch.setattr(preferences, "_PREFS_PATH", tmp_path / "preferences.json")

    class Nullion:
        runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
        backend = Backend()
        folder = work
        registry = create_plugin_tool_registry(workspace_root=work, allowed_roots=[work], terminal_executor_backend=backend)
        count = 0

        def set(self, **saved):
            preferences._PREFS_PATH.write_text(json.dumps(saved))

        def run(self, tool, arguments, *, request="turn-1", principal="web:1", flow=None):
            self.count += 1
            return ToolExecutor(store=self.runtime.store, registry=self.registry).invoke(ToolInvocation(
                f"call-{self.count}", tool, principal, arguments, capsule_id=request, flow_context=flow))

        def card(self, result):
            assert result.status == "denied" and result.output["requires_approval"] is True, result
            return self.runtime.store.get_approval_request(result.output["approval_id"])

        def answer(self, result, mode):
            approve_request_with_mode(self.runtime, self.card(result).approval_id, mode=mode, source="web")

    register_workspace_plugin(Nullion.registry, workspace_root=work, allowed_roots=[work])
    register_media_plugin(Nullion.registry, image_generator=lambda prompt, path, size: {"path": path})
    return Nullion()


LEVELS = [{"approval_strictness": "balanced", "sentinel_risk_level": 4}, {"approval_strictness": "relaxed", "sentinel_risk_level": 7},
          {"approval_strictness": "balanced", "sentinel_risk_level": 4, "auto_mode": False},
          {"approval_strictness": "strict", "sentinel_risk_level": 3, "sentinel_mode": "allow_all"}, {}]
STRICT = {"approval_strictness": "strict", "sentinel_risk_level": 3}


@pytest.mark.parametrize("saved", LEVELS)
def test_the_other_levels_change_files_and_keep_the_general_yes(nullion, saved):
    nullion.set(**saved)
    target = nullion.folder / "a.txt"
    target.write_text("old")
    assert nullion.run("file_write", {"path": str(target), "content": "new"}).status == "completed"
    assert nullion.run("file_patch", {"path": str(target), "old_string": "new", "new_string": "newer"}).status == "completed"
    nullion.runtime.store.add_permission_grant(create_permission_grant(
        approval_id="old", principal_id=OPERATOR_PERMISSION_PRINCIPAL, permission="tool:terminal_exec", granted_by="operator"))
    assert nullion.run("terminal_exec", {"command": "ls"}).status == "completed"
    assert target.read_text() == "newer" and not nullion.runtime.store.list_approval_requests()
    assert json.loads(preferences._PREFS_PATH.read_text()) == saved


def test_a_new_file_and_its_correction_in_the_same_request_do_not_ask(nullion):
    nullion.set(**STRICT)
    target = nullion.folder / "new.txt"
    assert nullion.run("file_write", {"path": str(target), "content": "one"}).status == "completed"
    assert nullion.run("file_patch", {"path": str(target), "old_string": "one", "new_string": "two"}).status == "completed"
    asked = nullion.run("file_write", {"path": str(target), "content": "three"}, request="turn-2")
    assert nullion.card(asked).context["operation"] == "change" and target.read_text() == "two"
    # Without a request to belong to, nothing is remembered.
    other = nullion.folder / "other.txt"
    assert nullion.run("file_write", {"path": str(other), "content": "one"}, request=None).status == "completed"
    nullion.card(nullion.run("file_write", {"path": str(other), "content": "two"}, request=None))


def test_once_covers_one_change_and_always_covers_this_file(nullion):
    nullion.set(**STRICT)
    first, second = nullion.folder / "a.txt", nullion.folder / "b.txt"
    first.write_text("old"), second.write_text("old")
    change = {"path": str(first), "content": "new"}
    asked = nullion.run("file_write", change)
    shown = approval_display_from_request(nullion.card(asked))
    assert str(first) in shown.detail and "set to Strict" in shown.copy and "scheduled job" not in shown.copy
    assert first.read_text() == "old"
    nullion.answer(asked, "once")
    assert nullion.run("file_write", change).status == "completed" and first.read_text() == "new"
    asked = nullion.run("file_write", change)
    nullion.answer(asked, "always")
    for request in ("turn-1", "turn-2"):
        assert nullion.run("file_write", change, request=request).status == "completed"
    nullion.card(nullion.run("file_write", {"path": str(second), "content": "new"}))
    assert second.read_text() == "old"
    link = nullion.folder / "link.txt"
    link.symlink_to(second)
    assert nullion.card(nullion.run("file_write", {"path": str(link), "content": "new"})).context["target"] == str(second.resolve())


@pytest.mark.parametrize("mode", ["once", "always"])
def test_a_yes_to_reading_is_no_yes_to_changing(nullion, tmp_path, mode):
    from nullion.runtime_persistence import load_runtime_store

    nullion.set(**STRICT)
    outside = tmp_path / "outside.txt"
    outside.write_text("old")
    change = ("file_write", {"path": str(outside), "content": "new"})
    nullion.answer(nullion.run("file_read", {"path": str(outside)}), mode)
    asked = nullion.run(*change, request="turn-2")
    assert nullion.card(asked).context["operation"] == "write" and outside.read_text() == "old"
    # The Permissions page closes cards that a saved yes already covers. This one it must leave open.
    assert nullion.runtime.reconcile_effectively_approved_pending_approvals() == []
    assert nullion.card(asked).status.value == "pending"
    # The reading permission is still open. The new yes counts beside it and survives a restart.
    nullion.answer(asked, mode)
    nullion.runtime.checkpoint(force=True)
    saved = load_runtime_store(nullion.runtime.checkpoint_path).list_boundary_policy_rules()
    assert sorted(rule.operation for rule in saved) == (["read", "write"] if mode == "always" else [])
    assert nullion.run(*change, request="turn-2").status == "completed" and outside.read_text() == "new"


def test_a_waiting_card_about_reading_never_turns_into_one_about_changing(nullion, tmp_path):
    outside = tmp_path / "outside.txt"
    outside.write_text("old")
    nullion.set(**STRICT)
    read = nullion.card(nullion.run("file_read", {"path": str(outside)}))
    write = nullion.card(nullion.run("file_write", {"path": str(outside), "content": "new"}))
    assert read.approval_id != write.approval_id
    assert nullion.runtime.store.get_approval_request(read.approval_id).context["operation"] == "read"


@pytest.mark.parametrize("mode", ["once", "always"])
def test_a_yes_to_writing_outside_asks_only_once(nullion, tmp_path, mode):
    nullion.set(**STRICT)
    outside = tmp_path / "outside.txt"
    outside.write_text("old")
    change = ("file_write", {"path": str(outside), "content": "new"})
    asked = nullion.run(*change)
    assert nullion.card(asked).context["operation"] == "write"
    nullion.answer(asked, mode)
    assert nullion.run(*change).status == "completed" and outside.read_text() == "new"


def test_a_lasting_yes_without_a_known_question_asks_again_on_strict(nullion):
    """A permission from before the question was saved with it."""
    from dataclasses import replace

    nullion.set(**STRICT)
    target = nullion.folder / "a.txt"
    target.write_text("old")
    change = ("file_write", {"path": str(target), "content": "new"})
    nullion.answer(nullion.run(*change), "always")
    rule, = nullion.runtime.store.list_boundary_policy_rules()
    nullion.runtime.store.add_boundary_policy_rule(replace(rule, operation=None))
    nullion.card(nullion.run(*change))


def test_a_saved_no_counts_for_its_folder_only(nullion):
    from datetime import UTC, datetime, timedelta

    from nullion.policy import GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind, BoundaryPolicyRule, PolicyMode

    nullion.set(**STRICT)
    target = nullion.folder / "a.txt"
    target.write_text("old")
    change = ("file_write", {"path": str(target), "content": "new"})
    past = datetime.now(UTC) - timedelta(days=1)

    def rule(name, mode, selector, **more):
        nullion.runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            name, GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.FILESYSTEM_ACCESS, mode, selector, "operator", past, operation="write", **more))

    rule("elsewhere", PolicyMode.DENY, "/elsewhere/*")
    rule("everything", PolicyMode.ALLOW, "*")
    rule("ended", PolicyMode.ALLOW, str(target.resolve()), expires_at=past)
    nullion.card(nullion.run(*change))
    rule("here", PolicyMode.DENY, f"{nullion.folder.resolve()}/*")
    assert nullion.run(*change).output["reason"] == "boundary_denied" and target.read_text() == "old"


def test_a_failed_patch_does_not_ask(nullion):
    nullion.set(**STRICT)
    target = nullion.folder / "a.txt"
    target.write_text("old")
    assert nullion.run("file_patch", {"path": str(target), "old_string": "x", "new_string": "y"}).status == "failed"
    assert not nullion.runtime.store.list_approval_requests()


def test_every_file_tool_asks_before_it_replaces_a_file(nullion):
    nullion.set(**STRICT)
    folder = nullion.folder
    source = folder / "source.txt"
    source.write_text("words")
    with zipfile.ZipFile(folder / "in.zip", "w") as archive:
        archive.writestr("one.txt", "1")
    for name in ("d.docx", "d.html", "d.pdf", "s.xlsx", "s.csv", "p.pptx", "out.zip", "list.csv", "list.json", "i.svg"):
        (folder / name).write_bytes(b"old")
    calls = [
        ("document_create", {"title": "T", "paragraphs": ["p"], "output_path": str(folder / "d.docx")}, "d.docx"),
        ("document_create", {"title": "T", "paragraphs": ["p"], "output_path": str(folder / "d.html")}, "d.html"),
        ("document_create", {"title": "T", "paragraphs": ["p"], "output_path": str(folder / "d.pdf")}, "d.pdf"),
        ("pdf_create", {"title": "T", "text_pages": ["p"], "output_path": str(folder / "d.pdf")}, "d.pdf"),
        ("spreadsheet_create", {"columns": ["A"], "rows": [{"A": "1"}], "output_path": str(folder / "s.xlsx")}, "s.xlsx"),
        ("spreadsheet_create", {"columns": ["A"], "rows": [{"A": "1"}], "output_path": str(folder / "s.csv")}, "s.csv"),
        ("presentation_create", {"title": "T", "slides": [{"title": "S", "bullets": ["b"]}],
                                 "output_path": str(folder / "p.pptx")}, "p.pptx"),
        ("archive_create", {"source_paths": [str(source)], "output_path": str(folder / "out.zip")}, "out.zip"),
        # Without a working image model the picture becomes i.svg.
        ("image_generate", {"prompt": "x", "output_path": str(folder / "i.png")}, "i.svg"),
        ("archive_extract", {"path": str(folder / "in.zip"), "output_dir": str(folder / "opened"),
                             "manifest_output_path": str(folder / "list.xlsx")}, "list.csv"),
    ]
    for tool, arguments, name in calls:
        result = nullion.run(tool, arguments)
        assert result.status == "denied", (tool, name, result)
        assert nullion.card(result).context["target"] == str((folder / name).resolve()), (tool, name)
        assert (folder / name).read_bytes() == b"old", (tool, name)
    assert not (folder / "opened").exists()


def test_two_files_of_one_call_need_both_answers_and_then_it_runs(nullion):
    nullion.set(**STRICT)
    folder = nullion.folder
    with zipfile.ZipFile(folder / "in.zip", "w") as archive:
        archive.writestr("one.txt", "1")
    for name in ("list.csv", "list.json"):
        (folder / name).write_text("old")
    call = ("archive_extract", {"path": str(folder / "in.zip"), "output_dir": str(folder / "opened"),
                                "manifest_output_path": str(folder / "list.xlsx")})
    for _ in range(2):
        nullion.answer(nullion.run(*call), "once")
    assert nullion.run(*call).status == "completed"
    assert (folder / "list.csv").read_text() != "old"


def test_a_new_tool_that_writes_has_to_be_named_here(nullion):
    """If it writes to a path chosen by the model, it calls `ask_before_change` and gets a line in the test above."""
    asks = {"archive_create", "archive_extract", "document_create", "file_download", "file_patch", "file_write", "image_generate",
            "image_render", "pdf_create", "pdf_edit", "presentation_create", "spreadsheet_create"}
    writes_no_file_of_the_user = {"browser_image_collect", "create_live_tracker", "delete_live_tracker", "local_tool_save",
                                  "resume_live_tracker", "settings_update", "stop_live_tracker", "update_live_tracker"}
    found = {spec.name for spec in nullion.registry.list_specs() if spec.side_effect_class is ToolSideEffectClass.WRITE}
    assert found == asks | writes_no_file_of_the_user


def test_a_command_asks_although_all_commands_were_allowed_before(nullion):
    nullion.set(**STRICT)
    store = nullion.runtime.store
    general = create_permission_grant(approval_id="old", principal_id=OPERATOR_PERMISSION_PRINCIPAL,
                                      permission="tool:terminal_exec", granted_by="operator")
    store.add_permission_grant(general)
    asked = nullion.run("terminal_exec", {"command": "ls -a"})
    shown = approval_display_from_request(nullion.card(asked))
    assert "set to Strict" in shown.copy and "only this exact command" in shown.copy
    nullion.answer(asked, "always")
    for request in ("turn-1", "turn-2"):
        assert nullion.run("terminal_exec", {"command": "ls -a"}, request=request).status == "completed"
    nullion.card(nullion.run("terminal_exec", {"command": "ls"}))
    once = nullion.run("terminal_exec", {"command": "pwd"})
    nullion.answer(once, "once")
    assert [always_allowed_command(store.get_approval_request(row.output["approval_id"])) for row in (asked, once)] == ["ls -a", None]
    assert nullion.backend.ran == ["ls -a", "ls -a"]
    # The earlier yes is still saved, and it counts again on another level.
    assert store.get_permission_grant(general.grant_id).revoked_at is None
    nullion.set(**LEVELS[0])
    assert nullion.run("terminal_exec", {"command": "whoami"}).status == "completed"


def test_an_exact_yes_from_strict_covers_no_other_command_on_balanced(nullion):
    nullion.set(**STRICT)
    nullion.answer(nullion.run("terminal_exec", {"command": "ls"}), "always")
    nullion.set(**LEVELS[0])
    assert nullion.run("terminal_exec", {"command": "ls"}).status == "completed"
    nullion.card(nullion.run("terminal_exec", {"command": "pwd"}))


def test_an_open_card_from_balanced_covers_only_its_command_on_strict(nullion):
    nullion.set(**LEVELS[0])
    asked = nullion.run("terminal_exec", {"command": "ls"})
    nullion.set(**STRICT)
    again = nullion.run("terminal_exec", {"command": "ls"})
    assert again.output["approval_id"] == asked.output["approval_id"]
    nullion.answer(again, "always")
    assert nullion.run("terminal_exec", {"command": "ls"}).status == "completed"
    nullion.card(nullion.run("terminal_exec", {"command": "pwd"}))


@pytest.mark.parametrize("tool", ["file_write", "terminal_exec"])
def test_the_card_of_a_scheduled_job_says_that_the_job_waits(nullion, tool):
    nullion.set(**STRICT)
    target = nullion.folder / "a.txt"
    target.write_text("old")
    arguments = {"command": "ls"} if tool == "terminal_exec" else {"path": str(target), "content": "new"}
    asked = nullion.run(tool, arguments, flow={"scheduled_task_run": True, "cron_id": "job"})
    copy = approval_display_from_request(nullion.card(asked)).copy
    assert copy.startswith("This scheduled job waits for your answer.") and "set to Strict" in copy

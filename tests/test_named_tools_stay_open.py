"""A tool that the plan names opens in every kind of request, unless a rule that protects the person refuses it."""
import pytest

from nullion import tools as T
from nullion.tools import ToolInvocation
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence

KINDS = {
    "web": {"capabilities": ["web"], "tool_names": ["web_search"]},
    "weather": {"capabilities": ["weather"], "tool_names": ["weather_forecast"]},
    "file": {"capabilities": ["local_files"], "tool_names": ["file_search"], "artifact_extensions": []},
    "document": {"capabilities": ["local_files"], "tool_names": ["pdf_create"], "artifact_extensions": [".pdf"]},
    "job": {"capabilities": ["scheduler_mutate"], "tool_names": ["create_cron"], "scheduler_action": "mutate"},
}
NAMED = ["weather_forecast", "web_search", "browser_read_pages", "file_read", "spreadsheet_create", "pdf_create",
         "image_extract_text"]


@pytest.fixture
def registry(tmp_path):
    from nullion.plugins.browser_plugin import register_browser_tools

    registry = T.create_plugin_tool_registry(workspace_root=tmp_path)
    T.register_search_plugin(registry, web_searcher=lambda query, limit: [])
    T.register_media_plugin(registry, image_text_extractor=lambda *a: {})
    register_browser_tools(registry, model_client_getter=lambda: object())
    T.register_cron_tools(registry)
    return registry


def _plan(scoped, **arguments):
    return scoped.apply_scope_request(ToolInvocation("scope", "request_tool_scope", "web:operator", arguments))


@pytest.mark.parametrize("message", ["照片和表格", "صور وجدول", "fotos y una tabla"])
@pytest.mark.parametrize("kind", KINDS)
def test_a_named_tool_opens_in_every_kind_of_request(registry, kind, message):
    for name in NAMED:
        plan = KINDS[kind]
        for families in (plan["capabilities"], [*plan["capabilities"], "web"]):
            result, scoped = _plan(ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(current_user_message=message)),
                                   **{**plan, "capabilities": families, "tool_names": [*plan["tool_names"], name]})
            assert result.status == "completed", result
            assert scoped.can_invoke_tool(name), (kind, name)
            assert name in {row["name"] for row in scoped.list_tool_definitions()}


@pytest.mark.parametrize("kind", [kind for kind in KINDS])
def test_a_tool_can_still_be_named_in_the_middle_of_a_request(registry, kind):
    _, scoped = _plan(ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence()), **KINDS[kind])
    for name in NAMED:
        result, scoped = _plan(scoped, tool_names=[name])
        assert result.status == "completed" and scoped.can_invoke_tool(name), (kind, name)


def test_pictures_and_screenshots_open_without_a_document(registry):
    _, scoped = _plan(ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(current_user_message="山の写真")),
                      capabilities=["web"], tool_names=["browser_image_collect", "browser_screenshot"])
    assert scoped.can_invoke_tool("browser_image_collect") and scoped.can_invoke_tool("browser_screenshot")


def test_a_format_the_person_ruled_out_stays_closed(registry):
    _, scoped = _plan(ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence()), capabilities=["local_files"],
                      tool_names=["pdf_create", "spreadsheet_create"], excluded_artifact_extensions=[".pdf"])
    assert not scoped.can_invoke_tool("pdf_create") and scoped.can_invoke_tool("spreadsheet_create")


def test_a_website_is_worked_on_beside_a_job_only_for_a_question_of_its_own(registry):
    plan = {"capabilities": ["scheduler_mutate"], "scheduler_action": "mutate",
            "tool_names": ["create_cron", "browser_click_id", "file_download"]}
    goals = [{"id": "job", "kind": "action", "description": "工作"}]
    _, job = _plan(ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence()), **plan, required_outcomes=goals)
    result, both = _plan(ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence()), **plan,
                         required_outcomes=[*goals, {"id": "now", "kind": "fact", "description": "火车"}])
    for name in ("browser_click_id", "file_download"):
        assert not job.can_invoke_tool(name) and both.can_invoke_tool(name)
    assert result.output["required_tool_names"] == ["create_cron"]


@pytest.mark.parametrize("evidence, visible", [
    ({}, False), ({"has_attachments": True}, True), ({"context_linked": True}, True)])
def test_a_sent_file_has_its_readers_in_view_beside_the_command_line(registry, evidence, visible):
    names = {row["name"] for row in ScopedTurnToolRegistry(
        registry, evidence=TurnToolEvidence(**evidence)).list_tool_definitions()}
    assert "terminal_exec" in names
    assert ({"file_read", "archive_extract"} <= names) is visible


def test_a_started_job_opens_no_other_action_in_a_later_plan(registry):
    _, scoped = _plan(ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence()), capabilities=["scheduler_run"],
                      scheduler_action="run", tool_names=["run_cron"])
    assert scoped.can_invoke_tool("run_cron")
    # Websites open like in any other request. Buying and booking there ask for a yes of their own.
    for name, opens in (("settings_update", False), ("local_tool_run", False), ("local_tool_save", False),
                        ("weather_forecast", True), ("browser_read_pages", True), ("pdf_create", True)):
        _, later = _plan(scoped, tool_names=[name])
        assert later.can_invoke_tool(name) is opens, name

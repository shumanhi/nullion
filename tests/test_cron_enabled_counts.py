"""A list of scheduled jobs says how many of them are on, whatever part of it is shown."""
from nullion import crons
from nullion.agent_turn.context import _list_crons_preview
from nullion.scheduler_context_compaction import compact_list_crons_output_for_context
from nullion.tools import ToolInvocation, ToolRegistry, register_cron_tools


def test_enabled_jobs_are_counted_over_every_page_and_stay_in_shortened_lists(tmp_path, monkeypatch):
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    registry = ToolRegistry()
    register_cron_tools(registry)
    for at in range(18):
        crons.add_cron(f"定期 {at}", "0 9 * * *", "Aufgabe", enabled=at % 3 == 0)

    def listed(**arguments):
        result = registry.invoke(ToolInvocation("list", "list_crons", "web:operator", arguments))
        assert result.status == "completed", result
        return result.output

    counts = {"matched_count": 18, "enabled_count": 6, "disabled_count": 12}
    for output in (listed(), listed(limit=4), listed(limit=4, offset=16), listed(offset=50)):
        for view in (output, compact_list_crons_output_for_context(output), _list_crons_preview(output)):
            assert counts.items() <= view.items()
    found = listed(query="定期 3")
    assert (found["matched_count"], found["enabled_count"], found["disabled_count"]) == (1, 1, 0)

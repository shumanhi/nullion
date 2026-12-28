"""Only a table with many columns and empty cells counts as a timetable. Finished lists stay lists."""
from nullion.agent_turn.writer import opened_a_wide_table
from nullion.wide_tables import has_wide_table
from nullion.workflow_recovery import WorkflowCheckpoint, without_item_lists
from tests.test_wide_tables import TABLE, _read


def test_only_a_wide_table_with_empty_cells_counts():
    assert has_wide_table("Fahrplan\n" + TABLE + "\nHinweis")
    assert not has_wide_table("Klasse|Preis\n1|30\n2|-\n3|10") and not has_wide_table("")
    assert not has_wide_table("\n".join(["|".join("abcdefghijklm")] * 4))
    assert opened_a_wide_table([_read(TABLE)]) and not opened_a_wide_table([_read("Drei Lampen, je 10 Euro")])


def _checkpoint(**outcomes):
    checkpoint = WorkflowCheckpoint("w", "c", "g")
    checkpoint.outcomes = outcomes
    return checkpoint


def test_an_open_list_becomes_a_fact_that_keeps_its_details():
    items = {"fields": [{"id": "ab", "label": "Abfahrt", "kind": "fact"}, {"id": "preis", "label": "Preis", "kind": "fact"}]}
    row = {"kind": "fact", "required": True, "status": "pending", "description": "Züge", "itemized": items}
    done = {**row, "status": "verified", "description": "Lampen"}
    checkpoint = _checkpoint(zug=row, lampe=done, wetter={**row, "itemized": None, "description": "Wetter"})
    assert without_item_lists(checkpoint, "Züge?") and checkpoint.revision == 1
    assert "Abfahrt" in checkpoint.outcomes["zug"]["description"] and "Preis" in checkpoint.outcomes["zug"]["description"]
    assert not checkpoint.outcomes["zug"].get("itemized") and checkpoint.outcomes["lampe"] == done
    assert "wetter" in checkpoint.outcomes and not without_item_lists(checkpoint, "Züge?")

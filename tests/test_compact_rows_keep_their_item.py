"""A shortened view of a visit never shows a value whose item was left out."""

from hypothesis import given, settings, strategies as st

from nullion.source_observation_contract import compact_source_observations


def visit(names, *, price_first=False):
    rows = []
    for name in names:
        if price_first:
            rows.append({"label": "Preis", "semantic_role": "attribute", "value": "9 €", "quote": "9 €", "native_entity_index": len(rows) + 1,
                         "source_index": 0})
        rows.append({"label": "Haus", "semantic_role": "entity", "value": name, "quote": name, "source_index": 0})
        if not price_first:
            rows.append({"label": "Preis", "semantic_role": "attribute", "value": "9 €", "quote": "9 €", "native_entity_index": len(rows) - 1,
                         "source_index": 0})
    return {"result_kind": "source_observations", "report_status": "completed", "goal_status": "answered", "unknowns": [],
            "sources": [{"source_id": 0, "source_url": "https://example.test/"}], "observations": rows}


@settings(deadline=None, max_examples=60)
@given(st.lists(st.integers(1, 900), min_size=1, max_size=14), st.integers(900, 6000), st.booleans())
def test_a_value_is_left_out_with_its_item(sizes, room, price_first):
    output = visit([f"{at}" + "x" * size for at, size in enumerate(sizes)], price_first=price_first)
    view = compact_source_observations(output, max_chars=room)
    shown = {row["native_observation_index"] for row in view["observations"]}
    assert all(row["native_entity_index"] in shown for row in view["observations"] if "native_entity_index" in row)
    assert len(view["observations"]) + view.get("omitted_observation_count", 0) == len(output["observations"])


def test_a_long_name_takes_its_price_with_it_and_the_next_item_stays():
    view = compact_source_observations(visit(["A", "B" * 3000, "C"]), max_chars=3000)
    assert [row["value"] for row in view["observations"]] == ["A", "9 €", "C", "9 €"]
    assert view["omitted_observation_count"] == 2 and view["report_status"] == "partial"


def test_a_shared_text_stays_only_for_the_items_that_are_shown():
    output = visit(["A", "B" * 3000])
    output["observations"] += [{"label": "Datum", "semantic_role": "context", "value": value, "quote": value, "native_entity_indices": items, "source_index": 0}
                               for value, items in (("1. Mai", [0, 2]), ("2. Mai", [2]))]
    view = compact_source_observations(output, max_chars=3000)
    assert [(row["value"], row.get("native_entity_indices")) for row in view["observations"]] == [("A", None), ("9 €", None), ("1. Mai", [0])]
    assert view["omitted_observation_count"] == 3

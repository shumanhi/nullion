"""A phrase lookup in a saved page reaches the item's own entry and does not resend an entry it already holds."""
from hypothesis import given, settings, strategies as st
import pytest

from nullion.retained_work_context import INSPECT_TOOL, inspect_retained
from nullion.tools import ToolResult
from nullion.workflow_reasoning import merge_inspection_spans

NAMES = ("Älv", "夜の川", "The Long Field")
INTRO = "This month brings " + ", ".join(NAMES) + " and more to the library. "


def page(names=NAMES, gap=1500, field="text"):
    entries = "".join(f"\n{name}\n\nEntry {number} says what happens here. {'word ' * (gap // 5)}\nOpen\n"
                      for number, name in enumerate(names))
    return ToolResult("page", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "documents": [{"url": "https://library.test/new", field: "Menu\n" + INTRO + "x " * 300 + entries}]})


def look(source, names, *, prior=(), length=600, pointer="/documents/0/text"):
    return inspect_retained({"requests": [{"invocation_id": source.invocation_id, "json_pointer": pointer,
                                           "contains": name, "length": length} for name in names]}, [source, *prior])


def test_each_name_reaches_its_own_entry():
    windows = look(page(), NAMES)["windows"]
    for number, window in enumerate(windows):
        assert f"Entry {number} says" in window["content"]
        # The mention in the introduction stays reachable.
        other, = window["other_matches"]
        assert NAMES[number] in other["line"] and other["offset"] <= 5 + INTRO.index(NAMES[number])


def test_a_name_without_an_entry_shows_the_introduction_once():
    source = ToolResult("page", "browser_read_pages", "completed", {"documents": [{"text": INTRO + "y " * 900}]})
    first, *rest = look(source, NAMES)["windows"]
    assert first["shown_chars"] == 600
    assert all(name.casefold() in window["content"].casefold() and window["shown_chars"] <= 240
               for name, window in zip(NAMES[1:], rest, strict=True))


def test_neighbouring_entries_mostly_show_new_text():
    windows = look(page(gap=100), NAMES)["windows"]
    spans = [(row["offset"], row["offset"] + row["shown_chars"], 0) for row in windows if row["shown_chars"] > 240]
    repeated = sum(b - a for a, b, _ in spans) - sum(b - a for a, b, _ in merge_inspection_spans(spans))
    assert repeated < sum(b - a for a, b, _ in spans) / 2
    assert all(name in row["content"] for name, row in zip(NAMES, windows, strict=True))


def test_a_second_lookup_moves_on_from_what_was_read():
    source = ToolResult("page", "browser_read_pages", "completed", {"documents": [{"text":
        "Alpha is first here. " + "a " * 600 + "Later, Alpha costs 12. " + "b " * 600}]})
    output = look(source, ["Alpha"], length=300)
    assert output["windows"][0]["offset"] == 0
    prior = ToolResult("look", INSPECT_TOOL, "completed", output)
    second, = look(source, ["Alpha"], prior=[prior], length=300)["windows"]
    assert "costs 12" in second["content"]


@pytest.mark.parametrize("pointer,names,fact", [
    ("/documents/0/text", ("hall 2", "Bravo"), "Tickets cost 20 euros."), ("/links", ("4 December", "Bravo"), '"price": "20"'),
])
def test_a_small_earlier_window_does_not_cut_off_what_follows_it(pointer, names, fact):
    text = "Intro\n" + "a " * 300 + "\nBravo\nOpens 4 December in hall 2\nBy a new director\nTickets cost 20 euros.\n" + "z " * 900
    source = ToolResult("page", "browser_read_pages", "completed", {"documents": [{"text": text}], "links": [
        {"text": "x" * 40}, {"text": "Bravo", "date": "4 December", "hall": "2", "price": "20"}, {"text": "z" * 900}]})
    small, = look(source, names[:1], pointer=pointer, length=30)["windows"]
    prior = ToolResult("look", INSPECT_TOOL, "completed", {"windows": [small]})
    again, = look(source, names[1:], pointer=pointer, length=600, prior=[prior])["windows"]
    assert fact in again["content"]


def test_a_line_split_over_two_windows_is_sent_whole():
    text = "Bravo\nTickets cost 20 euros.\n" + "z " * 900
    source = ToolResult("page", "browser_read_pages", "completed", {"documents": [{"text": text}]})
    halves = inspect_retained({"requests": [
        {"invocation_id": "page", "json_pointer": "/documents/0/text", "offset": 0, "length": 20},
        {"invocation_id": "page", "json_pointer": "/documents/0/text", "offset": 20, "length": 900},
        {"invocation_id": "page", "json_pointer": "/documents/0/text", "contains": "Bravo", "length": 600}]},
        [source], source_completed=lambda _: True)["windows"]
    assert "Tickets cost 20 euros." in halves[2]["content"]


BRAVO = "Bravo\n" + "Bravo's entry. " + "a " * 100 + "It costs 12.\n" + "b " * 1500 + "\nYou may also like\nBravo\nFooter\n" + "c " * 1500


def test_a_shown_name_does_not_hide_the_rest_of_its_entry():
    source = ToolResult("page", "browser_read_pages", "completed", {"documents": [{"text": BRAVO}]})
    first = look(source, ["Bravo"], length=150)
    assert "costs 12" not in first["windows"][0]["content"]
    second, = look(source, ["Bravo"], length=2000, prior=[ToolResult("look", INSPECT_TOOL, "completed", first)])["windows"]
    assert "costs 12" in second["content"]
    # Once all of it was shown, a skipped place is still named.
    third, = look(source, ["Bravo"], length=2000, prior=[ToolResult("look", INSPECT_TOOL, "completed", {"windows": [second]})])["windows"]
    assert 0 in [other["offset"] for other in third["other_matches"]] or third["offset"] == 0


@settings(max_examples=60, deadline=None)
@given(st.integers(0, 700), st.sampled_from([300, 600, 1000]))
def test_a_name_at_the_edge_of_another_window_still_gets_its_entry(padding, length):
    text = "Alpha\n" + "p" * padding + "\nBravo\nBravo costs 12.\n" + "z " * 900
    source = ToolResult("page", "browser_read_pages", "completed", {"documents": [{"text": text}]})
    windows = look(source, ["Alpha", "Bravo"], length=length)["windows"]
    assert any("Bravo costs 12." in window["content"] for window in windows)


@settings(max_examples=80, deadline=None)
@given(st.integers(5, 160), st.sampled_from([200, 300, 440, 700]), st.lists(st.integers(0, 11), min_size=2, max_size=5, unique=True),
       st.booleans())
def test_a_shorter_window_never_cuts_a_fact_that_a_full_one_held(words, length, chosen, as_json):
    rows = [{"date": f"December {n + 1}, 2026", "text": f"Film {n:02}", "url": f"https://a.test/{'q' * words}/{n}"} for n in range(12)]
    source = ToolResult("page", "browser_read_pages", "completed", {
        "links": rows, "documents": [{"text": "\n".join(f"{r['text']}\n{r['date']} {'word ' * (words // 5)}" for r in rows)}]})
    pointer = "/links" if as_json else "/documents/0/text"
    names = [rows[n]["text"] for n in chosen]
    together = [window["content"] for window in look(source, names, pointer=pointer, length=length)["windows"]]
    for name, row in zip(names, map(rows.__getitem__, chosen), strict=True):
        alone, = look(source, [name], pointer=pointer, length=length)["windows"]
        facts = [f'"date": "{row["date"]}"', f'"text": "{row["text"]}"'] if as_json else [f'{row["text"]}\n', f'{row["date"]} ']
        for fact in facts:
            assert fact not in alone["content"] or any(fact in content for content in together), (fact, together)


@pytest.mark.parametrize("wording", ["Alpha", "ALPHA"])
def test_a_json_value_that_is_the_name_comes_before_a_mention(wording):
    source = ToolResult("page", "browser_read_pages", "completed", {"links": [
        {"text": "All about Alpha and others", "url": "https://a.test/1"}, *({"text": f"n{i}", "url": "x"} for i in range(80)),
        {"text": wording, "url": "https://a.test/alpha"}]})
    window, = look(source, ["Alpha"], pointer="/links", length=200)["windows"]
    assert "https://a.test/alpha" in window["content"]


@settings(max_examples=60, deadline=None)
@given(st.lists(st.sampled_from(NAMES + ("Menu", "Entry", "word", "absent")), min_size=1, max_size=8),
       st.integers(1, 2000), st.integers(20, 2500))
def test_every_window_is_exact_and_contains_its_phrase(names, length, gap):
    source = page(gap=gap)
    text = source.output["documents"][0]["text"]
    windows = look(source, names, length=length)["windows"]
    assert len(windows) == len(names)
    for name, window in zip(names, windows, strict=True):
        if window.get("inspection_status"):
            assert window["inspection_status"] == "budget_exhausted" or name.casefold() not in text.casefold()
            continue
        at = window["offset"]
        assert window["content"] == text[at:at + window["shown_chars"]]
        assert name.casefold() in window["content"].casefold()
        assert window["shown_chars"] <= max(length, len(name))


def test_the_line_of_every_other_place_is_shown():
    tables = "\n".join(f"Table {number}\n" + "x " * 400 + f"\n5|Garland|{number} 10|-|{number} 45\n" for number in range(4))
    source = ToolResult("page", "browser_read_pages", "completed", {"documents": [{"text": tables}]})
    window, = look(source, ["Garland"], length=300)["windows"]
    lines = {other["line"]: other["offset"] for other in window["other_matches"]}
    assert len(lines) == 3
    assert all(tables[at:].startswith(line) and line.startswith("5|Garland|") for line, at in lines.items())

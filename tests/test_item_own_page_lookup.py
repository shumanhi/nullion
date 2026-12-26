"""A finished list opens an item's own unread page for a wanted fact, and otherwise stops."""
from types import SimpleNamespace

from hypothesis import given, settings, strategies as st

from nullion.agent_turn.discovery import _named_unopened_pages
from nullion.tools import ToolResult

NAMES = ("Älv", "夜の川", "The Long Field")
LABELS = st.sampled_from(NAMES + ("The Long Field: Part Two", "Add Älv to cart", "Log out of 夜の川", "THE LONG  FIELD", "Älvsborg", ""))


def listing(rows):
    return ToolResult("list", "browser_read_pages", "completed", {"result_kind": "browser_page_collection", "documents": [
        {"url": "https://list.test/", "text": "\n".join(NAMES), "links": [{"text": label, "url": url} for label, url in rows]}]})


def item(name):
    return SimpleNamespace(presentation=SimpleNamespace(title=name))


@settings(deadline=None, max_examples=80)
@given(st.lists(st.tuples(LABELS, st.sampled_from("abcdef"), st.booleans()), max_size=8, unique_by=lambda row: row[1]),
       st.sampled_from(["fact", "source_link"]))
def test_only_an_unread_page_that_names_the_item_is_opened(rows, kind):
    links = [(label, f"https://list.test/{path}") for label, path, _ in rows]
    unread = {f"https://list.test/{path}" for _, path, new in rows if new}
    field = {"id": "day", "kind": kind}
    found = list(_named_unopened_pages([(item(name), field) for name in NAMES], [listing(links)], unread))
    assert kind == "fact" or not found
    for owner, _, url in found:
        name = owner.presentation.title
        label = next(label for label, link in links if link == url)
        # A label that only mentions the item could be an action or another item.
        assert url in unread and label.casefold().split() == name.casefold().split()
    assert len({url for *_, url in found}) == len(found)
    if kind == "fact":
        named = {name for name in NAMES if any(url in unread and label.casefold().split() == name.casefold().split()
                                              for label, url in links)}
        assert {owner.presentation.title for owner, *_ in found} == named

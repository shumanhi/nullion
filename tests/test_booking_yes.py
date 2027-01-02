"""What one yes for a whole booking covers, checked on a read page without a browser."""
import time

import pytest

from nullion.plugins.browser_plugin.booking_yes import agree, changed, ticking

URL = "https://salon.test/checkout"
HELD = {"why": "says_so", "control": "Book", "place": "f/b:0"}
BOOK = {**HELD, "amounts": ["$45.00"], "places": ["t", "m", "k"]}
TERMS = [{"kind": "place", "text": "Lantern Cuts"}, {"kind": "time", "text": "1:00 PM"}, {"kind": "total", "text": "$45"}]


def page(clock="9:58", more=(), **parts):
    texts = {"h": "Lantern Cuts", "t": "Sat, Jan 9 at 1:00 PM", "m": "Total $45.00", "k": f"Held for {clock}", **parts.pop("texts", {})}
    rows = [{"place": place, "text": text} for place, text in texts.items()] + [{"place": "n", "text": "Ana", "label": "Name"}]
    return {"places": [*rows, *more], "choices": [], "boxes": [], "truncated": False, "empty": [{"place": "note", "label": "Note"}],
            "last": [{**BOOK, "places": [*BOOK["places"], *(row["place"] for row in more)]}], **parts}


def agreed():
    made, missing = agree("tab", page(), URL, HELD, TERMS, ticking(page("9:59"), page()))
    assert made and not missing
    made.until = time.monotonic() + 60
    return made


@pytest.mark.parametrize("now,last,reason", [
    (page("7:01"), True, None), (page(texts={"m": "Total $55.00"}), False, "amounts_changed"),
    (page(texts={"t": "Sat, Jan 9 at 2:00 PM"}), False, "shown_changed"), (page(texts={"k": "No refund"}), True, "shown_changed"),
    (page(empty=[{"place": "note", "label": "Note"}, {"place": "mail", "label": "Mail"}]), True, "new_details"), (page(empty=[{"place": "note", "label": "Note"}, {"place": "mail", "label": "Mail"}]), False, None),
    (page(more=[{"place": "x", "text": "b@b.test", "label": "Mail"}]), False, "new_details"),
    (page(more=[{"place": "x", "text": "A late fee applies"}]), True, "new_text"),
    (page(boxes=[{"place": "b", "checked": True, "required": False}]), False, "boxes_changed"),
    (page(choices=[{"place": "c", "selected": None}]), False, "choice_changed"),
    (page(last=[]), True, "button_changed"), (page(last=[]), False, None),
    (page(last=[{**BOOK, "place": "f/b:1"}]), True, "button_changed"), (page(truncated=True), False, "page_not_read"), (None, False, "page_not_read"),
])
def test_a_yes_ends_when_the_page_says_something_else(now, last, reason):
    assert changed(agreed(), now, URL, last=last) == reason


def test_a_yes_ends_by_time_by_site_and_by_too_many_presses():
    late, often = agreed(), agreed()
    late.until, often.between = 0, 4
    assert changed(late, page(), URL, last=True) == "time_over" and changed(often, page(), URL, last=False) == "too_many_presses"
    assert changed(agreed(), page(), "https://other.test/", last=True) == "another_site"
    never = agreed()
    never.until = None  # The person has not said yes.
    assert changed(never, page(), URL, last=True) == "time_over"


def test_a_yes_ends_when_the_page_pressed_by_itself_or_was_replaced():
    for watch, reason in (({"live": True, "held": False}, None), ({"live": True, "held": True}, "pressed_later"),
                          ({"live": False}, "not_watched"), (None, "not_watched")):
        made = agreed()
        made.watched = True
        assert changed(made, page(), URL, watch, last=True) == reason


def card(now, *terms, clocks=None, held=HELD):
    return agree("tab", now, URL, held, [{"kind": kind, "text": text} for kind, text in terms], clocks)


def test_only_what_the_page_shows_gets_on_the_card():
    assert card(page(), ("total", "$46")) == (None, ["$46"])
    # A total has to be an amount, and a running clock is no time of a booking.
    assert card(page(), ("total", "Lantern Cuts"))[1] == ["Lantern Cuts"]
    assert card(page(), ("time", "9:58"), clocks={"k": [0]})[1] == ["9:58"]
    assert card(page(last=[]), ("place", "Lantern")) == (None, [])
    # Two buttons with the same words are two buttons. Only the one that was held counts.
    two = page(last=[BOOK, {**BOOK, "place": "f/b:1"}])
    assert card(two, ("place", "Lantern"), held={"why": "checkout_page", "control": "Guest"})[0] is None
    assert card(two, ("place", "Lantern"))[0].press["place"] == "f/b:0"


def test_only_the_clock_that_runs_may_go_on():
    def table(hour, left):
        return page(texts={"k": f"Your table at {hour} is held for {left}"})

    clocks = ticking(table("19:00", "4:59"), table("19:00", "4:58"))
    assert clocks == {"k": [1]}
    made, _ = card(table("19:00", "4:58"), ("place", "Lantern"), clocks=clocks)
    made.until = time.monotonic() + 60
    assert changed(made, table("19:00", "3:10"), URL, last=True) is None
    assert changed(made, table("20:00", "3:10"), URL, last=True) == "shown_changed"


def test_the_card_names_everything_that_the_yes_covers():
    text = "Terms. " + "Nothing special here. " * 30 + "A late fee of $19.00 applies."
    now = page(more=[{"place": "x", "text": text}], boxes=[{"place": "b", "text": "Travel insurance", "checked": True, "required": False}],
               choices=[{"place": "c", "text": "Express", "group": "Delivery", "selected": True, "seen": True}])
    lines = "\n".join(card(now, ("place", "Lantern Cuts"))[0].lines)
    for shown in ("Ticked: Travel insurance", "Chosen: Delivery: Express", "late fee of $19.00", "$45.00", "Name: Ana",
                  "No total was named here", "No cancellation rule was named here"):
        assert shown in lines, lines
    assert card(page(boxes=[{"place": "b", "text": "x", "cut": True, "checked": False, "required": False}]), ("place", "Lantern"))[0] is None


def test_page_text_has_no_formatting():
    now = page(texts={"h": "[Free](https://evil.test) ~~non-refundable~~ **x** ![x](https://evil.test/a.png) MEDIA:/etc/x"})
    lines = "\n".join(card(now, ("place", "non-refundable"))[0].lines)
    assert not any(part in lines for part in ("~~", "**", "](", "://", "MEDIA:/")), lines


@pytest.mark.parametrize("text,inside", [
    ("Fee $15 for 1 guest", ["1"]), ("Late cancellation costs $250 within 2 days", ["2"]), ("$1 for 1 guest", ["1 guest", "1"])])
@pytest.mark.parametrize("beside", [True, False])
def test_a_number_in_a_box_of_its_own_leaves_the_amount_around_it_whole(text, inside, beside):
    more = [{"place": "x", "text": text}, *({"place": f"x/s:{at}", "text": part} for at, part in enumerate(inside))]
    now = page(more=more) if beside else page(more=more, last=[BOOK])
    lines = card(now, ("place", "Lantern"))[0].lines
    name = "Beside the button: " if beside else "Other amounts on the page: "
    assert any(line.startswith(name) and text in line.removeprefix(name).split(" · ") for line in lines), lines


def test_a_field_named_with_an_amount_keeps_the_amount_on_the_card():
    now = page(more=[{"place": "x", "text": "Tip $5"}, {"place": "y", "text": "Note"}], empty=[{"place": "tip", "label": "Tip $5"}, {"place": "note", "label": "Note"}])
    lines = card(now, ("place", "Lantern"))[0].lines
    near = [text for line in lines if line.startswith("Beside the button: ") for text in line.removeprefix("Beside the button: ").split(" · ")]
    assert "Tip $5" in near and "Note" not in near, lines


def test_many_short_texts_share_a_line_and_each_stays_whole():
    texts = [f"Zimmer {n}: {n}0 €" for n in range(1, 13)] + ["Frühstück 9 € " + "und Abendessen " * 9]
    lines = card(page(more=[{"place": f"x{n}", "text": text} for n, text in enumerate(texts)]), ("place", "Lantern"))[0].lines
    near = [line.removeprefix("Beside the button: ") for line in lines if line.startswith("Beside the button: ")]
    assert [text for line in near for text in line.split(" · ")][-13:-1] == texts[:-1] and len(near) <= 4, lines
    assert all(len(line) <= 180 or " · " not in line for line in near), lines


def test_a_card_that_a_chat_could_split_covers_one_press_only():
    def agreed(count):
        return card(page(more=[{"place": f"x{n}", "text": f"Zimmer {n}: {n}0 €"} for n in range(100, 100 + count)]), ("place", "Lantern"))[0]

    most = next(count for count in range(1, 400) if agreed(count) is None) - 1
    letters = sum(map(len, agreed(most).lines))
    assert 2900 < letters <= 3000 and len(agreed(most).lines) < 40 and agreed(most + 50) is None


@pytest.mark.parametrize("chat,whole", [("web:operator", True), ("telegram:42", True), ("telegram:-42", False), ("slack:C1", False)])
def test_a_chat_that_others_read_gets_a_card_for_one_press_without_details(chat, whole):
    from types import SimpleNamespace

    from nullion.agent_turn.resources import _prepared_browser_confirmation

    kept = []
    browser = SimpleNamespace(read_agreement=lambda *_: (agreed(), []), retain_paused_sessions=lambda **_: "lease",
                              keep_agreement=lambda *row: kept.append(row))
    registry = SimpleNamespace(get_resumable_resource=lambda _: browser)
    held = SimpleNamespace(status="failed", error="held", tool_name="browser_click_id", output={
        "failure_reason": "confirmation_required", "session_id": "tab", "page_url": URL})
    state = {"conversation_id": chat, "cleanup_scope": "c", "tool_flow_context": {"browser_session_scope": "s"}, "messages": []}
    card, _ = _prepared_browser_confirmation(state, registry, [held], {"question": "Book?", "continue_label": "Book", "terms": TERMS})
    assert bool(kept) == bool(card.sections) == whole


def test_an_expired_yes_is_no_yes_for_one_press_and_another_tab_has_none():
    from types import SimpleNamespace

    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools

    seen = []

    class Backend:
        async def run_js(self, session_id, script):
            seen.append((session_id, script))
            return {"armed": True, "url": URL} if "armed: true" in script else {"held": {**HELD, "url": URL}}

    tools = BrowserTools(Backend(), BrowserSessionPool(), BrowserPolicy())
    old, new = agreed(), agreed()
    old.until = time.monotonic() - 1
    tools._agreements["old"] = old
    tools.keep_agreement("new", "tab", new)
    asked = SimpleNamespace(flow_context={"browser_action_confirmed": "old"}, principal_id="p", invocation_id="i", tool_name="browser_click_id", arguments={})
    assert tools._open_confirmation(asked) is None
    asked.flow_context = {"browser_action_confirmed": "new"}
    result = tools._watched_press(asked, "other tab", lambda: None)
    assert result.output["failure_reason"] == "confirmation_required" and "new" in tools._agreements
    assert "const known = null" in next(script for _, script in seen if "armed: true" in script)


@pytest.mark.parametrize("whole,tab", [(True, "other tab"), (True, "tab"), (False, "tab")])
def test_a_yes_for_a_whole_booking_opens_no_held_link(whole, tab):
    from types import SimpleNamespace

    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools

    tools, link = BrowserTools(SimpleNamespace(), BrowserSessionPool(), BrowserPolicy()), "https://salon.test/cancel/7"
    asked = SimpleNamespace(flow_context={"browser_action_confirmed": "yes"}, principal_id="p", invocation_id="i", capsule_id=None,
                            tool_name="browser_navigate", arguments={"url": link, "session_id": tab})
    here = tools._session_id(asked)
    if whole:
        tools.keep_agreement("yes", here if tab == "tab" else "the tab of the booking", agreed())
    tools._held_links[tools._link_key(asked, link)] = {"url": URL, "href": link, "control": "Cancel booking", "why": "says_so"}
    tools._held_presses[here] = {"href": link, "control": "Cancel booking"}
    held = tools._held_address(asked, link)
    if not whole:
        assert held is None  # A yes for this one press opens it, as before.
        return
    assert held.output["failure_reason"] == "confirmation_required" and tools._link_key(asked, link) in tools._held_links
    assert tools._open_confirmation(asked) is None  # Trying it ends the yes.
    assert tools._held_address(asked, link) is not None


def test_only_a_watch_of_the_same_yes_counts_as_live():
    from nullion.plugins.browser_plugin.press_guard import arm_script

    between = {"url": URL, "place": "f/b:0", "shown": []}
    assert "const watched = 300 * 1000" in arm_script(between=between, watched=300)
    assert all("const watched = 0 * 1000" in script for script in (arm_script(), arm_script(script=True), arm_script(new_page=True)))


@pytest.mark.parametrize("days,more,address,said", [
    (["2027-01-09"], (), "", None),  # "Sat, Jan 9 at 1:00 PM" is a term of the card.
    (["2028-01-09"], (), "", "couldn't check Sun, Jan 9, 2028"), (["2027-01-10"], (), "", "couldn't check Sun, Jan 10, 2027"),
    (["2027-03-16", "2027-03-17"], ("Mar 16 \u2013 17, 2027",), "", None), (["2027-03-09"], ("9. M\u00e4rz 2027",), "", None),
    (["2027-03-09"], ("3/9/2027",), "", "couldn't check Tue, Mar 9, 2027"), (["2027-03-19"], ("3/19/2027",), "", None),
    (["2027-03-09"], (), "?in=2027-03-09", "Only the page's address names it"), (["2027-03-09"], ("2027-03-09",), "", None),
    ([], (), "", "No date was named here"), ([], (), "?in=2027-03-09", "No date was named here"),
    (["2027-04-25"], ("Rated 4.25 by 310 guests",), "", "couldn't check Sun, Apr 25"), (["2027-01-15"], ("1.15 miles from the center",), "", "couldn't check Fri, Jan 15"),
    (["2027-03-19"], ("3/19",), "", "couldn't check Fri, Mar 19"), (["2027-03-19"], ("19.03.2027",), "", None), (None, (), "", "No date was named here"), (["tomorrow"], (), "", "couldn't check the date")])
def test_the_card_says_which_day_the_page_does_not_show(days, more, address, said):
    now = page(more=[{"place": f"x{at}", "text": text} for at, text in enumerate(more)])
    made, missing = agree("tab", now, URL + address, HELD, TERMS, None, days)
    about = [line for line in made.lines if "couldn't check" in line or "No date" in line]
    assert not missing and (len(about) == 1 and said in about[0] if said else not about), about


def test_a_day_that_only_the_address_names_has_to_stay_there():
    made, _ = agree("tab", page(), URL + "?in=2027-03-09&out=2027-03-10", HELD, TERMS, None, ["2027-03-09", "2027-03-10"])
    made.until = time.monotonic() + 60
    assert changed(made, page(), URL + "?out=2027-03-10&in=2027-03-09", last=True) is None
    assert changed(made, page(), URL + "?in=2027-03-09&out=2027-03-11", last=True) == "shown_changed"


@pytest.mark.parametrize("row,chosen", [({"chosen": False}, None), ({"struck": True}, None), ({}, False), ({}, None), ({}, True)])
def test_a_day_that_is_only_offered_is_not_the_day_of_the_order(row, chosen):
    choices = [] if row else [{"place": "d", "text": "Mar 9, 2027", "group": "", "seen": True, "selected": chosen}]
    now = page(more=[{"place": "d/span:0", "text": "Mar 9, 2027", **row}], choices=choices)
    made, _ = agree("tab", now, URL, HELD, TERMS, None, ["2027-03-09"])
    assert any("couldn't check Tue, Mar 9" in line for line in made.lines) == (chosen is not True), made.lines


QUIZ = {"places": [{"place": "h", "text": "Round 3"}, {"place": "t", "text": "Enter the text"}, {"place": "a", "text": "›"}, {"place": "b", "text": "Submit"},
                   {"place": "n", "text": "WWUS", "label": ""}], "choices": [], "boxes": [], "truncated": False, "empty": [],
        "last": [{"why": "says_so", "control": "Submit", "place": "b", "amounts": [], "places": ["h", "t", "a", "b"]}]}


@pytest.mark.parametrize("seen,terms,days,short", [
    (True, [("other", "Round 3")], None, True), (False, [("other", "Round 3")], None, False),
    # The model knows of a date or a term of an order, so the card stays whole.
    (True, [("other", "Round 3")], ["2027-01-09"], False), (True, [("person", "Round 3")], None, False),
    # The heading of a quiz is named as its place.
    (True, [("place", "Round 3")], None, True)])
def test_a_card_for_something_that_is_only_sent_names_nothing_of_an_order(seen, terms, days, short):
    held = {"why": "says_so", "control": "Submit", "place": "b", **({"only_sends": True} if seen else {})}
    made, _ = agree("tab", QUIZ, URL, held, [{"kind": kind, "text": text} for kind, text in [*terms, ("other", "Submit")]], days=days)
    text = "\n".join(made.lines)
    assert "WWUS" in text and "Enter the text" in text and "›" not in text and "Also: Submit" not in text
    assert ("No total" not in text and "No cancellation" not in text and "No date was named here" not in text) == ("No date was named, and I found no price or cancellation rule" in text) == short, text
    # What the card leaves out is still compared before the press.
    assert {row["place"] for row in made.shown} >= {"h", "t", "a", "b", "n"}

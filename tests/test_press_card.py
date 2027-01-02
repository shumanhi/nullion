"""The card for one held press, and what it says once a press went out."""
import pytest

URL = "https://a.test/book"
HELD = {"why": "says_so", "control": "Book", "place": "f/b:0"}


def test_a_press_tried_again_gives_a_card_for_this_one_press():
    from types import SimpleNamespace

    from nullion.agent_turn.resources import _held_press_confirmation

    browser = SimpleNamespace(retain_paused_sessions=lambda **_: "lease")
    registry = SimpleNamespace(get_resumable_resource=lambda _: browser)

    def asked(chat="web:operator", tool="browser_click_element", flow=(), **output):
        state = {"conversation_id": chat, "cleanup_scope": "c", "messages": [],
                 "tool_flow_context": {"browser_session_scope": "s", **dict(flow)}}
        return _held_press_confirmation(state, registry, SimpleNamespace(status="failed", error="held", tool_name=tool, output={
            "failure_reason": "confirmation_required", "session_id": "tab", "page_url": URL, "control": "[Book](x)",
            "amounts": ["For Ana $45.00"], "filled_fields": ["Phone"], "confirmation_ended": "The page asks for more.", **output}))

    menu, pending = asked()
    text = " ".join([*menu.paragraphs, *menu.sections[0].items, *menu.choices])
    assert pending["browser_confirmation"]["lease_id"] == "lease" and len(menu.choices) == 2
    assert all(part in text for part in ("［Book］", "For Ana $45.00", "The page asks for more.", "Filled in on the page: Phone", "one press")) and "](" not in text, text
    assert "Ana" not in str(asked("slack:C1")[0])
    assert asked(failure_reason="timeout") is asked(control="") is asked(tool="browser_run_js") is None
    assert asked(flow={"scheduled_task_run": True}) is None
    # Once a press went out under a yes, another yes could order twice.
    for chat, link in (("web:operator", True), ("slack:C1", False)):
        text = asked(chat, already_pressed="Book")
        assert text.startswith("I already pressed “Book” once after your yes.") and (URL in text) == link, text
    assert "a button once" in asked(already_pressed="")


@pytest.mark.parametrize("pressed,warned", [("Book", True), ("Continue as guest", False), (None, False)])
def test_a_card_for_the_same_button_again_says_that_it_was_pressed(pressed, warned):
    from types import SimpleNamespace

    from nullion.agent_turn.resources import _prepared_browser_confirmation

    browser = SimpleNamespace(retain_paused_sessions=lambda **_: "lease")
    registry = SimpleNamespace(get_resumable_resource=lambda _: browser)
    held = SimpleNamespace(status="failed", error="held", tool_name="browser_click_id", output={
        "failure_reason": "confirmation_required", "session_id": "tab", "page_url": URL, "control": "Book",
        **({"already_pressed": pressed} if pressed else {})})
    state = {"conversation_id": "web:operator", "cleanup_scope": "c", "tool_flow_context": {"browser_session_scope": "s"}, "messages": []}
    menu, _ = _prepared_browser_confirmation(state, registry, [held], {
        "question": "Book?", "continue_label": "Book"})
    items = menu.sections[0].items if menu.sections else ()
    assert any("already pressed “Book” once" in item for item in items) == warned, items


@pytest.mark.parametrize("seen,pressed", [
    ({"used": True}, True), ({"gone": True}, True), ({"touched": True, "held": HELD}, True), ({"held": HELD}, False), ({}, False)])
def test_a_later_held_press_knows_whether_one_went_out_under_the_yes(seen, pressed):
    from types import SimpleNamespace

    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools

    class Backend:
        async def run_js(self, session_id, script):
            return {"armed": True, "url": URL} if "armed: true" in script else seen

    tools = BrowserTools(Backend(), BrowserSessionPool(), BrowserPolicy())
    tools._held_presses["tab"] = {**HELD, "url": URL}
    asked = SimpleNamespace(flow_context={"browser_action_confirmed": "yes"}, principal_id="p", invocation_id="i", tool_name="browser_click_id", arguments={})
    tools._watched_press(asked, "tab", lambda: SimpleNamespace(status="completed", output={}))
    assert tools._held_press(asked, "tab").output.get("already_pressed") == ("Book" if pressed else None)


@pytest.mark.parametrize("approved,open_still", [(True, True), (True, False), (False, True)])
def test_only_the_number_on_the_card_gives_the_yes_and_only_for_its_open_tab(approved, open_still):
    """It counts before the model says anything about its goal."""
    from types import SimpleNamespace

    from nullion.agent_turn.resources import _return_to_browser_page

    browser = SimpleNamespace(adopt_paused_sessions=lambda *_, **__: open_still)
    card = {"lease_id": "lease", "scope": "s", "session_id": "tab", "url": URL, "approved": approved}
    state = {"tool_registry": SimpleNamespace(get_resumable_resource=lambda _: browser), "cleanup_scope": "c", "messages": [],
             "tool_flow_context": {"browser_confirmation": card}}
    _return_to_browser_page(state)
    flow = state["tool_flow_context"]
    assert flow.get("browser_action_confirmed") == ("lease" if approved and open_still else None)
    assert ("browser_confirmation" in flow) == (not approved) and len(state["messages"]) == approved


def test_a_card_for_a_press_that_only_sends_says_what_was_not_found():
    from nullion.plugins.browser_plugin.press_card import one_press

    held = {"control": "Submit", "page_url": URL}
    for more, order in (({"only_sends": True}, False), ({}, True)):
        question, _, lines = one_press({**held, **more}, one_reader=True)
        assert "can buy, book, pay, cancel or send something" in question
        assert ("Check the total" in lines[-1]) == order != ("I found no price" in lines[-1])


OFFERED = {"repeats": True, "only_sends": True, "control": "Submit", "page_url": URL}


@pytest.mark.parametrize("more,choice,offered", [
    ({}, {}, True), ({}, {"terms": [{"kind": "other", "text": "Ronda 3"}]}, True), ({"repeats": False}, {}, False),
    ({}, {"terms": [{"kind": "place", "text": "Quiz"}]}, True), ({}, {"terms": [{"kind": "person", "text": "Ana"}]}, False),
    ({"already_pressed": "Submit"}, {}, False), ({"amounts": ["$5"]}, {}, False), ({"filled_fields": ["email"]}, {}, False),
    ({}, {"days": ["2027-01-08"]}, False), ({}, {"terms": [{"kind": "total", "text": "20"}]}, False)])
def test_the_card_offers_more_presses_only_for_a_button_without_any_sign_of_an_order(more, choice, offered):
    from nullion.plugins.browser_plugin.repeat_yes import offer

    assert bool(offer({**OFFERED, **more}, choice)) == offered


def _repeat_tools(held, *, changes=False):
    """A page whose guard holds every press that comes without a yes. `changes`: it holds the allowed second try as well."""
    from types import SimpleNamespace

    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools

    page = {}

    class Backend:
        async def run_js(self, session_id, script):
            if "armed: true" in script:
                return {"armed": True, "url": URL}
            return page.pop("seen", {})

    tools = BrowserTools(Backend(), BrowserSessionPool(), BrowserPolicy())
    asked = SimpleNamespace(flow_context={"browser_action_repeats": "lease"}, principal_id="p", invocation_id="i",
                            tool_name="browser_click_id", arguments={})

    def press(tab="tab", flow=None):
        looks = []

        def act():
            looks.append(1)
            page["seen"] = {"held": dict(held)} if len(looks) == 1 or changes else {"used": True}
            return SimpleNamespace(status="completed", output={})
        result = tools._watched_press(SimpleNamespace(**{**vars(asked), **({"flow_context": flow} if flow is not None else {})}), tab, act, target=lambda _: {"name": "Submit"})
        return result.output.get("failure_reason") != "confirmation_required"
    tools.allow_repeats("lease", "tab", {"control": "Submit", "site": "https://" + URL.split("/")[2]})
    return tools, press


HELD_QUIZ = {"why": "says_so", "control": "Submit", "url": URL, "only_sends": True, "repeats": True}


def test_one_yes_presses_the_same_button_again_and_ends_at_the_first_other_press():
    held = dict(HELD_QUIZ)
    tools, press = _repeat_tools(held)
    assert press() and press() and tools._repeated["lease"].left == 28
    # No fresh page may repeat such a press.
    assert tools._page_steps["tab"] and all(target is None for _, target in tools._page_steps["tab"])
    # The page now asks for something else. The card comes, and the yes is over also for the old button.
    held["repeats"] = False
    assert not press()
    held["repeats"] = True
    assert not press()


def test_the_yes_for_more_presses_ends_if_the_page_changes_before_the_press():
    tools, press = _repeat_tools(dict(HELD_QUIZ), changes=True)
    assert not press() and "lease" not in tools._repeated


@pytest.mark.parametrize("change", [
    {"control": "Buy"}, {"why": "fields"}, {"amounts": ["$5"]}, {"url": "https://other.test/"}, {"href": "https://a.test/"}])
def test_the_yes_for_more_presses_covers_only_that_button_on_that_site(change):
    _, press = _repeat_tools({**HELD_QUIZ, **change})
    assert not press()


def test_the_yes_for_more_presses_ends_by_number_time_tab_and_never_helps_a_job():
    tools, press = _repeat_tools(dict(HELD_QUIZ))
    assert not press(tab="another tab")
    for field, value in (("left", 0), ("until", 0)):
        tools, press = _repeat_tools(dict(HELD_QUIZ))
        setattr(tools._repeated["lease"], field, value)
        assert not press()
    tools, press = _repeat_tools(dict(HELD_QUIZ))
    press(flow={"browser_action_repeats": "lease", "scheduled_task_run": True})
    assert tools._repeated["lease"].left == 30 and tools._held_presses["tab"]["control"] == "Submit"


@pytest.mark.parametrize("open_still", [True, False])
def test_the_second_number_allows_more_presses_only_in_its_open_tab(open_still):
    from types import SimpleNamespace

    from nullion.agent_turn.resources import _return_to_browser_page

    given = []
    browser = SimpleNamespace(adopt_paused_sessions=lambda *_, **__: open_still, allow_repeats=lambda *row: given.append(row))
    repeats = {"control": "Submit", "site": "https://a.test"}
    state = {"tool_registry": SimpleNamespace(get_resumable_resource=lambda _: browser), "cleanup_scope": "c", "messages": [],
             "tool_flow_context": {"browser_confirmation": {"lease_id": "lease", "scope": "s", "session_id": "tab", "url": URL,
                                                            "approved": False, "again": True, "repeats": repeats}}}
    _return_to_browser_page(state)
    flow = state["tool_flow_context"]
    assert "browser_action_confirmed" not in flow
    assert given == ([("lease", "tab", repeats)] if open_still else []) and ("browser_action_repeats" in flow) == open_still
    told = state["messages"][0]["content"][0]["text"]
    assert ("as often as it is needed" in told) == open_still and "at most once" not in told

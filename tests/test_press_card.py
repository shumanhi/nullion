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

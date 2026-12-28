"""A card whose named link takes no pointer is opened the way the page offers it: with the keyboard, after the same check."""
import os

import pytest

from tests.e2e.test_browser_reported_facts_match_the_page import at, report, run

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")

PAGE = """<!doctype html><title>便</title><main %s><h1>便</h1><ul><li style="position:relative;width:400px;height:80px">
<div id="link" role="link" tabindex="0" aria-label="%s" style="position:absolute;inset:0;pointer-events:none"></div>
%s</li></ul><p id="out"></p></main>%s<script>
document.querySelector('#link').addEventListener('keydown', event => { if (event.key === 'Enter') document.querySelector('#out').textContent = '復路 8:55'; });
</script>"""


TEXT = '<div style="height:80px;width:400px">%s</div>'


@pytest.mark.parametrize("name,main,after,opens,middle,held", [
    ("便 7 を選ぶ", "", "", True, TEXT % "便 7 9 €", False),
    ("Book now and pay", "", "", False, TEXT % "便 7 9 €", True),  # The check of a press holds it, whichever way it would be pressed.
    # An open panel blocks the whole page.
    ("便 7 を選ぶ", 'style="pointer-events:none"', '<div role="dialog" aria-label="通知" style="position:fixed;inset:0;background:white">通知</div>', False, TEXT % "便 7 9 €", False),
    # Whoever looks at the page sees this button in the middle, so the link is no way around it.
    ("便 7 を選ぶ", "", "", False, '<button style="height:80px;width:400px">Buy now</button>', False),
    # Text that the page made pressable without calling it a button is judged by its words.
    ("Flug 7", "", "", False, '<div style="height:80px;width:400px;cursor:pointer" onclick="void 0">Jetzt kaufen</div>', True),
], ids=["opens", "held", "blocked page", "button in the middle", "text that acts"])
def test_a_link_that_only_the_keyboard_reaches(tmp_path, monkeypatch, name, main, after, opens, middle, held):
    def script(turn, view, controls, _names):
        if turn == 1 and name in controls:
            return "browser_control_action", {"target": controls[name]["target"], "method": "click"}
        if opens:
            return report({"label": "復路", "text_selection": at(view, "復路 8:55")})
        return report(status="blocked", blocker="x")

    out, calls = run(tmp_path, monkeypatch, PAGE % (main, name, middle, after), script, max_steps=4)
    assert name in calls[0]["controls"] or after, calls
    if opens:
        assert [row["value"] for row in out["observations"]] == ["復路 8:55"] and len(calls) == 2, (calls, out)
    else:
        assert "復路 8:55" not in str(out) + str(calls), (calls, out)
    assert bool(out.get("press_left_to_person")) == held, out

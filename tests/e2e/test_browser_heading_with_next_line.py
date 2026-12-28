"""A title cited with the line below it, such as its author, is still the one thing that the page is about."""
import os

import pytest

from tests.e2e.test_browser_reported_facts_match_the_page import at, report, run

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")

BOOK = """<!doctype html><title>本</title><script>history.replaceState(0, "", "/item/1")</script><div><header><div><h1>雪の町</h1><h2><a href="/autor/7">Mara Winter</a></h2><button>予約</button>
<div>形式:<div><a href="#" class="f"><div>本 2024</div><div>27 冊</div></a><a href="#" class="f"><div>大活字 2024</div><div>17 冊</div></a></div></div>
</div></header><div><h3>所蔵</h3><div class="t"><div class="r"><div>中央館</div><div>棚</div></div><div class="r"><div>南館</div><div>棚</div></div></div></div>
<div><h3>関連</h3><a href="/item/8"><div>夜の海</div><div>Jon Berg</div><div>5 冊</div></a><a href="/item/9"><div>夏の森</div><div>Ida Holm</div><div>6 冊</div></a></div></div>"""


def lines(view, text):
    first, *_, last = text.split("\n") * 2
    return at(view, first, last=last)


@pytest.mark.parametrize("cited,fact,sure", [
    ("雪の町\nMara Winter", "27 冊", True), ("雪の町\nMara Winter", "中央館\n棚", True),
    ("雪の町\nMara Winter", "5 冊", False),  # Of another book on the same page.
    ("雪の町\nMara Winter\n予約", "27 冊", False),  # More than the title and its next line can hold another item.
], ids=["copies", "branch", "another book", "longer citation"])
def test_a_title_cited_with_the_line_below_it(tmp_path, monkeypatch, cited, fact, sure):
    def script(_turn, view, _controls, _names):
        return report({"label": "本", "semantic_role": "entity", "text_selection": lines(view, cited)},
                      {"label": "冊数", "semantic_role": "attribute", "entity_index": 0, "text_selection": lines(view, fact)})

    out, _calls = run(tmp_path, monkeypatch, BOOK, script)
    assert (out["observations"][1].get("native_entity_index") == 0) == sure, out["observations"]


def test_a_neighbour_that_only_begins_with_the_title_does_not_get_its_facts(tmp_path, monkeypatch):
    page = """<!doctype html><title>機種</title><script>history.replaceState(0, "", "/item/1")</script><h1>機種 5</h1>
<div><a href="/b/2">機種 5 大</a></div><button>次</button><div><h3>価格</h3><div>700 €</div></div>"""

    def script(_turn, view, _controls, _names):
        return report({"label": "機種", "semantic_role": "entity", "value": "機種 5 大", "text_selection": at(view, "機種 5", last="機種 5 大")},
                      {"label": "価格", "semantic_role": "attribute", "entity_index": 0, "text_selection": at(view, "700 €")})

    out, _calls = run(tmp_path, monkeypatch, page, script)
    assert all(row.get("native_entity_index") is None for row in out["observations"]), out["observations"]

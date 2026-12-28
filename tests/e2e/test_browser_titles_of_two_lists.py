"""The title of a list is about its rows, also when each row is cited whole, and never about the rows of the next list."""
import os

import pytest

from tests.e2e.test_browser_reported_facts_match_the_page import at, report, run

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")

ROW = "<li class=m><a href=''><span>%s</span></a><div class=c><span>R7</span><span> | </span><span>%s 1F</span></div></li>"


def part(title, names, tag="div"):
    return f"<{tag} class=b><span class=t>{title}</span><ul>" + "".join(ROW % (name, name) for name in names) + f"</ul></{tag}>"


BLOCKS = "<div id=d>" + part("棚にあり", ["北館", "中央館", "南館"]) + part("貸出中", ["東館", "西館"]) + "</div>"
FLAT = "<div id=d>" + (part("棚にあり", ["北館", "中央館", "南館"]) + part("貸出中", ["東館", "西館"])).replace("<div class=b>", "").replace("</ul></div>", "</ul>") + "</div>"


@pytest.mark.parametrize("body", [BLOCKS, FLAT], ids=["blocks", "flat"])
@pytest.mark.parametrize("swapped", [False, True], ids=["right", "swapped"])
def test_each_title_belongs_to_its_own_list(tmp_path, monkeypatch, body, swapped):
    page = f"<!doctype html><title>本</title><main><h1>雪の町</h1><div>場所</div>{body}</main>"

    def script(_turn, view, _controls, _names):
        rows = [{"label": "館", "semantic_role": "entity", "value": name, "text_selection": at(view, name, last="R7 | " + name + " 1F")}
                for name in ("北館", "中央館", "南館", "東館", "西館")]
        first, second = ([3, 4], [0, 1, 2]) if swapped else ([0, 1, 2], [3, 4])
        return report(*rows, {"label": "状態", "semantic_role": "context", "value": "棚にあり", "entity_indices": first,
                              "text_selection": at(view, "場所", last="棚にあり")},
                      {"label": "状態", "semantic_role": "context", "value": "貸出中", "entity_indices": second, "text_selection": at(view, "貸出中")})

    out, _calls = run(tmp_path, monkeypatch, page, script)
    linked = {row["value"]: row.get("native_entity_indices") for row in out["observations"] if row["semantic_role"] == "context"}
    if not swapped:
        assert linked == {"棚にあり": [0, 1, 2], "貸出中": [3, 4]}, out["observations"]
    elif body == BLOCKS:
        assert linked == {"棚にあり": None, "貸出中": None}, out["observations"]


CARDS = "".join(f"<div class=k><a href='/{n}'><b>{n} 館</b></a><div>{n} 階</div></div>" for n in (1, 2))


@pytest.mark.parametrize("above", ["<ul></ul>", CARDS], ids=["empty list", "cards"])
@pytest.mark.parametrize("named,linked", [("貸出中", [0, 1]), ("棚にあり", None)], ids=["own title", "title of the list above"])
def test_the_title_of_the_list_above_is_not_about_the_rows_below(tmp_path, monkeypatch, above, named, linked):
    rows = "".join(ROW % (name, name) for name in ("東館", "西館"))
    # A second part of the same class makes the part around both lists one of several.
    body = f"<div class=b><span class=t>棚にあり</span>{above}<span class=t>貸出中</span><ul>{rows}</ul></div><div class=b><span class=t>案内</span></div>"

    def script(_turn, view, _controls, _names):
        found = [{"label": "館", "semantic_role": "entity", "value": name, "text_selection": at(view, name, last="R7 | " + name + " 1F")}
                 for name in ("東館", "西館")]
        return report(*found, {"label": "状態", "semantic_role": "context", "value": named, "entity_indices": [0, 1],
                               "text_selection": at(view, named)})

    out, _calls = run(tmp_path, monkeypatch, f"<!doctype html><title>本</title><main><h1>雪の町</h1>{body}</main>", script)
    assert next(row for row in out["observations"] if row["semantic_role"] == "context").get("native_entity_indices") == linked, out["observations"]

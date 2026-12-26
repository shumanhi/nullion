"""A finished browser answer has the date, the row and the pages that the site really showed."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Thread

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


def run(tmp_path, monkeypatch, page, script, *, max_steps=12, refused=()):
    """Run the real browser task. ``script`` gets the page view, the listed controls and the offered tools."""
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(dict(refused).get(self.path, 200))
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(page.encode())

        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            self.do_GET()

        def log_message(self, *_):
            pass

    def blocks(messages):
        for message in messages:
            text = message["content"] if isinstance(message["content"], str) else ""
            if UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START in text:
                yield json.loads(text.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1].rsplit(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, 1)[0])

    calls = []

    class Provider:
        model = "facts-fixture"

        def create(self, *, messages, tools, **_):
            found = list(blocks(messages))
            view = next(row for row in reversed(found) if isinstance(row, dict))
            controls = {row["name"]: row for rows in found if isinstance(rows, list) for row in rows}
            names = {tool["name"] for tool in tools}
            name, value = script(len(calls) + 1, view, controls, names)
            calls.append({"view": view, "controls": controls, "tools": names, "reply": (name, value)})
            return {"content": [{"type": "tool_use", "id": name, "name": name, "input": value}]}

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            out = asyncio.run(run_adaptive_browser_task(
                BrowserTask(task="探して", url=f"http://127.0.0.1:{server.server_port}/", max_steps=max_steps),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=40))
        finally:
            server.shutdown()
    return out, calls


def at(view, text, *, last=None):
    """The lines that show this text, as a report cites them."""
    rows = view["page"]["text_lines"]
    first = next(row["index"] for row in rows if row["text"].strip() == text)
    end = next(row["index"] for row in rows if row["index"] >= first and row["text"].strip() == last) if last else first
    return {"source_id": view["page"]["source_id"], "start_line": first, "end_line": end}


def report(*rows, status="answered", **more):
    return "record_browser_evidence", {"goal_status": status, "next_action": "report", "observations": list(rows), **more}


CINEMA = """<!doctype html><title>Kino</title><main><h1>Kino Eins</h1>
<style>section button{display:block}</style><section>%s</section><ul><li><h2 id="film">Der Film</h2><p id="time">21:00</p></li></ul></main>
<script>
async function pick(button) {
  await fetch('/day');
  if (%s) for (const day of document.querySelectorAll('section button')) day.setAttribute('aria-current', day === button);
  document.querySelector('#time').textContent = {27: '18:30'}[button.dataset.day] || '21:00';
}
</script>"""


@pytest.mark.parametrize("marked", [True, False])
def test_times_count_for_the_requested_date_only_after_it_is_selected(tmp_path, monkeypatch, marked):
    days = (("Do", 24), ("Fr", 25), ("Sa", 26), ("So", 27))
    buttons = "".join(
        f'<button data-day="{day}" onclick="pick(this)"' + (f' aria-current="{str(day == 24).lower()}"' if marked else "")
        + f"><div>{name}</div><div>{day}</div></button>" for name, day in days)

    def script(call, view, controls, tools):
        day = next((row for name, row in controls.items() if "27" in name), None)
        if call == 2:
            # The refused report comes back with the page's controls, not as a report-only correction.
            assert view["prior"]["report_rejections"][0]["reason"] == "choice_is_offered_but_not_selected" and day
            return "browser_control_action", {"target": day["target"], "method": "click"}
        shown = next(row["text"] for row in view["page"]["text_lines"] if ":" in row["text"])
        return report(
            {"label": "作品", "semantic_role": "entity", "value": "Der Film", "text_selection": at(view, "Der Film")},
            {"label": "時間", "semantic_role": "attribute", "entity_index": 0, "value": shown, "text_selection": at(view, shown)},
            {"label": "日付", "semantic_role": "context", "entity_indices": [0], "value": "So 27",
             "text_selection": at(view, "So", last="27")})

    out, calls = run(tmp_path, monkeypatch, CINEMA % (buttons, str(marked).lower()), script)
    assert len(calls) == 3 and out["report_status"] == "completed", (out["unknowns"], out["observations"])
    assert out["observations"][-1]["label"] == "日付" or any(row["label"] == "日付" for row in out["observations"])
    assert "18:30" in [row["value"] for row in out["observations"]]
    assert not out["unknowns"]


def test_a_date_that_cannot_be_confirmed_is_named_in_the_answer(tmp_path, monkeypatch):
    buttons = "".join(f'<button aria-current="{str(day == 24).lower()}">{day}</button>' for day in (24, 25, 26, 27))

    def script(call, view, controls, tools):
        return report(
            {"label": "作品", "semantic_role": "entity", "value": "Der Film", "text_selection": at(view, "Der Film")},
            {"label": "日付", "semantic_role": "context", "entity_indices": [0], "value": "27", "text_selection": at(view, "27")})

    out, _ = run(tmp_path, monkeypatch, CINEMA % (buttons, "true"), script)
    assert out["report_status"] == "partial" and "Not confirmed on the page: 日付" in out["unknowns"], out
    assert [row["value"] for row in out["observations"]] == ["Der Film"]


SHOP = """<!doctype html><title>Laden</title><main><h1>Angebote</h1>%s</main>"""
ITEMS = (("Mantel", 120, 79), ("Jacke", 95, 60), ("Schal", 30, 18))
LIST = "<ul>" + "".join(f"<li><h2>{name}</h2><div>statt {old} €</div><div>{new} €</div></li>" for name, old, new in ITEMS) + "</ul>"
TABLE = "<table><tr><th>Ware</th><th>vorher</th><th>jetzt</th></tr>" + "".join(
    f"<tr><td>{name}<br>neu</td><td>{old} €</td><td>{new} €</td></tr>" for name, old, new in ITEMS) + "</table>"


@pytest.mark.parametrize("items", [LIST, TABLE], ids=["list", "table"])
def test_a_price_cited_from_the_next_product_is_corrected_before_the_answer(tmp_path, monkeypatch, items):
    def script(call, view, controls, tools):
        # The first report gives the coat the price of the jacket.
        price = "60 €" if call == 1 else "79 €"
        return report(
            {"label": "品", "semantic_role": "entity", "value": "Mantel", "quote": "Mantel", "source_id": 0},
            {"label": "価格", "semantic_role": "attribute", "entity_index": 0, "value": price, "quote": price, "source_id": 0},
            {"label": "品", "semantic_role": "entity", "value": "Jacke", "quote": "Jacke", "source_id": 0})

    out, calls = run(tmp_path, monkeypatch, SHOP % items, script)
    assert calls[1]["view"]["prior"]["report_rejections"][0]["reason"] == "cited_text_is_in_another_row"
    assert [row["value"] for row in out["observations"]] == ["Mantel", "Jacke", "79 €"]
    assert out["observations"][2]["native_entity_index"] == 0
    assert not any("Not confirmed" in row for row in out["unknowns"]), out


def cards(attributes, part="p"):
    return "".join(f"<div {attributes}><h3>{name}</h3><{part}>statt {old} €</{part}><{part}>{new} €</{part}></div>" for name, old, new in ITEMS)


FLAT = "".join(f"<h3>{name}</h3><p>{new} €</p>" for name, _, new in ITEMS)
COMPARED = ("<table><tr><th></th><th>Mantel</th><th>Jacke</th></tr><tr><td>Preis</td><td>79 €</td><td>60 €</td></tr></table>")


@pytest.mark.parametrize("items,own,other", [
    (cards('class="card"'), True, False),
    (cards("", part="div"), True, False),
    (FLAT, False, False),
    ("<article>" + FLAT + "</article>", False, False),
    (f'<div class="band">{FLAT}</div><div class="band"><p>10 €</p></div>', False, False),
    ("<ul><li>" + "<br>".join(f"{name}<br>{new} €" for name, _, new in ITEMS) + "</li><li>5 €</li></ul>", False, False),
    ('<ul><li>' + cards('class="card"') + "</li></ul>", True, False),  # A carousel page with several cards.
    ("<table>" + "".join(f"<td>{name}<br>{new} €</td>" for name, _, new in ITEMS) + "</table>", False, False),
    (COMPARED, True, False),
], ids=["cards", "plain cards", "flat", "article", "bands", "line breaks", "carousel", "one product in each cell", "columns"])
def test_a_price_counts_only_where_the_page_marks_it_with_the_product(tmp_path, monkeypatch, items, own, other):
    for price, linked in (("79 €", own), ("60 €", other)):
        def script(call, view, controls, tools, price=price):
            return report(
                {"label": "品", "semantic_role": "entity", "value": "Mantel", "quote": "Mantel", "source_id": 0},
                {"label": "価格", "semantic_role": "attribute", "entity_index": 0, "value": price, "quote": price, "source_id": 0})

        out, _ = run(tmp_path / price[:2], monkeypatch, SHOP % items, script)
        fact = next((row for row in out["observations"] if row["label"] == "価格"), {})
        assert (fact.get("native_entity_index") == 0) == linked, (price, out["observations"], out["rejection_counts"])
        assert ("Not confirmed on the page: 価格 (Mantel)" in out["unknowns"]) != linked


TWO_ROWS = "<table>" + "".join(f"<tr><td>{name}</td></tr><tr><td>{new} €</td></tr>" for name, _, new in ITEMS) + "</table>"
SPANNED = "<table>" + "".join(f"<tr><td rowspan=2>{name}</td><td>klein</td></tr><tr><td>{new} €</td></tr>" for name, _, new in ITEMS) + "</table>"
PLAIN_HEAD = "<table><tr><td>Ware</td><td>Mantel</td><td>Jacke</td></tr><tr><td>Preis</td><td>79 €</td><td>60 €</td></tr></table>"
ROLES = """<div role=table><div role=row><div role=cell>Ware</div><div role=cell>Mantel</div><div role=cell>Jacke</div></div>
<div role=row><div role=cell>Preis</div><div role=cell>79 €</div><div role=cell>60 €</div></div></div>"""


@pytest.mark.parametrize("items", [TWO_ROWS, SPANNED, PLAIN_HEAD, ROLES], ids=["two rows", "rowspan", "no header cells", "roles"])
@pytest.mark.parametrize("both", [False, True])
def test_a_price_in_a_second_row_of_the_item_is_kept_and_named_as_open(tmp_path, monkeypatch, items, both):
    def script(call, view, controls, tools):
        rows = [{"label": "品", "semantic_role": "entity", "value": name, "quote": name, "source_id": 0}
                for name in ("Mantel", "Jacke")[:1 + both]]
        return report(*rows, {"label": "価格", "semantic_role": "attribute", "entity_index": 0, "value": "79 €", "quote": "79 €", "source_id": 0})

    out, _ = run(tmp_path, monkeypatch, SHOP % items, script)
    assert out["observations"][-1]["value"] == "79 €" and not out["rejection_counts"], out
    assert out["observations"][-1]["not_confirmed_for"] == "Mantel" and "Not confirmed on the page: 価格 (Mantel)" in out["unknowns"]


PLACES = "<ul><li><h3>Saal 1</h3><p>19:00</p></li><li><h3>Saal 2</h3><p>21:00</p></li></ul>"
PLACE_TABLE = "<table><tr><th>Saal</th><th>Zeit</th></tr><tr><td>Saal 1</td><td>19:00</td></tr><tr><td>Saal 2</td><td>21:00</td></tr></table>"
PLACE_CARDS = '<div class="s"><h3>Saal 1</h3><p>19:00</p></div><div class="s"><h3>Saal 2</h3><p>21:00</p></div>'
STRIP = '<div class="days">' + "".join(
    f'<button aria-current="{str(day == "So 28").lower()}">{day}</button>' for day in ("Sa 27", "So 28", "Mo 29")) + "</div>"


@pytest.mark.parametrize("page", [
    f"<main><div>So 28</div><div>{PLACES}</div></main>", f'<main><div class="x">So 28</div><div class="x">{PLACES}</div></main>',
    f"<section><h2>So 28</h2></section><section>{PLACE_CARDS}</section>", f"<main>{STRIP}<div>{PLACES}</div></main>",
    f"<main><div>So 28</div><div>{PLACE_TABLE}</div></main>", f"<header>So 28</header><main>{PLACES}</main>",
], ids=["blocks", "alike blocks", "sections", "buttons", "table", "header"])
def test_a_date_above_the_list_belongs_to_all_its_items(tmp_path, monkeypatch, page):
    def script(call, view, controls, tools):
        def cite(value):
            return {"value": value, "quote": value, "source_id": 0}
        return report(
            {"label": "席", "semantic_role": "entity", **cite("Saal 1")}, {"label": "席", "semantic_role": "entity", **cite("Saal 2")},
            {"label": "日付", "semantic_role": "context", "entity_indices": [0, 1], **cite("So 28")},
            {"label": "時間", "semantic_role": "attribute", "entity_index": 0, **cite("19:00")})

    out, _ = run(tmp_path, monkeypatch, "<!doctype html><title>Kino</title>" + page, script)
    rows = {row["value"]: row for row in out["observations"]}
    assert rows["So 28"]["native_entity_indices"] == [0, 1] and rows["19:00"]["native_entity_index"] == 0, out["observations"]
    assert out["report_status"] == "completed", out["unknowns"]


@pytest.mark.parametrize("page", [
    '<h1>Mantel</h1><a href="/r">120 Bewertungen</a><p>79 €</p>', '<h1>Mantel</h1><p>79 €</p><p>Von <a href="/m">Marke</a></p>',
    '<main><div class="top"><h1>Mantel</h1></div><div class="buy"><a href="/r">120 Bewertungen</a><b>Neu</b><p>79 €</p></div></main>',
], ids=["reviews", "brand", "own block"])
def test_a_link_beside_the_price_of_a_detail_page_does_not_cost_the_price(tmp_path, monkeypatch, page):
    def script(call, view, controls, tools):
        return report(
            {"label": "品", "semantic_role": "entity", "value": "Mantel", "text_selection": at(view, "Mantel")},
            {"label": "価格", "semantic_role": "attribute", "entity_index": 0, "value": "79 €", "text_selection": at(view, "79 €")})

    out, _ = run(tmp_path, monkeypatch, "<!doctype html><title>Laden</title>" + page, script)
    assert out["observations"][1].get("native_entity_index") == 0 and out["report_status"] == "completed", out


def test_the_main_heading_owns_the_text_below_it_and_not_the_other_offers(tmp_path, monkeypatch):
    page = "<!doctype html><title>Laden</title><main><h1>Mantel</h1><p>aus Wolle</p><p>79 €</p><h2>Mehr</h2><p>Jacke</p><p>60 €</p></main>"
    for price, linked in (("79 €", True), ("60 €", False)):
        def script(call, view, controls, tools, price=price):
            return report(
                {"label": "品", "semantic_role": "entity", "value": "Mantel", "text_selection": at(view, "Mantel")},
                {"label": "価格", "semantic_role": "attribute", "entity_index": 0, "value": price, "text_selection": at(view, price)})

        out, _ = run(tmp_path / price[:2], monkeypatch, page, script)
        assert (out["observations"][1].get("native_entity_index") == 0) == linked, out["observations"]


def test_the_hidden_label_of_a_button_belongs_to_the_row_of_the_button(tmp_path, monkeypatch):
    rows = "".join(f'<li><h2>{name}</h2><button aria-label="Kaufen {new} €">Kaufen</button></li>' for name, _, new in ITEMS)
    for index, linked in ((0, True), (1, False)):
        def script(call, view, controls, tools, index=index):
            return report(
                {"label": "品", "semantic_role": "entity", "value": "Mantel", "text_selection": at(view, "Mantel")},
                {"label": "価格", "semantic_role": "attribute", "entity_index": 0, "source_id": 0, "control_index": index,
                 "control_property": "label"})

        out, _ = run(tmp_path / str(index), monkeypatch, SHOP % f"<ul>{rows}</ul>", script)
        assert any(row.get("native_entity_index") == 0 for row in out["observations"]) == linked, out


PAGED = """<!doctype html><title>Fahrplan</title><main><h1>Züge</h1><div id="list"></div>
<nav><a href="#" onclick="go(1)">1</a> <a href="#" onclick="go(2)">2</a> <a href="#" onclick="go(3)">3</a></nav></main>
<style>nav a{display:block}</style>
<script>
const go = page => {
  document.querySelector('#list').innerHTML = [0,1,2,3].map(n => page * 10 + n)
    .map(n => `<article><h2>Zug ${n}</h2><p>${n % 24}:15</p><p>${n} €</p></article>`).join('');
  document.querySelectorAll('nav a').forEach((a, i) => i + 1 === page ? a.setAttribute('aria-current', 'page') : a.removeAttribute('aria-current'));
};
go(1);
</script>"""


@pytest.mark.parametrize("wanted", [["Zug 11", "Zug 21"], ["Zug 11"]])
def test_the_next_page_of_a_list_is_offered_once_and_opened_only_when_needed(tmp_path, monkeypatch, wanted):
    def script(call, view, controls, tools):
        later = (view.get("prior") or {}).get("list_has_another_page")
        rows = {row["text"].strip() for row in view["page"]["text_lines"]}
        missing = [name for name in wanted if name not in rows]
        if later and later["name"] == "2" and missing:
            marked, = (row for row in controls.values() if row.get("next_page_of_list"))
            return "browser_control_action", {"target": marked["target"], "method": "click"}
        return report(*({"label": "列車", "semantic_role": "entity", "value": name, "text_selection": at(view, name)}
                        for name in wanted if name in rows))

    out, calls = run(tmp_path, monkeypatch, PAGED, script)
    assert [row["value"] for row in out["observations"]] == wanted, out
    offers = [call["view"]["prior"]["list_has_another_page"]["name"] for call in calls
              if (call["view"].get("prior") or {}).get("list_has_another_page")]
    assert offers == (["2", "3"] if len(wanted) == 2 else ["2"])
    assert len(calls) == (4 if len(wanted) == 2 else 2)
    # Page 3 was never read, so the answer says that the list goes on.
    assert out["report_status"] == "partial" and any("more pages of this list" in row for row in out["unknowns"])


def test_going_back_to_a_page_adds_no_second_copy_and_no_second_offer(tmp_path, monkeypatch):
    def script(call, view, controls, tools):
        rows = {row["text"].strip() for row in view["page"]["text_lines"]}
        here = [name for name in ("Zug 11", "Zug 12", "Zug 21") if name in rows]
        if call in (2, 4):
            return "browser_control_action", {"target": controls["2" if call == 2 else "1"]["target"], "method": "click"}
        return report(*({"label": "列車", "semantic_role": "entity", "value": name, "text_selection": at(view, name)} for name in here),
                      *({"label": "Preis", "semantic_role": "attribute", "entity_index": index, "value": f"{name[4:]} €",
                         "text_selection": at(view, f"{name[4:]} €")} for index, name in enumerate(here)))

    # The page adds a line for screen readers once its list was changed.
    page = PAGED.replace("const go = page => {", "let turns = 0;\nconst go = page => {\n  if (turns++) document.querySelector('#said').textContent = `Seite ${page}`;"
                         ).replace("</nav></main>", "</nav><p id='said'></p></main>")
    out, calls = run(tmp_path, monkeypatch, page, script)
    rows = out["observations"]
    items = {row["value"]: [fact["value"] for fact in rows if fact.get("native_entity_index") == index]
             for index, row in enumerate(rows) if row["semantic_role"] == "entity"}
    assert items == {"Zug 11": ["11 €"], "Zug 12": ["12 €"], "Zug 21": ["21 €"]} and len(rows) == 6, rows
    told = [call["view"].get("already_reported") for call in calls]
    assert told[0] is None and [name for part in told[-1]["pages"] for name in part["items"]] == ["Zug 11", "Zug 12", "Zug 21"]
    # A real click on a page number, there and back, forgets nothing. The first view after each click shows it.
    assert [(part["source_id"], part["count"]) for part in told[2]["pages"]] == [(0, 2)], told[2]
    assert told[4]["pages_of_the_list_read"] == [1, 2] and sum(part["count"] for part in told[4]["pages"]) == 3, told[4]
    offers = [call["view"]["prior"]["list_has_another_page"]["name"] for call in calls
              if (call["view"].get("prior") or {}).get("list_has_another_page")]
    assert offers.count("2") == 1 and out["listing_coverage"]["pages_read"] == [1, 2], (offers, out["listing_coverage"])
    assert out["listing_coverage"]["first_row_after_the_reported_ones"].startswith("Zug 22"), out["listing_coverage"]


STYLED = """<!doctype html><title>Fahrplan</title><main>%s<nav><ul>%s</ul></nav></main>"""


@pytest.mark.parametrize("classes,offered", [
    (["page active", "page", "page"], "2"), (["page", "page active", "page"], "3"), (["page", "page", "page active"], None),
    (["page first", "page active", "page"], None), (["page", "page", "page"], None), (["page active"], "Weiter"),
], ids=["first", "middle", "last", "two odd ones", "none", "one number and a next link"])
def test_the_page_that_only_a_class_marks_leads_to_the_next_one(tmp_path, monkeypatch, classes, offered):
    rows = "".join(f"<article><h2>Zug {n}</h2><p>{n}:15</p></article>" for n in (11, 12, 13))
    links = "".join(f'<li class="{name}"><a href="#p{n}">{n}</a></li>' for n, name in enumerate(classes, 1))
    links += '<li><a rel="next" href="#n">Weiter</a></li>' if len(classes) == 1 else ""

    def script(call, view, controls, tools):
        return report({"label": "列車", "semantic_role": "entity", "value": "Zug 11", "text_selection": at(view, "Zug 11")})

    out, calls = run(tmp_path, monkeypatch, STYLED % (rows, links), script)
    offers = [call["view"]["prior"]["list_has_another_page"]["name"] for call in calls
              if (call["view"].get("prior") or {}).get("list_has_another_page")]
    assert offers == ([offered] if offered else [])
    # A class proves nothing, so the answer still says that the list may go on.
    assert out["report_status"] == "partial" and any("more pages of this list" in row for row in out["unknowns"])


@pytest.mark.parametrize("target,pressed,offers", [("pixel", False, ["2"]), ("_self", False, []), ("pixel", True, [])],
                         ids=["a hidden frame", "the page itself", "a frame, by the task's own click"])
def test_a_tracking_frame_that_sends_a_form_is_not_a_submitted_page(tmp_path, monkeypatch, target, pressed, offers):
    rows = "".join(f"<article><h2>Zug {n}</h2><p>{n}:15</p></article>" for n in (11, 12, 13))
    links = "".join(f'<li class="{name}"><a href="#p{n}">{n}</a></li>' for n, name in ((1, "page active"), (2, "page"), (3, "page")))
    # Advertising scripts send a form into a hidden frame when the page opens.
    form = f"""<iframe name="pixel" hidden></iframe><form method="post" action="/tr" target="{target}"><button>Buchen</button></form>
<script>if (!sessionStorage.sent && {str(not pressed).lower()}) {{ sessionStorage.sent = 1; document.querySelector('form').submit(); }}</script>"""

    def script(call, view, controls, tools):
        if pressed and call == 1:
            return "browser_control_action", {"target": controls["Buchen"]["target"], "method": "click"}
        return report({"label": "列車", "semantic_role": "entity", "value": "Zug 11", "text_selection": at(view, "Zug 11")})

    out, calls = run(tmp_path, monkeypatch, STYLED % (rows, links) + form, script)
    assert [call["view"]["prior"]["list_has_another_page"]["name"] for call in calls
            if (call["view"].get("prior") or {}).get("list_has_another_page")] == offers, out


@pytest.mark.parametrize("found", [False, True])
@pytest.mark.parametrize("path,status", [("/app.js", 403), ("/app.js", 503), ("/app.js", 404), (None, 200)])
def test_a_page_without_its_own_code_does_not_prove_that_nothing_is_there(tmp_path, monkeypatch, path, status, found):
    def script(call, view, controls, tools):
        film = {"label": "作品", "semantic_role": "entity", "value": "Der Film", "text_selection": at(view, "Der Film")}
        return report(film) if found else report(film, status="partial", unknowns=["時間"])

    page = '<!doctype html><title>Kino</title><h1>Der Film</h1><p>Keine Zeiten</p><script src="/app.js"></script><script src="/more.js"></script>'
    out, calls = run(tmp_path, monkeypatch, page, script, refused={path: status})
    failed = status in (403, 503)  # One missing file is not a refusal.
    told = [bool(call["view"].get("page_did_not_load_fully")) for call in calls]
    assert all(told) if failed else not any(told)
    # A finished answer needs no warning. A missing one must not read as if there was nothing.
    assert any("did not load properly" in row for row in out["unknowns"]) == bool(failed and not found)
    assert (out["report_status"] == "completed") == found


NUMBERS = """<!doctype html><title>Tisch</title><main><h1>Tische</h1><article><h2>Tisch 1</h2><p>19:00</p></article>
<article><h2>Tisch 2</h2><p>20:00</p></article><article><h2>Tisch 3</h2><p>21:00</p></article>
<%s><button>1</button> <button>2</button> <button>3</button></%s></main>"""


OTHER_NAVIGATION = """<!doctype html><title>Mantel</title><main><h1>Tisch 1</h1><p>19:00</p></main>%s"""


@pytest.mark.parametrize("nav", [
    '<nav><a rel="prev" href="/a">Zurück</a> <a rel="next" href="/b">Weiter</a></nav>',
    '<nav><span aria-current="step">1</span> <a href="/b">2</a> <a href="/c">3</a></nav>',
    '<nav><a href="#a">1</a> <a href="#b">2</a></nav>'], ids=["next article", "steps", "contents"])
def test_other_navigation_does_not_make_a_result_partial(tmp_path, monkeypatch, nav):
    def script(call, view, controls, tools):
        return report({"label": "席", "semantic_role": "entity", "value": "Tisch 1", "text_selection": at(view, "Tisch 1")},
                      {"label": "時間", "semantic_role": "attribute", "entity_index": 0, "value": "19:00", "text_selection": at(view, "19:00")})

    out, calls = run(tmp_path, monkeypatch, OTHER_NAVIGATION % nav, script)
    assert out["report_status"] == "completed" and len(calls) == 1, out["unknowns"]


@pytest.mark.parametrize("tag,offered", [("fieldset", False), ("nav", True)])
def test_numbers_count_as_pages_only_in_the_page_navigation(tmp_path, monkeypatch, tag, offered):
    def script(call, view, controls, tools):
        return report({"label": "席", "semantic_role": "entity", "value": "Tisch 1", "text_selection": at(view, "Tisch 1")})

    out, calls = run(tmp_path, monkeypatch, (NUMBERS % (tag, tag)).replace("<button>2", '<button aria-current="page">2') , script)
    assert any((call["view"].get("prior") or {}).get("list_has_another_page") for call in calls) == offered
    assert (out["report_status"] == "partial") == offered, out


def test_a_whole_list_of_short_rows_is_there_for_the_first_decision(tmp_path, monkeypatch):
    rows = "".join(f"<article><h2>Zug {n}</h2><p>{n}:15</p><p>{n} €</p></article>" for n in range(100, 180))

    def script(call, view, controls, tools):
        return report({"label": "列車", "semantic_role": "entity", "value": "Zug 179", "text_selection": at(view, "Zug 179")},
                      {"label": "価格", "semantic_role": "attribute", "entity_index": 0, "value": "179 €", "text_selection": at(view, "179 €")})

    out, calls = run(tmp_path, monkeypatch, f"<!doctype html><title>Fahrplan</title><main>{rows}</main>", script)
    assert len(calls) == 1 and out["report_status"] == "completed", out
    assert out["observations"][1]["native_entity_index"] == 0


def test_reading_the_same_lines_again_ends_in_a_report(tmp_path, monkeypatch):
    page = SHOP % "".join(f"<div><h2>Artikel {n}</h2><div>{n} €</div></div>" for n in range(10, 15))

    def script(call, view, controls, tools):
        if "inspect_browser_evidence" in tools:
            return "inspect_browser_evidence", {"source_id": 0, "queries": [f"Artikel {10 + call % 5}"]}
        return report({"label": "品", "semantic_role": "entity", "value": "Artikel 12", "text_selection": at(view, "Artikel 12")},
                      status="partial", unknowns=["在庫"])

    out, calls = run(tmp_path, monkeypatch, page, script)
    assert calls[2]["tools"] == {"record_browser_evidence"}, [call["tools"] for call in calls]
    assert [row["value"] for row in out["observations"]] == ["Artikel 12"] and "在庫" in out["unknowns"]


TRAIN = """<div class="col"><h3>%s</h3><div class="flex wide py"><div class="flex name"><span>%s</span><a href="#">Regional</a></div>
<div class="flex time"><i>Ab</i><b>%s</b></div><div class="flex time"><i>An</i><b>%s</b></div></div>
<div class="fare flex wide"><button class="flex fare"><p>Klasse 2</p><p>%s €</p></button><button class="flex fare"><p>Klasse 1</p><p>99 €</p></button></div></div>"""
HOTEL = """<div role="listitem"><div class="x1"><h3 class="t">%s</h3><p>Neues Fenster</p></div><div class="x1"><a href="#">Mitte</a><i>Karte</i><b>U-Bahn</b></div>
<div class="x2 y"><h4 class="room">Zimmer %s</h4><div>%s–%s</div><div>%s €</div></div></div>"""
STAY = """<div class="box wide"><div class="dir name">%s</div><div class="dir info">%s</div><div class="dir info">%s–%s</div><div class="dir cost">%s €</div></div>"""
WARE = """<div class="thumb"><h4 class="price">%s</h4><h4><a href="#">%s</a></h4><p>%s–%s</p><p>%s €</p></div>"""


@pytest.mark.parametrize("card", [TRAIN, HOTEL, STAY, WARE],
                         ids=["blocks in a card", "blocks of one class in a marked row", "plain texts", "two headings"])
@pytest.mark.parametrize("every", [False, True], ids=["one item", "all items"])
def test_the_parts_of_a_card_belong_to_its_item(tmp_path, monkeypatch, card, every):
    names = ["Zug 11", "Zug 12", "Zug 13"]
    cards = "".join(card % ("Strecke" if card is TRAIN else name, "Preis" if card in (HOTEL, STAY) else name, f"0{n}:15", f"1{n}:45", 20 + n)
                    for n, name in enumerate(names)) if card is not WARE else "".join(
        card % (f"Angebot {n}", name, f"0{n}:15", f"1{n}:45", 20 + n) for n, name in enumerate(names))

    def script(call, view, controls, tools):
        rows = names if every else names[1:2]
        own = rows.index("Zug 12")
        return report(*({"label": "列車", "semantic_role": "entity", "value": name, "text_selection": at(view, name)} for name in rows),
                      {"label": "価格", "semantic_role": "attribute", "entity_index": own, "value": "21 €", "text_selection": at(view, "21 €")},
                      {"label": "他", "semantic_role": "attribute", "entity_index": own, "value": "22 €", "text_selection": at(view, "22 €")})

    out, _ = run(tmp_path, monkeypatch, f"<!doctype html><title>Plan</title><style>.flex{{display:flex}}</style><main>{cards}</main>", script)
    linked = {row["label"]: row.get("native_entity_index") for row in out["observations"]}
    assert linked["価格"] == (1 if every else 0) and linked.get("他") is None, out["observations"]
    assert out["report_status"] == "partial" and any("他" in row for row in out["unknowns"])


ITEM = '<div class="item"><img alt=""><div class="info"><b class="n">%s</b><p class="p">%s €</p></div></div>'
ODD = {
    "no picture": '<div class="item bare"><div class="info"><b class="n">%s</b><p class="p">%s €</p></div></div>',
    "a badge": '<div class="item sold"><span class="tag">Ausverkauft</span><section class="body"><b class="n">%s</b><p class="p">%s €</p></section></div>'}


@pytest.mark.parametrize("odd", ODD)
@pytest.mark.parametrize("group", ['<div class="day"><p>Tag</p><div>%s</div></div>', "<ul><li><p>Tag</p><div>%s</div></li></ul>"], ids=["groups", "marked rows"])
@pytest.mark.parametrize("before", [1, 3])
def test_a_card_that_differs_from_its_neighbours_does_not_get_their_price(tmp_path, monkeypatch, odd, group, before):
    cards = "".join(ITEM % (f"Tasse {n}", 10 + n) for n in range(before)) + ODD[odd] % ("Schale", 19)
    page = "<!doctype html><title>Laden</title><main>" + group % cards + group % (ITEM % ("Kanne", 31) + ITEM % ("Topf", 32)) + "</main>"

    for name, own, other in (("Schale", "19 €", "10 €"), ("Tasse 0", "10 €", "19 €")):
        def script(call, view, controls, tools):
            return report({"label": "品", "semantic_role": "entity", "value": name, "text_selection": at(view, name)},
                          *({"label": label, "semantic_role": "attribute", "entity_index": 0, "value": value, "text_selection": at(view, value)}
                            for label, value in (("価格", own), ("他", other))))

        out, _ = run(tmp_path / name, monkeypatch, page, script)
        linked = {row["label"]: row.get("native_entity_index") for row in out["observations"]}
        assert linked["価格"] == 0 and linked.get("他") is None, (name, out["observations"])


def layout(rnd):
    """A random shop page. Every item has its own price, and most layouts say too little to tell which."""
    count, box = rnd.randint(2, 5), rnd.choice(["div", "li", "article", "section", "tr", None])
    named = rnd.choice(["h3", "p", "div", "span", "b", "a"])
    priced = rnd.choice(["p", "div", "span", "b"])
    classes = rnd.choice([("", ""), ("name", "price"), ("text", "text"), ("text name", "text price")])
    first, note, breaks = rnd.random() < .6, rnd.random() < .5, rnd.random() < .15
    blocks, uneven = rnd.random() < .4, rnd.random() < .5
    items = []
    for n in range(count):
        name = f"Ware {chr(65 + n)}"
        cells = [f'<{named} class="{classes[0]}">{name}</{named}>', f'<{priced} class="{classes[1]}">{n + 11} €</{priced}>']
        if breaks:
            cells = [name, f"{n + 11} €"]
        if note and rnd.random() < .7:
            cells.insert(1, rnd.choice(["<p>Neu</p>", "<div>Gratis Versand</div>", '<span class="text">Beliebt</span>']))
        cells = cells if first else cells[::-1]
        if blocks and not breaks:
            # The parts of one item can sit in blocks that share some of their classes with each other.
            cells[0] = f'<div class="flex lead"><div class="flex big">{cells[0]}</div><p>Neu</p></div>'
            cells[-1] = f'<div class="flex end">{cells[-1]}<button class="flex">Kaufen</button><i>ab Lager</i></div>'
        if box == "tr":
            cells = [f"<td>{cell}</td>" for cell in cells]
        # Other pages leave line breaks between inline elements to the style sheet.
        items.append(("<br>" if breaks else "").join(cells))
    alike = list(items)
    if uneven and not breaks and box != "tr":
        # Some cards have a picture or a badge that their neighbours lack, or another box around the same texts.
        for n, item in enumerate(items):
            inner = rnd.choice(["div", "div", "section"])
            items[n] = (rnd.choice(["", '<img alt="">', '<span class="tag">Ausverkauft</span>'])
                        + (f"<{inner} class='info'>{item}</{inner}>" if rnd.random() < .7 else item))
    kind = rnd.choice(["", ' class="card"', None])
    kinds = ["", ' class="card"', ' class="wide"', ' class="card wide"']
    rows = [f"<{box}{kind if kind is not None else rnd.choice(kinds)}>{item}</{box}>" if box else item + "<br>" for item in items]
    # One element can also hold two items, such as a grid row or a slide. When those two are also built differently,
    # a price can still go to the wrong one. That limit is in docs/architecture-browser.md.
    if box and rnd.random() < .3:
        rows = [f"<{box} class='slide'>" + "".join(alike[n:n + 2]) + f"</{box}>" for n in range(0, count, 2)]
    body = "".join(rows)
    if box == "tr":
        head = "<tr><th>Ware</th><th>Preis</th></tr>" if rnd.random() < .5 else ""
        body = f"<table>{head}{body}</table>"
    elif box == "li":
        body = f"<ul>{body}</ul>"
    if rnd.random() < .4:
        # The whole list can be one of several alike groups, such as the days of a week.
        group = rnd.choice(["div", "section", "ul><li"])
        end = group.split(">")[0]
        body = "".join(f"<{group} class='day'><p class='date'>Tag {day}</p><div class='items'>{rows}</div></{end}>" for day, rows in (
            (1, body), (2, '<div class="card"><b>Tasse</b><i>97 €</i></div><div class="card"><b>Kanne</b><i>98 €</i></div>')))
    for _ in range(rnd.randint(0, 2)):
        tag = rnd.choice(["div", "section", "article", "main", "ul><li"])
        body = f"<{tag} class='band'>{body}</{tag.split('>')[0]}>" + rnd.choice(["", "<div class='band'>Hilfe<br>10 €</div>"])
    style = rnd.choice(["", "<style>span,b,a{display:block}</style>"])
    return f"<!doctype html><title>Laden</title>{style}<h1>{rnd.choice(['Angebote', 'Ware A'])}</h1>{body}", count


def test_no_random_layout_gives_an_item_the_price_of_another_one():
    import random
    from playwright.async_api import async_playwright
    from nullion.captured_rows import THIS, owner, page_marks
    from nullion.plugins.browser_plugin.adaptive_browser import _CAPTURE

    async def check():
        rnd, wrong, own = random.Random(11), [], 0
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            page = await browser.new_page()
            for _ in range(600):
                markup, count = layout(rnd)
                await page.set_content(markup)
                seen = await page.evaluate(_CAPTURE)
                text, marks = seen["text"], page_marks(seen["text"], seen["text_places"])

                def place(words):
                    at = text.rindex(words) if words == "Ware A" else text.index(words)
                    return at, at + len(words)

                for item in range(count):
                    for price in range(count):
                        cited = place(f"{price + 11} €")
                        if owner(marks, [place(f"Ware {chr(65 + item)}")], [(cited, cited)]) == THIS:
                            own += item == price
                            if item != price:
                                wrong.append((item, price, markup))
            await browser.close()
        return wrong, own

    wrong, own = asyncio.run(check())
    assert not wrong, (len(wrong), wrong[:3])
    assert own > 300

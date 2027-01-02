"""A finished browser answer has the date, the row and the pages that the site really showed."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Thread

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


def run(tmp_path, monkeypatch, page, script, *, max_steps=12, refused=(), connection=None):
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
                client=Provider(), principal_id="fixture", policy=policy, timeout=40,
                browser_mode="configured" if connection else "headless", browser_connection=connection))
        finally:
            server.shutdown()
    return out, calls


def at(view, text, *, last=None):
    """The lines that show this text, as a report cites them."""
    rows = view["page"].get("text_lines") or [  # The rest of a list comes without the wrapping of each line.
        {"index": int(line.partition(" ")[0]), "text": line.partition(" ")[2]} for line in view["page"]["numbered_lines"].split("\n")]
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






SHOP = """<!doctype html><title>Laden</title><main><h1>Angebote</h1>%s</main>"""
ITEMS = (("Mantel", 120, 79), ("Jacke", 95, 60), ("Schal", 30, 18))
LIST = "<ul>" + "".join(f"<li><h2>{name}</h2><div>statt {old} €</div><div>{new} €</div></li>" for name, old, new in ITEMS) + "</ul>"
TABLE = "<table><tr><th>Ware</th><th>vorher</th><th>jetzt</th></tr>" + "".join(
    f"<tr><td>{name}<br>neu</td><td>{old} €</td><td>{new} €</td></tr>" for name, old, new in ITEMS) + "</table>"




def cards(attributes, part="p"):
    return "".join(f"<div {attributes}><h3>{name}</h3><{part}>statt {old} €</{part}><{part}>{new} €</{part}></div>" for name, old, new in ITEMS)


FLAT = "".join(f"<h3>{name}</h3><p>{new} €</p>" for name, _, new in ITEMS)
COMPARED = ("<table><tr><th></th><th>Mantel</th><th>Jacke</th></tr><tr><td>Preis</td><td>79 €</td><td>60 €</td></tr></table>")




TWO_ROWS = "<table>" + "".join(f"<tr><td>{name}</td></tr><tr><td>{new} €</td></tr>" for name, _, new in ITEMS) + "</table>"
SPANNED = "<table>" + "".join(f"<tr><td rowspan=2>{name}</td><td>klein</td></tr><tr><td>{new} €</td></tr>" for name, _, new in ITEMS) + "</table>"
PLAIN_HEAD = "<table><tr><td>Ware</td><td>Mantel</td><td>Jacke</td></tr><tr><td>Preis</td><td>79 €</td><td>60 €</td></tr></table>"
ROLES = """<div role=table><div role=row><div role=cell>Ware</div><div role=cell>Mantel</div><div role=cell>Jacke</div></div>
<div role=row><div role=cell>Preis</div><div role=cell>79 €</div><div role=cell>60 €</div></div></div>"""




PLACES = "<ul><li><h3>Saal 1</h3><p>19:00</p></li><li><h3>Saal 2</h3><p>21:00</p></li></ul>"
PLACE_TABLE = "<table><tr><th>Saal</th><th>Zeit</th></tr><tr><td>Saal 1</td><td>19:00</td></tr><tr><td>Saal 2</td><td>21:00</td></tr></table>"
PLACE_CARDS = '<div class="s"><h3>Saal 1</h3><p>19:00</p></div><div class="s"><h3>Saal 2</h3><p>21:00</p></div>'
STRIP = '<div class="days">' + "".join(
    f'<button aria-current="{str(day == "So 28").lower()}">{day}</button>' for day in ("Sa 27", "So 28", "Mo 29")) + "</div>"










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






def page_strip(before, numbers, after, marked=None, arrow="‹"):
    """A page navigation. `before` and `after` say which of their arrows can be pressed."""
    def arrows(on):
        return "".join(f'<li><a role="button" href="#" aria-disabled="{str(not value).lower()}">{arrow}</a></li>' for value in on)
    return '<div role="navigation"><ul>' + arrows(before) + "".join(
        f'<li class="{"here" if number == marked else "page"}"><a href="#">{number}</a></li>' for number in numbers) + arrows(after) + "</ul></div>"


@pytest.mark.parametrize("before,numbers,after,marked,number,more", [
    # Two pages, as a train site shows them: every number is a link, and only the arrows say where the list ends.
    ([False], [1, 2], [True], 1, 1, True), ([True], [1, 2], [False], 2, 2, False),
    ([False, False], [1, 2], [True, True], None, 1, True), ([True, True], [1, 2], [False, False], None, 2, False),
    # Both sides the same, such as while the page loads, arrows that disagree, or none.
    ([False], [1, 2], [False], 2, None, True), ([True], [1, 2], [True], 2, None, True), ([True], [1, 2], [False, True], 2, None, True),
    ([True], [1, 2], [], 2, None, True), ([], [1, 2], [False], 2, None, True),
    # Three numbers: the marked one has to agree. In the last group of pages it can be another one.
    ([True], [1, 2, 3], [False], 3, 3, False), ([True], [1, 2, 3], [False], 2, 2, True), ([True], [11, 12, 13], [False], 12, 12, True),
    ([True], [11, 12, 13], [False], None, None, True), ([True], [11, 12], [False], 11, None, True), ([False], [1, 2, 3], [True], None, None, True),
    ([True], [1, 2, 3], [False], None, 3, False), ([True], [25, 26, 27], [False], 25, 25, True),
])
def test_the_arrows_of_a_page_navigation_say_where_the_list_ends(before, numbers, after, marked, number, more):
    [pager] = pagers(page_strip(before, numbers, after, marked))
    assert (pager["number"], pager["more"]) == (number, more), pager


@pytest.mark.parametrize("dots", ["…", "...", "⋯"])
def test_dots_that_are_a_control_say_that_there_are_more_pages(dots):
    [pager] = pagers(page_strip([True], [1, 2, 3], [False], 3, dots))
    assert (pager["number"], pager["more"]) == (3, True), pager


def pagers(html):
    import asyncio

    from playwright.async_api import async_playwright

    from nullion.plugins.browser_plugin.adaptive_browser import _PAGE_NUMBERS
    from nullion.plugins.browser_plugin.browser_observation import CONTROL_DOM

    async def read():
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            page = await browser.new_page()
            await page.set_content(html)
            try:
                return await page.evaluate("() => {" + CONTROL_DOM + _PAGE_NUMBERS + "return pageNumbers([...document.querySelectorAll('a')], new Map()); }")
            finally:
                await browser.close()
    return asyncio.run(read())


def test_what_was_reported_from_a_view_is_known_after_it_was_closed(tmp_path, monkeypatch):
    page = """<!doctype html><title>蔵書</title><main><h1>雪の町</h1><button onclick="toggle()">所蔵館</button><div id="here"></div></main>
<script>function toggle() { const here = document.querySelector('#here');
  here.innerHTML = here.innerHTML ? '' : '<h2>棚にあり</h2><ul><li>中央館</li><li>南館</li></ul>'; }</script>"""
    told = []

    def script(call, view, controls, _tools):
        if call in (1, 3):
            return "browser_control_action", {"target": controls["所蔵館"]["target"], "method": "click"}
        if call == 2:
            told.append(view["page"]["source_id"])
            return report(*({"label": "館", "semantic_role": "entity", "text_selection": at(view, name)} for name in ("中央館", "南館")),
                          status="partial", unknowns=["大活字版の所蔵館"])
        if call == 4:
            # The list is closed. The steps still say that it was reported, and what it left open.
            kept = next(row for row in view["your_steps_so_far"]["steps"] if row["did"] == "report")
            assert kept == {"step": 2, "did": "report", "facts_kept": 2, "source_ids": told, "still_missing": ["大活字版の所蔵館"]}
            return "inspect_browser_evidence", {"source_id": told[0], "queries": ["中央館"]}
        if call == 5:
            assert [row["items"] for row in view["already_reported"]["pages"]] == [["中央館", "南館"]]
        return report(status="partial", unknowns=["大活字版の所蔵館"])

    out, calls = run(tmp_path, monkeypatch, page, script)
    assert len(calls) >= 5 and [row["value"] for row in out["observations"] if row["semantic_role"] == "entity"] == ["中央館", "南館"], out
    assert out["report_status"] == "partial" and "大活字版の所蔵館" in out["unknowns"]


STYLED = """<!doctype html><title>Fahrplan</title><main>%s<nav><ul>%s</ul></nav></main>"""








NUMBERS = """<!doctype html><title>Tisch</title><main><h1>Tische</h1><article><h2>Tisch 1</h2><p>19:00</p></article>
<article><h2>Tisch 2</h2><p>20:00</p></article><article><h2>Tisch 3</h2><p>21:00</p></article>
<%s><button>1</button> <button>2</button> <button>3</button></%s></main>"""


OTHER_NAVIGATION = """<!doctype html><title>Mantel</title><main><h1>Tisch 1</h1><p>19:00</p></main>%s"""








@pytest.mark.parametrize("shown,names,index,ours", [
    ("Laden 5", ["Laden 5"], 0, True), ("Laden 55", ["Laden 5"], 0, False), ("", ["Laden 5"], 0, False),
    ("東京店", ["大阪店"], 0, False), ("4,5 Sterne\nladen  5\nAnsehen", ["Laden 5", "Laden 6"], 0, True),
    # A larger model that nobody reported, and two branches with one name.
    ("iPhone 16 Pro", ["iPhone 16"], 0, False), ("Similar to Laden 5", ["Laden 5"], 0, False), ("Laden 5", ["Laden 5", "Laden 5"], 0, False),
])
def test_a_link_belongs_to_the_one_item_that_it_names(shown, names, index, ours):
    from nullion.plugins.browser_plugin.browser_citations import Citation
    from nullion.plugins.browser_plugin.browser_use_adapter import _is_link_of

    page = {"attributes": [{"attribute": "href", "value": "https://example.org/5", "of": shown}]}
    place = Citation(page, "", "", ("captured_dom_attribute", index, None, None), kind="captured_dom_attribute")
    assert _is_link_of(place, "not_cited", names[0], names) is ours


def test_the_links_of_the_results_are_read_and_empty_reads_end(tmp_path, monkeypatch):
    seen = []

    def script(call, view, controls, tools):
        read = (view.get("prior") or {}).get("attribute_read") or {}
        seen.append(read)
        if "read_browser_attributes" in tools:
            return "read_browser_attributes", {"selector": "ul a" if call == 1 else "main b", "attributes": ["href" if call < 3 else "class"]}
        return report({"label": "店", "semantic_role": "entity", "value": "Laden 5", "text_selection": at(view, "Laden 5")},
                      {"label": "リンク", "semantic_role": "attribute", "entity_index": 0, "source_id": 0, "attribute_index": 0})

    rows = "".join(f'<li><a href="/laden/{n}">Laden {n}</a></li>' for n in range(5, 9))
    page = f'<!doctype html><title>Läden</title><main><b>Liste</b><ul>{rows}<li><a href="/k?session=geheim">Konto</a><a href="/k#access_token=geheim">Konto</a><a href="http://ich:geheim@localhost/k">Konto</a></li></ul></main>'
    out, calls = run(tmp_path, monkeypatch, page, script)
    links = [row["value"].split("/", 3)[3] for row in seen[1]["attributes"]]
    assert links == ["laden/5", "laden/6", "laden/7", "laden/8"], seen
    assert "href" in seen[3]["allowed"] and len(calls) == 4, seen
    assert out["observations"][1]["value"].endswith("/laden/5") and out["report_status"] == "completed", out


def _numbers(*parts, after="", tag="ul", part="li"):
    """A box with these numbers. One in brackets is plain text, one with a minus is switched off."""
    def inside(text):
        if text[0] == "[" or text == "…":
            return text.strip("[]")
        return f"<button disabled>{text[1:]}</button>" if text[0] == "-" else f"<a href=#{text}>{text}</a>"
    return f"<div><{tag}>{''.join(f'<{part}>{inside(text)}</{part}>' for text in parts)}</{tag}>{after}</div>"


@pytest.mark.parametrize("above,in_card,below,offered", [
    ("", "", _numbers("[1]", "2", "3", "…", "9", after="<a href='#n' aria-label='weiter'></a>"), True),
    ("", "", _numbers("1", "[2]", "3", tag="div", part="span"), True),
    (_numbers("[1]", "2", "3"), "", _numbers("[1]", "2", "3"), True),
    # Guests above the list, in a form, sizes in every card, rooms, an own rating and the steps of a booking.
    (_numbers("1", "-2", "3", "4"), "", "", False), ("", "", f"<form>{_numbers('1', '[2]', '3', '4')}</form>", False),
    ("", _numbers("1", "2", "-3", "4"), "", False), ("", _numbers("1", "2", "[3]", "4"), "", False),
    (_numbers("1", "[2]", "3"), "", "", False), ("", "", _numbers("1", "2", "3", "-4", "5"), False),
    (_numbers("1", "[2]", "3", tag="ol"), "", "", False),
    # Guests above and page numbers below. And two different boxes below, where nothing tells which one turns the page.
    (_numbers("1", "[2]", "3", "4"), "", _numbers("[1]", "2", "3"), True),
    ("", "", _numbers("1", "[2]", "3", "4") + "<p>Zimmer</p>" + _numbers("[1]", "2", "3"), False),
    ("", "", _numbers("1", "2", "3"), False), ("", "", _numbers("1", "[2]", "[3]"), False), ("", "", _numbers("38", "[39]", "40"), False),
    ("", "", f"<section>{_numbers('[1]', '2', '3')}{_numbers('4', '5', '6')}</section>", False),
    ("", "", f"<table><tr><td>{_numbers('[1]', '2', '3')}</td></tr></table>", False),
    (_numbers("1", "[2]", "3"), "", "<nav><a href='#1'>1</a> <b aria-current=page>2</b> <a href='#3'>3</a></nav>", True),
])
def test_page_numbers_outside_a_navigation_element_are_offered(tmp_path, monkeypatch, above, in_card, below, offered):
    seen = []

    def script(call, view, controls, tools):
        seen.append(view.get("prior") or {})
        return report({"label": "店", "semantic_role": "entity", "value": "Laden 5", "text_selection": at(view, "Laden 5")},
                      status="partial", unknowns=["もう一軒"]) if call == 1 else report(status="partial", unknowns=["もう一軒"])

    rows = "".join(f"<li><a href='/laden/{n}'>Laden {n}</a><p>{n}0 €</p>{in_card}</li>" for n in range(5, 9))
    page = f"<!doctype html><title>Läden</title><main><h1>Liste</h1>{above}<ul>{rows}</ul>{below}</main>"
    run(tmp_path, monkeypatch, page, script)
    assert any("list_has_another_page" in prior for prior in seen) is offered, seen


def test_a_form_with_a_field_called_children_is_still_read(tmp_path, monkeypatch):
    def script(call, view, controls, tools):
        return report({"label": "便", "semantic_role": "entity", "value": "Flug 7", "text_selection": at(view, "Flug 7")},
                      {"label": "価格", "semantic_role": "attribute", "entity_index": 0, "value": "70 €", "text_selection": at(view, "70 €")})

    rows = "".join(f"<li><b>Flug {n}</b><p>{n}0 €</p></li>" for n in range(5, 9))
    page = f"<!doctype html><title>Flüge</title><form><p>Kinder</p><input name=children><input name=childNodes></form><form></form><ul>{rows}</ul>"
    out, _ = run(tmp_path, monkeypatch, page, script)
    assert out["report_status"] == "completed" and out["observations"][1]["native_entity_index"] == 0, out




TRAIN = """<div class="col"><h3>%s</h3><div class="flex wide py"><div class="flex name"><span>%s</span><a href="#">Regional</a></div>
<div class="flex time"><i>Ab</i><b>%s</b></div><div class="flex time"><i>An</i><b>%s</b></div></div>
<div class="fare flex wide"><button class="flex fare"><p>Klasse 2</p><p>%s €</p></button><button class="flex fare"><p>Klasse 1</p><p>99 €</p></button></div></div>"""
HOTEL = """<div role="listitem"><div class="x1"><h3 class="t">%s</h3><p>Neues Fenster</p></div><div class="x1"><a href="#">Mitte</a><i>Karte</i><b>U-Bahn</b></div>
<div class="x2 y"><h4 class="room">Zimmer %s</h4><div>%s–%s</div><div>%s €</div></div></div>"""
STAY = """<div class="box wide"><div class="dir name">%s</div><div class="dir info">%s</div><div class="dir info">%s–%s</div><div class="dir cost">%s €</div></div>"""
WARE = """<div class="thumb"><h4 class="price">%s</h4><h4><a href="#">%s</a></h4><p>%s–%s</p><p>%s €</p></div>"""




ITEM = '<div class="item"><img alt=""><div class="info"><b class="n">%s</b><p class="p">%s €</p></div></div>'
ODD = {
    "no picture": '<div class="item bare"><div class="info"><b class="n">%s</b><p class="p">%s €</p></div></div>',
    "a badge": '<div class="item sold"><span class="tag">Ausverkauft</span><section class="body"><b class="n">%s</b><p class="p">%s €</p></section></div>'}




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

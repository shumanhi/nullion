"""A card with one link over all of it, and no name on that link, still gives its item a link."""
import os

import pytest

from tests.e2e.test_browser_reported_facts_match_the_page import at, report, run

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")

CARD = """<div class="card" style="position:relative"><a href="/zimmer/%s" aria-labelledby="t%s" style="position:absolute;inset:0"></a>
<a href="/zimmer/%s"><img alt="" width="9" height="9"></a><div id="t%s">Haus in Hudson</div><div>%s</div><div>%s €</div>%s</div>"""


@pytest.mark.parametrize("link,more,found", [("%s?p=1", "", "/zimmer/2?p=1"), ("alle#%s", "", None), ("%s?p=1", '<a href="/gastgeber/7">😀 Mara</a>', None)], ids=["one address", "one for all", "two addresses"])
def test_an_item_gets_the_only_address_of_its_card(tmp_path, monkeypatch, link, more, found):
    page = "<!doctype html><title>Häuser</title><main><h1>😀 Häuser</h1><div>%s</div></main>" % "".join(
        CARD % (link % n, n, link % n, n, name, 400 + n, more) for n, name in enumerate(("Eulennest", "Sonnenhof", "Atelier"), 1))

    def script(_turn, view, _controls, _names):
        return report({"label": "Haus", "semantic_role": "entity", "text_selection": at(view, "Sonnenhof")},
                      {"label": "Preis", "semantic_role": "attribute", "entity_index": 0, "text_selection": at(view, "402 €")})

    out, _calls = run(tmp_path, monkeypatch, page, script)
    address = out["observations"][0].get("own_url")
    assert address is None if found is None else address.endswith(found), out


def test_a_read_address_of_a_card_is_sure_although_its_link_has_more_words(tmp_path, monkeypatch):
    page = "<!doctype html><title>Häuser</title><main><h1>Häuser</h1><div>%s</div></main>" % "".join(
        CARD.replace('aria-labelledby="t%s"', 'aria-label="%s: 詳細を見る"') % (n, name, n, n, name, 400 + n, "")
        for n, name in enumerate(("Eulennest", "Sonnenhof", "Atelier"), 1))

    def script(_turn, view, _controls, tools):
        if not (view.get("prior") or {}).get("attribute_read") and "read_browser_attributes" in tools:
            return "read_browser_attributes", {"selector": "a[aria-label^=Sonnenhof]", "attributes": ["href"]}
        return report({"label": "Haus", "semantic_role": "entity", "value": "Sonnenhof", "text_selection": at(view, "Sonnenhof")},
                      {"label": "Adresse", "semantic_role": "attribute", "entity_index": 0, "source_id": 0, "attribute_index": 0})

    out, _calls = run(tmp_path, monkeypatch, page, script)
    row = out["observations"][1]
    assert row["value"].endswith("/zimmer/2") and "not_confirmed_for" not in row and not out["unknowns"], out

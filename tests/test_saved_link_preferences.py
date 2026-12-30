"""A saved link preference reaches the plan from the planner's own quoted decision."""
import pytest

from nullion.request_outcomes import _saved_link_fields, apply_scope, saved_link_decision, scope_properties

SAVED = "- 映画のおすすめには予告編のリンクを付ける。\n- Keep replies short."
QUOTE = "映画のおすすめには予告編のリンクを付ける。"


def link(quote=QUOTE, label="予告編"):
    return {"label": label, "quote": quote, "link_authority": "publisher"}


@pytest.mark.parametrize("links,fields,expected", [
    ([link()], [], ["saved_link_1"]),
    ([], [], []),
    # Only text that really is saved can add a link.
    ([link("ポスターのリンクを付ける。")], [], []),
    ([link(), link()], [], ["saved_link_1"]),
    # The planner already has this link among the requested fields.
    ([link()], [{"id": "t", "label": "予告編", "kind": "source_link"}], []),
    ([link()], [{"id": "t", "label": "別", "kind": "source_link", "request_excerpt": QUOTE}], []),
])
def test_only_a_quoted_saved_preference_becomes_an_optional_link(links, fields, expected):
    compiled = _saved_link_fields(links, fields, (SAVED, None))
    assert [field["id"] for field in compiled] == expected
    assert all(field["role"] == "optional_if_available" for field in compiled)


@pytest.mark.parametrize("available", [True, False])
def test_the_plan_decides_on_saved_links_only_with_saved_context(available):
    outcomes = scope_properties(validate_update_tokens=False, planner=True)["required_outcomes"]
    plan = saved_link_decision(outcomes, required=available)["items"]["properties"]["itemized"]
    assert ("saved_links" in plan["properties"]) is available
    assert ("saved_links" in plan["required"]) is available


SITE_QUOTE = "Include direct Clips trailers with all movie recommendations."
SITE_LINK = {**link(SITE_QUOTE, "Trailer"), "site": "clips.com", "word": "trailer", "qualifier": "official"}


@pytest.mark.parametrize("change,expected", [
    ({}, True), ({"site": "evil.test"}, False), ({"word": "poster"}, False), ({"word": "clips"}, False),
    ({"link_authority": "item_page"}, False),
])
def test_the_site_and_word_come_from_the_saved_text(change, expected):
    field, = _saved_link_fields([{**SITE_LINK, **change}], [], (SITE_QUOTE,))
    assert (field.get("link_site") == "clips.com") is expected


@pytest.mark.parametrize("address,kept", [
    ("https://clips.com/find?q={searchTerms}", True), ("https://www.clips.com/find/{searchTerms}", True),
    ("https://m.clips.com/find?a=1&q={searchTerms}&b=2", True),
    # Another site, no place for the words, or the words anywhere but in the path or query.
    ("https://evil.test/find?q={searchTerms}", False), ("https://clips.com.evil.test/?q={searchTerms}", False),
    ("https://{searchTerms}.clips.com/find", False), ("https://clips.com/find?q=films", False),
    ("https://clips.com/#{searchTerms}", False), ("http://clips.com/find?q={searchTerms}", False),
    ("https://user:pw@clips.com/?q={searchTerms}", False), ("https://clips.com/{lang}/?q={searchTerms}", False),
    ("https://clips.com/?q={searchTerms}&w={searchTerms}", False), ("javascript:{searchTerms}", False),
    # A browser can read these as another host, or not at all.
    ("https://evil.test\\.clips.com/?q={searchTerms}", False), ("https://evil.test%2f.clips.com/?q={searchTerms}", False),
    ("https://clips.com]/?q={searchTerms}", False), ("https://clips.com:22/?q={searchTerms}", False),
    ("https://clips.com/?q={searchTerms} x", False),
])
def test_only_the_named_sites_own_search_is_kept(address, kept):
    saved, = _saved_link_fields([{**SITE_LINK, "site_search": address}], [], (SITE_QUOTE,))
    planned = scope({}, saved_links=[], fields=[{**PLANNED, **SITE, "site_search": address}])["list"]["itemized"]["fields"]
    for field in (saved, *(row for row in planned if row["id"] == "t")):
        assert field.get("link_site") == "clips.com" and field.get("link_search") == (address if kept else None)


def scope(outcomes, **plan):
    return apply_scope(outcomes, {"required_outcomes": [{"id": "list", "description": "New movies", "itemized": {
        "allow_alternative_items": True, "timing": [],
        "answer": {"id": "name", "label": "Name", "kind": "fact", "presentation": "item_identity"},
        "fields": [], **plan}}]}, [], user_message="New movies", preference_sources=(SITE_QUOTE,))


@pytest.mark.parametrize("links,expected", [
    ([], 0), ([SITE_LINK], 1), ([{"label": "Trailer"}], 0), ("bad", 0),
])
def test_a_plan_with_a_saved_link_decision_is_admitted(links, expected):
    fields = scope({}, saved_links=links)["list"]["itemized"]["fields"]
    assert sum(bool(field.get("link_site")) for field in fields) == expected
    assert any(field["id"] == "name" for field in fields)


PLANNED = {"id": "t", "label": "Clips trailer", "kind": "source_link", "role": "optional_if_available",
           "link_authority": "publisher", "request_excerpt": SITE_QUOTE}
SITE = {"site": "clips.com", "word": "trailer"}


@pytest.mark.parametrize("planned,links,expected", [
    # The planner can name the site on the field, on the saved link, or on both.
    ({**PLANNED, **SITE}, [], True), (PLANNED, [SITE_LINK], True), ({**PLANNED, **SITE}, [SITE_LINK], True),
    ({**PLANNED, "label": "Trailer", "request_excerpt": "New movies"}, [SITE_LINK], True),
    (PLANNED, [], False),
    # Neither place can name a site that the user never wrote.
    ({**PLANNED, "site": "evil.test", "word": "trailer"}, [], False), (PLANNED, [{**SITE_LINK, "site": "evil.test"}], False),
    ({**PLANNED, **SITE, "request_excerpt": "Include Clips trailers for games."}, [], False),
    ({**PLANNED, "link_authority": "item_page"}, [SITE_LINK], False),
])
def test_a_planned_field_for_a_saved_link_keeps_the_site(planned, links, expected):
    before = dict(planned)
    first = scope({}, fields=[planned], saved_links=links)
    field, = [row for row in first["list"]["itemized"]["fields"] if row["kind"] == "source_link"]
    assert (field.get("link_site") == "clips.com" and field.get("link_word") == "trailer") is expected
    assert planned == before
    from nullion.agent_turn.link_lookup import lookup_fields
    # A saved wish can still name the site by its own label, once a page shows an address of it.
    wished = bool(field.get("lookup_preference")) and field["link_authority"] == "publisher"
    assert bool(lookup_fields({"list": {**first["list"], "required": True}})) is (expected or wished)
    # A resend can neither drop nor change the site.
    bare = {key: value for key, value in planned.items() if key not in SITE}
    for resent in (planned, bare, {**bare, "site": "evil.test", "word": "trailer"}):
        again, = [row for row in scope(first, fields=[resent], saved_links=[])["list"]["itemized"]["fields"]
                  if row["kind"] == "source_link"]
        assert (again.get("link_site") == "clips.com") is expected and again.get("link_site") != "evil.test"


RANK = {"id": "sort", "label": "Release date", "event": "release", "mode": "rank", "order_by_date": "newest_first"}
PERIOD = {"id": "day", "label": "Release date", "event": "release", "mode": "window", "role": "required_for_inclusion",
          "precision": "day", "date_window": {"start": "2026-12-03", "end": "2026-12-24"}}


@pytest.mark.parametrize("authority", ["publisher", "item_page"])
@pytest.mark.parametrize("timing", [[], [PERIOD], [PERIOD, RANK], [RANK, PERIOD]])
def test_a_resent_plan_keeps_its_stored_links(authority, timing):
    saved = {**SITE_LINK, "link_authority": authority}
    stored = scope({}, saved_links=[saved], timing=timing)
    assert any(field.get("saved_link") for field in stored["list"]["itemized"]["fields"])
    for links in ([saved], [], [{**saved, "label": "Video"}], [link(SITE_QUOTE, "Trailer")]):
        assert scope(stored, saved_links=links, timing=timing) == stored
    assert scope(stored, timing=timing) == stored
    copied = {"id": "saved_link_1", "label": "Trailer", "kind": "source_link", "role": "optional_if_available"}
    assert scope(stored, timing=timing, fields=[copied]) == stored


@pytest.mark.parametrize("site,search", [
    ("clips.com", "https://evil.test/?q={searchTerms}"), ("[bad", "https://clips.com/?q={searchTerms}"),
])
def test_a_plan_cannot_skip_the_check_of_a_search_address(site, search):
    field = {**PLANNED, "link_site": site, "link_word": "trailer", "link_search": search}
    fields = scope({}, saved_links=[], fields=[field])["list"]["itemized"]["fields"]
    assert not any("link_search" in row for row in fields)

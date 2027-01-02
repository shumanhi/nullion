"""A search that Nullion starts itself never carries the user's saved numbers, and still carries dates and counts."""
import pytest
from hypothesis import given, strategies as st

from nullion.agent_turn.discovery import _repeats_saved_details

PROFILE = "User profile:\nAddress: 77 Fixture Lane, New York\nPhone: +12125550142"
MEMORY = "trip: Lisbon from 2026-12-27 to 2027-01-03, 12/27/2026 10:30\n2 kids, bedtime 10:30\naccount 4455 6677 8899"


@pytest.mark.parametrize("text", [
    "Museum hours on Sunday, December 27, 2026", "Museum opening hours, 2026-12-27", "開館時間 2026年12月27日",
    "Movies for 2 adults on December 25, 2026", "10 best museums in New York", "Museum 10:30-17:30 on 12/27/2026"])
def test_dates_and_counts_can_be_searched(text):
    assert not _repeats_saved_details(text, "Is the museum open tomorrow?", profile=PROFILE, memory=MEMORY)


@pytest.mark.parametrize("text", [
    "near 77 Fixture", "call 212.555.0142", "212 / 555 / 0142", "(212) 555-0142", "212\u2013555\u20130142", "212\u2011555\u20110142",
    "\uff12\uff11\uff12\uff15\uff15\uff15\uff10\uff11\uff14\uff12", "Konto 4455-6677-8899"])
def test_saved_numbers_never_leave(text):
    assert _repeats_saved_details(text, "Is the museum open tomorrow?", profile=PROFILE, memory=MEMORY)
    assert not _repeats_saved_details(text, text, profile=PROFILE, memory=MEMORY)


def test_a_turn_without_saved_context_has_nothing_to_compare():
    assert not _repeats_saved_details("call 212 555 0142", "", profile=None, memory=None)


FULL = ("Address: 7 Fixture Lane, Apt 10, New York 10001\nAge: 34\nBorn: 5 March 1988\nPhone: +1 212 555 0142\nKids: 2, aged 4 and 7\n"
        "Adresse: Fixturestraße 7, 12345 Berlin\nEtage: 3\n住所: 本町10番地2号")


@pytest.mark.parametrize(("text", "request_text"), [
    ("cafes near 7 Fixture Lane", "cafes near me"), ("cafes near Fixture Lane 7", "cafes near me"),
    ("Fixture Lane no 7 cafes", "cafes near me"), ("7 E Fixture Lane", "cafes near me"), ("apartment 10 Fixture Lane", "cafes near me"),
    ("Fixture Lane 7 parking", "parking on Fixture Lane"), ("horoscope March 5", "my horoscope"), ("horoscope 5 March", "my horoscope"),
    ("kids aged 4 and 7", "activities for my children"), ("New York 10001", "New York hotels"),
    ("7 Fixturestraße Bäcker", "Bäcker hier"), ("Fixturestraße Nr. 7 Bäcker", "Bäcker hier"), ("本町2番", "近くのカフェ"),
    ("Fixturestr. 7", "Bäcker hier"), ("Fixture-Straße 7", "Bäcker hier"), ("Fixturelane 7", "cafes near me"),
    ("Fixture Ln 7", "cafes near me"), ("Apt10 cafes", "cafes near me")])
def test_a_short_saved_number_never_leaves_with_its_words(text, request_text):
    assert _repeats_saved_details(text, request_text, profile=FULL, memory=None)
    assert not _repeats_saved_details(text, text, profile=FULL, memory=None)


@pytest.mark.parametrize(("text", "request_text"), [
    ("Hotel Nord March 9-10, 2027, 2 adults, 1 night", "Hotel Nord on March 9, 2027"), ("New York hotels January 10", "New York hotels"),
    ("ホテル 3月9日 2名 10時", "ホテル")])
def test_a_day_or_a_count_is_not_a_saved_detail(text, request_text):
    assert not _repeats_saved_details(text, request_text, profile=FULL, memory=None)


def test_the_log_names_the_reason_and_nothing_of_the_text(caplog):
    assert _repeats_saved_details("Fixture Lane 7", "cafes", profile=FULL, memory=None)
    assert _repeats_saved_details("call 212 555 0142", "cafes", profile=FULL, memory=None)
    said = [row.getMessage() for row in caplog.records]
    assert [line.rsplit("=", 1)[1] for line in said] == ["short_number_with_its_words", "saved_number"]
    assert not any(part in " ".join(said) for part in ("7", "Fixture", "212"))


@pytest.mark.parametrize("text", [
    "call 0312456789", "call 03 12 45 67 89", "call 12 45", "call 45.67.89", "12-45-67", "+31 2456789", "３１ ２４ ５６ ７８",
    "booking AB 4455 6677 8899", "booking 44-55-66", "booking 6677.8899",
    "born 5/3/1988", "born 1988-03-05", "horoscope March 05", "5th of March horoscope", "near 007 Fixture Lane"])
def test_a_piece_of_a_saved_number_or_another_spacing_never_leaves(text):
    profile = "Address: 7 Fixture Lane\nBorn: 5 March 1988\nPhone: 03 12 45 67 89"
    assert _repeats_saved_details(text, "my question", profile=profile, memory="booking AB445566778899")


@pytest.mark.parametrize("text", ["Hotel Nord March 9-10 2027 2 adults", "10-12 Uhr", "Bus 45, 12 Personen", "opening hours 10:30-17:45"])
def test_ordinary_dates_and_counts_beside_such_numbers_still_go_out(text):
    profile = "Address: 7 Fixture Lane, Apt 10\nPhone: 03 12 45 67 89"
    assert not _repeats_saved_details(text, "my question", profile=profile, memory="booking AB445566778899")


@pytest.mark.parametrize(("address", "held"), [
    ("https://a.test/s?ort=New+York&von=2031-01-08&bis=2031-01-09&personen=2", False), ("https://a.test/hotels/new-york?q=10+best", False),
    ("https://a.test/form?who=Mira%20Fixture", True), ("https://a.test/in/mirafixture", True), ("https://a.test/?next=%2Fx%3Fmail%3Dmira%2540b.test", True),
    ("https://a.test/?mail=mira@b.test", True), ("https://a.test/route?from=Fixture+Lane", True), ("https://a.test/route?from=77+Fixture", True),
    ("https://a.test/call/212-555-0142", True), ("https://a.test/k?konto=445566778899", True), ("https://fixture.test/mira", True), ("https://fixture.test/hotels", False), ("https://mirafixture.test/", True),
    ("https://fixture-mira.test/", True), ("https://a.test/u/fixture", True), ("https://a.test/fixture.html", True), ("https://a.test/#mira", True),
    ("https://a.test?who=Mira+Fixture", True), ("https://a.test/?n=Fixture", True), ("https://a.test/fixture-park?q=fixture+park", False),
    ("https://a.test/?ort=New+York&von=2031-01-07&bis=01/07/2031", False), ("https://a.test/?ort=New+York&geboren=1988-01-07", True)])
def test_a_planned_address_carries_no_saved_detail(address, held):
    from nullion.agent_turn.discovery import without_saved_details

    context = {"user_profile_context": "User profile:\nName: Mira Fixture\nEmail: mira@b.test\nPhone: +12125550142\nAddress: 77 Fixture Lane, Apt 7, New York",
               "known_user_context": MEMORY}
    plan = {"initial_public_search": ["x"], "backup_public_pages": [address, "https://c.test/"], "named_site_search_pages": [address]}
    found = without_saved_details({"user_message": "Hotels am 8. Januar", "tool_flow_context": context}, plan)
    assert found == ({"initial_public_search": ["x"], "backup_public_pages": ["https://c.test/"]} if held else plan)
    # What the person wrote may go out.
    asked = {"user_message": f"Mira Fixture, mira@b.test, 77 Fixture Lane, 212-555-0142, 445566778899, {address}", "tool_flow_context": context}
    assert without_saved_details(asked, plan) == plan


PERSON = {"user_profile_context": "Name: Mira Fixture\nEmail: mira@b.test\nPhone: +12125550142\nAddress: 77 Fixture Lane, Apt 7, New York"}
OWN = "https://mirafixture.test/album"


def _open(address, *, request="Hotels am 8. Januar", tool="browser_read_pages", flow=None, **turn):
    from nullion.agent_turn.discovery import held_address_result
    from nullion.tools import ToolInvocation

    arguments = {"pages": [{"url": "https://c.test/"}, {"url": address}]} if tool == "browser_read_pages" else {"url": address}
    return held_address_result({"user_message": request, "tool_flow_context": {**PERSON, **(flow or {})}, **turn},
                               ToolInvocation("call", tool, "web:a", arguments))


@pytest.mark.parametrize("tool", ["browser_read_pages", "browser_navigate", "browser_run_task", "web_fetch", "file_download"])
def test_a_later_step_opens_no_made_up_address_with_a_saved_detail(tool):
    for address in (OWN, "https://a.test/?who=Mira+Fixture", "a.test/call/2125550142"):
        held = _open(address, tool=tool)
        assert held.status == "failed" and held.output["executed"] is False and held.output["held_addresses"] == [address]
    assert _open("https://a.test/hotels?q=new+york", tool=tool) is None
    # A connected account gets what it needs, and a form can be filled in.
    assert _open(OWN, tool="connector_request") is None and _open("x", tool="browser_type_field") is None


def test_the_own_pages_of_the_person_still_open():
    from nullion.tools import ToolResult

    page = ToolResult("read", "browser_read_pages", "completed", {"pages": [{"links": [{"url": OWN}]}]})
    for known in ({"request": f"Öffne {OWN}"}, {"request": "Öffne mirafixture.test"}, {"flow": {"known_user_context": f"Web: {OWN}"}},
                  {"flow": {"known_user_context": "Web: https://www.mirafixture.test"}}, {"tool_results": [page]},
                  {"messages": [{"role": "assistant", "content": [{"type": "text", "text": f"Siehe {OWN}"}]}]}):
        assert _open(OWN, **known) is None and _open(f"{OWN}/2", **known) is None
    # The site is named, so the page of this person there is meant. Contact details still stay out of its address.
    for request in ("Abre mi perfil de Fotobook", "foto book の私のページ"):
        assert _open("https://www.fotobook.test/in/mira-fixture", request=request) is None
        assert _open("https://www.fotobook.test/find?mail=mira@b.test", request=request) is not None
        assert _open("https://www.fotobook.test/find?name=Mira+Fixture", request=request) is not None


def test_what_the_model_wrote_itself_makes_no_address_known():
    from nullion.tools import ToolResult

    refused = ToolResult("first", "browser_navigate", "failed", _open(OWN, tool="browser_navigate").output)
    plan = ToolResult("plan", "request_tool_scope", "completed", {"initial_public_pages": [OWN]})
    program = ToolResult("program", "code_mode", "completed", {"value": OWN})
    written = [{"role": "user", "content": "x"}, {"role": "assistant", "content": [
        {"type": "text", "text": OWN}, {"type": "tool_use", "id": "1", "name": "browser_navigate", "input": {"url": OWN}}]}]
    assert _open(OWN, tool_results=[refused, plan, program], messages=written) is not None


@given(st.text(max_size=60), st.sampled_from(["browser_navigate", "web_fetch"]))
def test_no_odd_address_breaks_the_check(address, tool):
    for value in (address, f"https://{address}", f"https://a.test/{address}?{address}#{address}"):
        held = _open(value, tool=tool)
        assert held is None or held.output["held_addresses"] == [value]


@pytest.mark.parametrize(("address", "held"), [
    ("https://cityparks.test/rose-garden-hours", False), ("https://rose-hotel.test/rooms", False), ("https://rose.test/", False),
    ("https://a.test/?q=rose+garden", False), ("https://a.test/?who=Rose", True), ("https://a.test/u/rose", True), ("https://rose@a.test/", True)])
def test_a_name_of_one_word_counts_only_where_it_stands_alone(address, held):
    assert (_open(address, flow={"user_profile_context": "Name: Rose"}) is not None) is held


@pytest.mark.parametrize("address", [
    "https://mira-fixture:x@a.test/", "https://x:mira%20fixture@a.test/", "https://mira%40b.test:x@a.test/", "https://2125550142@a.test/",
    "https://fixture@known.test/page"])
def test_the_sign_in_part_of_an_address_carries_no_saved_detail(address):
    assert _open(address) is not None and _open(address, flow={"known_user_context": "Web: https://known.test/page"}) is not None


def test_only_the_name_of_the_site_itself_names_a_site():
    for host in ("page.evil.test", "page.evil.co.uk"):
        assert _open(f"https://{host}/mira-fixture", request="Summarize this page") is not None
        assert _open(f"https://{host}/mira-fixture", request="Mein Profil bei Evil") is None


def test_what_the_person_wrote_earlier_in_the_chat_can_be_used_again():
    address = "https://a.test/?tel=2125550142&name=Mira+Fixture"
    earlier = ["Suche nach Mira Fixture, 212-555-0142"]
    assert _open(address, flow={"earlier_person_words": earlier}) is None
    # An earlier answer is not their own words.
    assert _open(address, messages=[{"role": "assistant", "content": [{"type": "text", "text": earlier[0]}]}]) is not None

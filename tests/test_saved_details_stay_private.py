"""A search that Nullion starts itself never carries the user's saved numbers, and still carries dates and counts."""
import pytest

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

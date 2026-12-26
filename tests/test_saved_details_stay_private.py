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

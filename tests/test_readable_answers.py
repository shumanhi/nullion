"""Dates, open details and receipts read the way a person would write them."""
from dataclasses import replace
from datetime import date, datetime, timedelta

from hypothesis import given, strategies as st
import pytest

from nullion.chat_text import apply_presentation_preferences
from nullion.preferences import PresentationPolicy, Preferences, format_calendar_date, format_readable_date
from nullion.research_presentation import ResearchItem, ResearchItemField, _kind_row, _row, render_research_items
from nullion.response_sanitizer import _format_action_receipt, _prefix_account_tool_reply
from nullion.tools import ToolResult, _action_receipt

URL = "https://a.test/liste"
DAY = date.today() + timedelta(days=3)
NEAR = format_readable_date(DAY, "YYYY-MM-DD", today=date.today())


@pytest.fixture(autouse=True)
def preferences(monkeypatch):
    prefs = Preferences(timezone="UTC", date_format="YYYY-MM-DD", time_format="12h")
    monkeypatch.setattr("nullion.preferences.load_preferences", lambda: prefs)
    return prefs


def starts(clock="", note=None, day=DAY, label="Beginn", **more):
    value = f"{day.isoformat()} {clock}" if clock else day.isoformat()
    return ResearchItemField(label, "fact", value, source_day=day, occurrence=value, schedule_note=note, **more)


def items(*fields):
    return tuple(ResearchItem(f"Fest {index}", f"{URL}/{index}", (field,), "") for index, field in enumerate(fields))


@given(st.dates(date(2000, 1, 1), date(2100, 1, 1)), st.integers(-500, 500), st.sampled_from(["YYYY-MM-DD", "MM/DD/YYYY", "DD/MM/YYYY"]))
def test_a_date_in_words_names_one_day_and_a_chosen_format_stays(today, distance, chosen):
    day = today + timedelta(days=distance)
    shown = format_readable_date(day, chosen, today=today)
    if chosen != "YYYY-MM-DD":
        assert shown == format_calendar_date(day, chosen)
    elif abs(distance) > 180:
        assert datetime.strptime(shown, "%b %d, %Y").date() == day
    else:
        # Without a year, only one day this close has that month and day.
        close = [other for other in (today + timedelta(days=n) for n in range(-180, 181)) if f"{other:%b} {other.day}" == shown.split(", ")[1]]
        assert close == [day] and shown.startswith(f"{day:%a}")


def test_a_day_that_all_items_share_is_said_once_at_the_top():
    text = render_research_items(items(starts("22:00"), starts("21:00", "9 p.m. at Kesselhaus")), headline="Feste")
    assert text.count(NEAR) == 1 and f"**Feste**\n\n**Beginn:** {NEAR}\n\n**Fest 0**" in text
    assert "- **Beginn:** 10:00 PM\n" in text and "- **Beginn:** 9 p.m. at Kesselhaus\n" in text


def test_a_missing_time_is_said_once_when_no_page_gives_one():
    text = render_research_items(items(starts(), starts()))
    assert text.startswith(f"**Beginn:** {NEAR} · Start time not listed") and text.count("not listed") == text.count("Beginn") == 1
    some = render_research_items(items(starts(), starts("22:00")))
    assert some.startswith(f"**Beginn:** {NEAR}\n") and "- **Beginn:** Start time not listed" in some


@pytest.mark.parametrize("other", [
    starts("22:00", day=DAY + timedelta(days=1)), starts("22:00", label="Ende"), replace(starts("22:00"), date_unconfirmed=True),
    replace(starts("22:00"), statement="Beginnt um zehn."), replace(starts("22:00"), included_in_listing=True)])
def test_a_day_that_one_item_does_not_show_alike_stays_beside_each_item(other):
    text = render_research_items(items(starts("22:00"), other))
    assert text.startswith("**Fest 0**") and f"- **Beginn:** {NEAR}, 10:00 PM" in text


def test_a_single_pick_keeps_its_date():
    assert f"- **Beginn:** {NEAR}, 10:00 PM" in render_research_items(items(starts("22:00")))


def test_an_answer_in_another_language_gets_no_english_month(preferences):
    text = render_research_items(items(starts("22:00"), starts("21:00")), captions={"headline": "Gefunden"}, headline="")
    assert f"**Beginn:** {DAY.isoformat()}" in text and NEAR not in text


@pytest.mark.parametrize(("value", "shown"), [("Straße am See", "**Straße** am See"), ("STRASSE am See", "**Straße:** STRASSE am See")])
def test_a_repeated_label_is_cut_at_the_same_letters(value, shown):
    assert _row("Straße", value) == shown


def test_the_requested_kind_is_a_label_only_while_it_is_open():
    assert _kind_row("Queer dance party", "queer dance party") == ""
    assert _kind_row("Queer dance party", "a club night with drag") == "A club night with drag"
    assert _kind_row("Movie", "Movie theater") == "Movie theater"
    asked = ResearchItemField("Queer dance party", "fact", None, statement="A mixed crowd", requested_kind=True)
    other = ResearchItemField("Queer dance party", "fact", "club night", source_url="https://b.test/x", requested_kind=True)
    text = render_research_items((ResearchItem("Fest", URL, (asked, other), ""),))
    assert text.count("dance party") == 1 and "- **Queer dance party:** A mixed crowd (I couldn’t confirm this on the page)" in text
    assert "- Club night\n" in text and "[b.test](https://b.test/x)" in text.splitlines()[-1]


def test_several_switched_jobs_are_a_headline_and_their_names():
    receipt = _action_receipt(action="updated", object_type="cron", summary="Turned on 2 scheduled jobs. 1 could not be turned on.",
                              objects=["Météo", "予約"], not_done=["Alt: it was not found"])
    text = _format_action_receipt({"action_receipt": receipt})
    assert "**Turned on 2 scheduled jobs. 1 could not be turned on**\n\n- Météo\n- 予約\n\n**Not done**\n- Alt: it was not found" in text
    assert "Enabled" not in text and "Details" not in text
    receipt = _action_receipt(action="updated", object_type="cron", summary="Turned off 1 scheduled task. 1 was already off.",
                              objects=["Météo"], unchanged=["予約"])
    text = _format_action_receipt({"action_receipt": receipt})
    assert "1 was already off**\n\n- Météo\n\n**No change needed**\n- 予約" in text


@pytest.mark.parametrize("start", ["⏰ **Termin**", "**🔎 Termin**", "📅 Termin"])
def test_a_reply_with_an_icon_gets_no_second_one(start):
    read = ToolResult("c", "calendar_list", "completed", {"results": [{"summary": "Termin"}]})
    assert _prefix_account_tool_reply(start, [read]) == start
    assert _prefix_account_tool_reply("Termin", [read]) == "📅 Termin"
    assert apply_presentation_preferences(start, preferences=PresentationPolicy(emoji_level="expressive"), message_kind="research") == start


def inventory(*rows):
    from nullion.read_delivery import present_cron_inventory
    crons = [{"id": f"c{index}", "name": name, "enabled": on, "schedule_description": schedule,
              "next_run_description": "Dec 26, 2026 at 8:00 AM"} for index, (name, on, schedule) in enumerate(rows)]
    return present_cron_inventory(ToolResult("l", "list_crons", "completed", {
        "crons": crons, "matched_count": len(crons), "offset": 0, "has_more": False,
        "inventory_scope": {"workspace_scope": "one_workspace"}, "creator_attribution": {"filter": "all"}})).text


def test_the_list_of_tasks_answers_how_many_and_whether_any_is_on(monkeypatch):
    from datetime import UTC
    monkeypatch.setattr("nullion.crons._cron_timezone", lambda: UTC)
    text = inventory(("Météo", True, "At 7:00 AM (UTC)"), ("予約", False, "Custom schedule"), ("Bericht", False, "At 9:00 AM (Europe/Berlin)"))
    assert "**You have 3 scheduled tasks, 1 on and 2 off**\n\n**On**\n\n1. Météo · At 7:00 AM\n\n**Off**\n\n2. 予約\n3. Bericht · At 9:00 AM (Europe/Berlin)" in text.replace("  \n", "\n")
    off = inventory(("Météo", False, "Custom schedule (next check shown in your local time)"), ("予約", False, ""))
    assert "**You have 2 scheduled tasks, all turned off**\n\n1. Météo\n2. 予約" in off.replace("  \n", "\n")
    assert "1. Météo · Next: Dec 26, 2026 at 8:00 AM" in inventory(("Météo", True, "Custom schedule"))
    assert "You have 1 scheduled task, turned on" in inventory(("Météo", True, "")) and "no scheduled tasks" in inventory()


@given(st.sampled_from([1, 2, 3, 4, 5, 6, 10, 12, 15, 20, 30]))
def test_a_steady_rhythm_is_described_however_it_is_written(step):
    from datetime import UTC
    from nullion.crons import describe_cron_schedule
    written = describe_cron_schedule(f"*/{step} * * * *", tz=UTC, time_format="24h")
    listed = describe_cron_schedule(f"{','.join(map(str, range(0, 60, step)))} * * * *", tz=UTC, time_format="24h")
    assert written == listed and written.startswith(f"Every {step} minutes" if step > 1 else "Every minute")
    assert describe_cron_schedule("0,7 * * * *", tz=UTC, time_format="24h").startswith("Custom schedule")

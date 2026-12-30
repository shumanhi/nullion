"""The writer learns on which day of the person an earlier answer read a page, and when a page may be outdated."""
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from nullion.agent_orchestrator import _agent_turn_route_after_model
from nullion.agent_turn import reply
from nullion.page_answer import _local_time
from nullion.request_outcomes import found_links_reply
from nullion.tools import ToolResult


@pytest.mark.parametrize("zone, day", [("America/New_York", "2026-12-27"), ("Asia/Tokyo", "2026-12-28"), ("UTC", "2026-12-28")])
def test_an_evening_keeps_its_day(zone, day):
    shown = _local_time("2026-12-28T01:15:00+00:00", zone)
    assert shown.startswith(day)
    # The moment itself is the same.
    assert datetime.fromisoformat(shown) == datetime(2026, 12, 28, 1, 15, tzinfo=UTC)


@pytest.mark.parametrize("zone", [None, "", "Nowhere/Else"])
def test_without_a_known_zone_the_offset_stays_visible(zone):
    assert _local_time("2026-12-28T01:15:00+00:00", zone) == "2026-12-28T01:15:00+00:00"
    assert _local_time(None, zone) is None


def test_the_day_is_the_one_on_the_clock_there():
    for hours in range(-11, 13):
        zone = f"Etc/GMT{-hours:+d}" if hours else "UTC"
        for hour in range(24):
            moment = datetime(2026, 12, 28, hour, 30, tzinfo=UTC)
            assert _local_time(moment.isoformat(), zone)[:10] == moment.astimezone(timezone(timedelta(hours=hours))).date().isoformat()


def _snapshot(identity):
    return ToolResult(identity, "browser_snapshot", "completed", {"session_id": "s", "text": "42 €"})


def _click(identity, *, ready):
    return ToolResult(identity, "browser_click", "completed", {
        "session_id": "s", **({} if ready else {"observation_readiness": {"reason": "source_not_ready"}})})


@pytest.mark.parametrize("current, written", [(True, False), (False, True)])
def test_only_the_action_under_review_holds_back_the_pages(monkeypatch, current, written):
    """An earlier click without a confirmed update no longer counts once a later one was read again."""
    monkeypatch.setattr("nullion.agent_turn.writer.answer_from_whole_pages", lambda *args: True)
    monkeypatch.setattr("nullion.completion_pipeline.remaining_execution_calls", lambda state: None)
    results = [_click("c1", ready=False), _snapshot("p1")]
    if not current:
        results += [_click("c2", ready=True), _snapshot("p2")]
    budget = SimpleNamespace(past_question_limit=lambda: False, finish_research=lambda reason: None, list_given_up=False)
    turn = SimpleNamespace(results=results, budget=budget, max_iterations=None, iterations=3, usage={},
                           state={"publication_after_controls": {"invocation_id": "c1", "refresh_call_id": "p1"}})
    step = SimpleNamespace(
        prepared=SimpleNamespace(turn=turn, source=SimpleNamespace(publish_after_controls=current, scope=None)),
        attempt=SimpleNamespace(evidence=SimpleNamespace(pages=SimpleNamespace(pages=["page"]))),
        items=(), standalone=True, _record=lambda *args, **kwargs: None, _progress=dict)
    method = next(vars(kind)["_write_without_items"] for kind in vars(reply).values()
                  if isinstance(kind, type) and "_write_without_items" in vars(kind))
    update = method(step)
    assert bool(update) is written
    if written:
        # The step before asked for tools. Running it again would plan the same list once more, without end.
        assert _agent_turn_route_after_model({"stop_reason": "tool_use", "content": ["the plan"], **update}) == "model"
        assert method(step) is None


@pytest.mark.parametrize("titles", [["Verslag van de raad", "Notulen 1998"], ["会議の記録", "議事録"]])
def test_a_request_without_an_answer_still_shows_what_came_up(titles):
    search = "https://search.example.org/results?q=x"
    links = [{"url": f"https://archive.example.org/{index}", "text": f"{title}\narchive.example.org", "heading_link": True,
              "listing_heading_link": True, "listing_candidate": True, "listing_content_link": True}
             for index, title in enumerate(titles)]
    page = {"url": search, "atomic_text_capture": True, "text": "\n".join(row["text"] for row in links), "links": links}
    found = ToolResult("s", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [page], "pages": [{"status": "completed", "page_url": search, "read_kind": "text"}]})
    text = found_links_reply([found])
    assert all(title in text and row["url"] in text for title, row in zip(titles, links))
    assert search not in text and "haven’t checked" in text
    assert found_links_reply([]) == ""

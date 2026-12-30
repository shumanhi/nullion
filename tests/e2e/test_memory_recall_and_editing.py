"""Only matching facts reach a question, saving never deletes, and the app edits what Nullion uses."""
from dataclasses import replace
from datetime import UTC, datetime
import json
from types import SimpleNamespace

from fastapi.testclient import TestClient
import pytest

from nullion.memory import UserMemoryEntry, UserMemoryKind, memory_entries_for_owner, memory_owner_for_web_admin
from tests.e2e.test_memory_and_document_recall_contract import pytestmark, response
from tests.e2e.test_owner_details_boundary import world  # noqa: F401

OWNER = memory_owner_for_web_admin()
NOW = datetime(2026, 12, 1, tzinfo=UTC)
CONSENT = "Ask before sending any email"


def add(runtime, key, value, kind=UserMemoryKind.FACT, words="", source="builder_memory:stated"):
    entry = UserMemoryEntry(f"{OWNER}:{key}", OWNER, kind, key, value, source=source, search_words=words,
                            created_at=NOW, updated_at=NOW)
    runtime.store.add_user_memory_entry(entry)
    return entry


@pytest.fixture
def facts(world):  # noqa: F811
    runtime = world.runtime
    add(runtime, "consent", CONSENT, UserMemoryKind.PREFERENCE, source="explicit_memory_tool")
    add(runtime, "dentist", "Goes to Dr Vellum on Alder Street", words="tooth teeth checkup muela")
    for number in range(35):
        add(runtime, f"topic_{number}", f"zubrin{number} quillon{number}", words=f"lanthor{number}")
    runtime.checkpoint()
    return world


@pytest.fixture
def many_facts(facts):
    """More stated facts than go with every question, so the others have to match."""
    from nullion.memory_recall import STATED_FACT_CHARS

    entry = add(facts.runtime, "newest", "m" * (STATED_FACT_CHARS - len("newest") - 3))
    facts.runtime.store.add_user_memory_entry(replace(entry, updated_at=datetime(2099, 1, 1, tzinfo=UTC)))
    facts.runtime.checkpoint()
    return facts


def web(world):  # noqa: F811
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.web_app import create_app

    return TestClient(create_app(world.runtime, orchestrator=AgentOrchestrator(model_client=SimpleNamespace()),
                                 registry=world.registry))


def saved(runtime):
    return {entry.key: entry for entry in memory_entries_for_owner(
        runtime.store, OWNER, checkpoint_path=runtime.checkpoint_path) if entry.owner == OWNER}


@pytest.mark.parametrize("question,matches", [
    ("my tooth hurts", True), ("me duele la muela", True), ("hi", False), ("how tall is a lighthouse", False)])
def test_a_question_carries_the_rules_and_only_matching_facts(many_facts, question, matches):
    facts = many_facts
    seen = facts.ask("telegram", "2222", prompt=question)
    assert CONSENT in seen
    assert ("Dr Vellum" in seen) is matches
    assert "zubrin" not in seen


def test_no_more_than_five_facts_match(many_facts):
    facts = many_facts
    for number in range(9):
        add(facts.runtime, f"bike_{number}", f"velodrome part{number}")
    facts.runtime.checkpoint()
    seen = facts.ask("telegram", "2222", prompt="velodrome")
    assert sum(f"velodrome part{number}" in seen for number in range(9)) == 5


def test_many_preferences_cannot_push_out_a_rule_or_a_match(facts):
    rule = "Never book travel without asking. " + "Reason. " * 80
    add(facts.runtime, "travel_rule", rule, UserMemoryKind.PREFERENCE, source="explicit_memory_tool")
    for number in range(60):
        entry = add(facts.runtime, f"style_{number}", f"brindle{number} " + "long style note " * 8, UserMemoryKind.PREFERENCE,
                    source="builder_memory:durable")
        facts.runtime.store.add_user_memory_entry(replace(entry, updated_at=datetime.now(UTC)))
    facts.runtime.checkpoint()
    seen = facts.ask("telegram", "2222", prompt="my tooth hurts")
    assert CONSENT in seen and rule.strip() in seen and "Dr Vellum" in seen
    assert 5 < sum(f"brindle{number} " in seen for number in range(60)) < 45


def test_other_people_get_none_of_it(facts):
    seen = facts.ask("telegram", "3333", prompt="my tooth hurts")
    assert "Dr Vellum" not in seen and CONSENT not in seen


def test_an_edit_and_a_delete_change_the_next_question(many_facts):
    facts = many_facts
    client = web(facts)
    entry_id = f"{OWNER}:dentist"
    edited = client.patch(f"/api/memory/{entry_id}", json={
        "value": "Goes to Dr Maren on Birch Road", "previous_value": "Goes to Dr Vellum on Alder Street"})
    assert edited.status_code == 200, edited.text
    seen = facts.ask("telegram", "2222", prompt="my tooth hurts")
    assert "Dr Maren" in seen and "Vellum" not in seen
    assert "Dr Maren" not in facts.ask("telegram", "2222", prompt="where is Alder Street")
    shown = {item["key"]: item for item in client.get("/api/status?full=1").json()["memory"]}
    assert shown["dentist"]["value"] == "Goes to Dr Maren on Birch Road"
    assert shown["dentist"]["source"] == "app_edit"
    assert (shown["consent"]["always_included"], shown["dentist"]["always_included"]) == (True, False)
    assert client.delete(f"/api/memory/{entry_id}").status_code == 200
    assert "dentist" not in saved(facts.runtime)
    from nullion.memory_recall import memory_for_question
    assert "dentist" not in {entry.key for entry in memory_for_question(
        list(saved(facts.runtime).values()), "my tooth hurts")}


def test_an_edited_rule_stays_in_every_question(facts):
    client = web(facts)
    rule = "Ask before sending any email or invitation"
    assert client.patch(f"/api/memory/{OWNER}:consent", json={"value": rule}).status_code == 200
    assert rule in facts.ask("telegram", "2222", prompt="hi")


@pytest.mark.parametrize("body,status", [
    ({"value": "  "}, 400), ({"value": "x" * 2001}, 400), ([], 400), ({}, 400),
    ({"value": "new text", "previous_value": "something older"}, 409),
    ({"value": "api_key=sk-abcdefghijklmnopqrstuvwxyz123456"}, 400)])
def test_a_refused_edit_changes_nothing(facts, body, status):
    before = saved(facts.runtime)["dentist"]
    result = web(facts).patch(f"/api/memory/{OWNER}:dentist", json=body)
    assert (result.status_code, result.json()["ok"]) == (status, False)
    assert saved(facts.runtime)["dentist"] == before


def test_another_persons_memory_cannot_be_edited(facts):
    entry = next(entry for entry in facts.runtime.store.list_user_memory_entries()
                 if entry.owner == "workspace:workspace_guest")
    assert web(facts).patch(f"/api/memory/{entry.entry_id}", json={"value": "changed"}).status_code == 404


class Saver:
    def __init__(self, *entries):
        self.entries = entries

    def create(self, **kwargs):
        self.request = kwargs
        return response(json.dumps({"entries": list(self.entries)}))


def save(world, *entries, message="", results=()):  # noqa: F811
    from nullion.builder_memory import manage_turn_memory

    model = Saver(*entries)
    result = manage_turn_memory(world.runtime, model, owner=OWNER, user_message=message, assistant_reply="Done.",
                                tool_results=list(results))
    return result, model


def item(key, value, **extra):
    return {"key": key, "value": value, "kind": "fact", "content_type": "durable_memory", "confidence": 0.95,
            "applies_to": "later_requests", **extra}


def test_saving_one_fact_keeps_every_other(facts):
    before = saved(facts.runtime)
    said = "I ride a green Tavrin"
    result, _ = save(facts, item("new_bike", "Rides a green Tavrin", search_words="cycling bicycle", source_quote=said),
                     message=said)
    after = saved(facts.runtime)
    assert (result.written, result.removed) == (1, 0)
    assert after.pop("new_bike").search_words == "cycling bicycle"
    assert after == before


@pytest.mark.parametrize("cleanup,limit", [("false", "20")])
def test_full_memory_refuses_a_new_fact_and_deletes_nothing(facts, monkeypatch, cleanup, limit):
    monkeypatch.setenv("NULLION_MEMORY_SMART_CLEANUP_ENABLED", cleanup)
    monkeypatch.setenv("NULLION_MEMORY_SHORT_TERM_LIMIT", limit)
    before = saved(facts.runtime)
    said = "I ride a green Tavrin"
    result, _ = save(facts, item("new_bike", "Rides a green Tavrin", source_quote=said), message=said)
    assert (result.written, result.skipped) == (0, "memory_full")
    assert saved(facts.runtime) == before


def test_the_users_own_words_are_kept_and_guesses_are_not(facts):
    said = "I live in New York State and my traffic app is Wayline"
    save(facts, item("home_region", "Lives in New York State", source_quote="I live in New York State"),
         message=said)
    assert saved(facts.runtime)["home_region"].value == "Lives in New York State"
    save(facts, item("job_state", "The task state is pending", source_quote="I live in New York State"), message=said)
    assert "job_state" not in saved(facts.runtime)


def test_only_a_page_a_tool_opened_is_saved(facts):
    url = "https://barber.example/book?shop=7"
    done = SimpleNamespace(tool_name="browser_navigate", status="completed", output={"url": url}, error=None)
    failed = SimpleNamespace(tool_name="browser_navigate", status="failed", output={"url": url}, error="x")
    page = item("barber_page", "Barber booking page", content_type="worked_page", page_url=url, applies_to="this_request")
    assert save(facts, page, results=[failed])[0].written == 0
    assert save(facts, {**page, "page_url": "https://made-up.example/"}, results=[done])[0].written == 0
    assert save(facts, page, results=[done])[0].written == 1
    assert "https://barber.example/book?shop=7" in facts.ask("telegram", "2222", prompt="barber please")


def test_nullion_does_not_undo_an_edit_by_guessing(facts):
    web(facts).patch(f"/api/memory/{OWNER}:dentist", json={"value": "Goes to Dr Maren"})
    save(facts, item("dentist", "Goes to Dr Vellum"))
    assert saved(facts.runtime)["dentist"].value == "Goes to Dr Maren"
    save(facts, item("dentist", "dentist is now Dr Osei", source_quote="my dentist is now Dr Osei"),
         message="my dentist is now Dr Osei")
    assert saved(facts.runtime)["dentist"].value == "dentist is now Dr Osei"


def say(world, message, *entries, baseline, at):  # noqa: F811
    from nullion.builder_memory import capture_turn_memory_claims

    return capture_turn_memory_claims(world.runtime, Saver(*entries), owner=OWNER, user_message=message,
                                      assistant_reply="Done.", baseline=baseline, admitted_at=at)


@pytest.mark.parametrize("first_is_a_guess", [False, True])
def test_a_second_correction_seconds_later_is_kept(facts, first_is_a_guess):
    from datetime import timedelta
    from nullion.builder_memory import memory_write_baseline

    baseline, start = memory_write_baseline(facts.runtime.store, OWNER), datetime.now(UTC)
    first, second = "I live in Bravo Town now", "I live in Charlie Town now"
    quote = {} if first_is_a_guess else {"source_quote": first}
    say(facts, first, item("home_town", first, **quote), baseline=baseline, at=start)
    say(facts, second, item("home_town", second, source_quote=second), baseline=baseline, at=start + timedelta(seconds=5))
    assert saved(facts.runtime)["home_town"].value == second
    # A guess queued behind it with the same starting point does not win.
    say(facts, "ok", item("home_town", "Lives in Delta Town"), baseline=baseline, at=start + timedelta(seconds=9))
    assert saved(facts.runtime)["home_town"].value == second


@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("kind", list(UserMemoryKind))
def test_a_guess_never_replaces_what_the_user_said(facts, kind, queued):
    from nullion.builder_memory import memory_write_baseline

    add(facts.runtime, "said_item", "Wants the window seat", kind)
    facts.runtime.checkpoint()
    guess = item("said_item", "Wants the aisle seat") | {"kind": kind.value}

    def reply(message, entry):
        if queued:
            say(facts, message, entry, baseline=memory_write_baseline(facts.runtime.store, OWNER), at=datetime.now(UTC))
        else:
            save(facts, entry, message=message)

    reply("thanks", guess)
    assert saved(facts.runtime)["said_item"].value == "Wants the window seat"
    words = "I want the aisle seat from now on"
    reply(words, guess | {"value": "want the aisle seat", "source_quote": words})
    assert saved(facts.runtime)["said_item"].value == "want the aisle seat"


@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("source", ["builder_memory:stated", "app_edit", "builder_memory:durable"])
@pytest.mark.parametrize("old,said,new,kept,question", [
    ("Lives in Harlem", "I moved to Queens", "Lives in Queens", "Lives in Queens", "where do I live"),
    ("Lives in Harlem", "I live in Queens now", "Lives in Queens", "Lives in Queens", "where do I live"),
    ("Works at Acme", "I work for Globex now", "Works at Globex", "Works at Globex", "where do I work"),
    ("Is vegetarian", "I eat meat again these days", "No longer vegetarian", "I eat meat again these days", "vegetarian dinner ideas"),
    ("Vive en Madrid", "me mude a Sevilla ayer", "Vive en Sevilla", "Vive en Sevilla", "donde vive mi familia")])
def test_a_correction_in_other_words_replaces_the_fact(facts, old, said, new, kept, question, source, queued):
    from nullion.builder_memory import memory_write_baseline

    add(facts.runtime, "about_me", old, source=source)
    facts.runtime.checkpoint()
    change = item("about_me", new, source_quote=said)
    if queued:
        say(facts, said, change, baseline=memory_write_baseline(facts.runtime.store, OWNER), at=datetime.now(UTC))
    else:
        save(facts, change, message=said)
    expected = new if source == "builder_memory:durable" else kept
    assert saved(facts.runtime)["about_me"].value == expected
    seen = facts.ask("telegram", "2222", prompt=question)
    assert expected in seen and f": {old}" not in seen


@pytest.mark.parametrize("queued", [False, True])
def test_both_saving_paths_show_the_model_every_saved_fact(facts, queued):
    from nullion.builder_memory import capture_turn_memory_claims, manage_turn_memory

    add(facts.runtime, "home", "Lives in Harlem")
    facts.runtime.checkpoint()
    model, turn = Saver(), dict(owner=OWNER, user_message="I moved to Queens", assistant_reply="Noted.")
    (capture_turn_memory_claims if queued else manage_turn_memory)(facts.runtime, model, **turn)
    assert "Lives in Harlem" in json.dumps(model.request["messages"])


def test_a_correction_changes_what_the_user_asked_to_remember(facts):
    remember(facts, "My locker is 4182")
    said = "my locker is 5000 now"
    save(facts, item("locker", "Locker is 5000", source_quote=said), message=said)
    values = [entry.value for entry in facts.runtime.store.list_user_memory_entries() if entry.key == "locker"]
    assert values == ["Locker is 5000"]


def test_only_an_opened_page_with_a_public_address_is_saved(facts):
    def read(url, name="browser_navigate", **output):
        return SimpleNamespace(tool_name=name, status="completed", error=None, output={"url": url, **output})

    def keep(url, *results):
        before = set(saved(facts.runtime))
        save(facts, item(f"page_{len(before)}", f"Booking page {url}", content_type="worked_page", page_url=url),
             results=results or [read(url)])
        new = set(saved(facts.runtime)) - before
        return saved(facts.runtime)[new.pop()].value if new else None

    listed = "https://listed.example/other"
    assert keep(listed, read("https://shop.example/", links=[{"url": listed}])) is None
    assert keep(listed, read(None, "web_search", results=[{"url": listed}])) is None
    missing = "https://c.example/gone"
    assert keep(missing, read(missing, "web_fetch", final_url=missing, status_code=404)) is None
    for private in (
            "https://shop.example/book?shop=7&sid=ab12", "https://a.example/?authToken=x1", "https://a.example/?userId=88",
            "https://a.example/?q=me@mail.example", "https://a.example/?q=%2B1+212+555+0142", "https://a.example/?n=2125550142",
            "https://a.example/go?next=%2Fhome%3Ftoken%3Dabc", "https://a.example/reset/9f8e7d6c5b4a39281706",
            "https://a.example/#access_token=abc", "https://me:pw@a.example/", "https://a.example/login",
            "http://127.0.0.1:8742/x", "http://192.168.1.20/x", "http://[::1]/x", "http://localhost/x", "http://nas.local/x"):
        assert keep(private) is None, private
    for public in (
            "https://www.youtube.com/watch?v=dQw4w9WgXcQ", "https://a.example/find?state=NY&page=2",
            "https://b.example/best-barbers-in-queens-new-york-open-late-2026", "https://b.example/hours#sunday"):
        assert keep(public) == f"Booking page: {public}", public
    fetched = "https://c.example/hours"
    assert keep(fetched, read("https://c.example/", "web_fetch", final_url=fetched, status_code=200)
                ) == f"Booking page: {fetched}"


@pytest.mark.parametrize("source", ["builder_memory:stated", "app_edit", "explicit_memory_tool"])
def test_a_rule_the_user_set_is_never_left_out_or_cleaned_up(facts, source):
    from nullion.builder_memory import smart_cleanup_owner_memory

    rule = "Ask me before sending any email to anyone"
    add(facts.runtime, "email_rule", rule, UserMemoryKind.PREFERENCE, source=source)
    for number in range(90):
        entry = add(facts.runtime, f"habit_{number}", f"habit {number} " + "long note " * 12, UserMemoryKind.PREFERENCE,
                    source="builder_memory:durable")
        facts.runtime.store.add_user_memory_entry(replace(entry, updated_at=datetime.now(UTC)))
    facts.runtime.checkpoint()
    assert rule in facts.ask("telegram", "2222", prompt="hi")
    smart_cleanup_owner_memory(facts.runtime.store, OWNER)
    assert rule in {entry.value for entry in facts.runtime.store.list_user_memory_entries()}


def test_search_words_survive_a_restart(facts):
    from nullion.runtime import bootstrap_persistent_runtime

    again = bootstrap_persistent_runtime(facts.runtime.checkpoint_path)
    assert saved(again)["dentist"].search_words == "tooth teeth checkup muela"


def test_the_app_shows_edits_and_deletes_saved_facts(many_facts):
    facts = many_facts
    from nullion.web_app import create_app
    from playwright.sync_api import expect
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page

    assert remember(facts, "Mi taquilla es la 4182", keep_until="2099-03-04").output["persisted"] is True
    app = create_app(facts.runtime, orchestrator=None, registry=facts.registry)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.locator("#sidebar [data-view='memory']").click()
            row = page.locator(".memory-row", has_text="Dr Vellum")
            expect(page.locator(".memory-row")).to_have_count(40)
            expect(row).to_contain_text("tooth teeth checkup muela")
            expect(page.locator(".memory-row", has_text=CONSENT)).to_contain_text("Always used")
            expect(page.locator(".memory-row", has_text="taquilla")).to_contain_text("Kept until")
            expect(page.locator(".memory-row", has_text="taquilla")).to_contain_text("2099")
            expect(page.locator("#memory-list .list-group", has_text="About you").locator(".memory-row", has_text="Dr Vellum")).to_be_visible()
            expect(row).not_to_contain_text("Kept until")
            row.get_by_role("button", name="Edit").click()
            page.locator(".memory-edit textarea").fill("Goes to <b>Dr Maren</b>")
            page.evaluate("refreshDashboard()")
            page.wait_for_timeout(500)
            expect(page.locator(".memory-edit textarea")).to_have_value("Goes to <b>Dr Maren</b>")
            page.locator(".memory-edit").get_by_role("button", name="Save").click()
            changed = page.locator(".memory-row", has_text="Goes to <b>Dr Maren</b>")
            expect(changed).to_be_visible()
            assert saved(facts.runtime)["dentist"].value == "Goes to <b>Dr Maren</b>"
            page.screenshot(path="/tmp/memory-list.png")
            locker = page.locator(".memory-row", has_text="taquilla es la 4182")
            expect(locker).not_to_contain_text("Replaced")
            assert remember(facts, "Mi taquilla es la 5000", keep_until="2099-03-04").output["persisted"] is True
            page.wait_for_timeout(2100)  # The status answer is reused for two seconds.
            page.evaluate("refreshDashboard()")
            expect(page.locator(".memory-row", has_text="5000")).to_contain_text("Replaced: Mi taquilla es la 4182")
            page.locator(".memory-row", has_text="5000").get_by_role("button", name="Bring back").click()
            expect(page.locator(".memory-row")).to_have_count(41)
            expect(page.locator(".memory-row", has_text="Replaced:")).to_have_count(0)
            changed.get_by_role("button", name="Delete").click()
            page.locator("#confirm-ok").click()
            expect(page.locator(".memory-row")).to_have_count(40)
            assert "dentist" not in saved(facts.runtime)
            assert not errors
        finally:
            browser.close()
            playwright.stop()


@pytest.mark.parametrize("person,own_fact", [("UOWNER", "kestrel-blue notebook"), ("UGUEST", "violet compass")])
def test_shared_channels_never_show_saved_facts(facts, person, own_fact):
    from nullion.memory import remember_text_fact
    from nullion.messaging_adapters import MessagingIngress, handle_messaging_ingress_result
    from nullion.telegram_app import ChatOperatorService

    remember_text_fact(facts.runtime.store, owner="workspace:workspace_slack", key="favourite_item",
                       value="violet compass", source="fixture", kind=UserMemoryKind.PREFERENCE)
    facts.ask("slack", person, True, "D1", prompt="cobalt windmill")
    private = facts.ask("slack", person, True, "D1")
    assert own_fact in private and "cobalt windmill" in private
    shared = facts.ask("slack", person, False, "C1")
    assert own_fact not in shared and "cobalt windmill" not in shared

    service = ChatOperatorService(runtime=facts.runtime, bot_token="123456:abcdefghijklmnopqrstuv",
                                  operator_chat_id="2222", settings=facts.settings)
    for command in ("/memory", "/memory@bot", "/memory delete all"):
        for is_private in (False, None, True) if command == "/memory" else (False,):
            reply = str(handle_messaging_ingress_result(service, MessagingIngress(
                channel="slack", user_id=person, text=command, delivery_target_id="C1",
                request_id=f"{command}-{is_private}", is_private=is_private)))
            assert (own_fact in reply) is (is_private is True), reply
    assert own_fact in {entry.value for entry in facts.runtime.store.list_user_memory_entries()}


def remember(world, quote, **fields):  # noqa: F811
    from nullion.memory_tools import MemoryToolRegistry
    from nullion.tools import ToolInvocation, ToolRegistry

    registry = MemoryToolRegistry(ToolRegistry(), runtime=world.runtime, workspace_id="workspace_admin",
                                  conversation_id="telegram:2222", user_message=quote)
    return registry.invoke(ToolInvocation("save", "memory_save", "telegram_chat", {
        "key": "locker", "value": quote, "kind": "fact", "source_quote": quote, **fields}))


def _a_year_later(monkeypatch):
    from datetime import timedelta
    from nullion import builder_memory, memory, memory_recall

    class Later(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(days=365)

    for module in (memory, memory_recall, builder_memory):
        monkeypatch.setattr(module, "datetime", Later)


@pytest.mark.parametrize("kind", list(UserMemoryKind))
def test_what_the_user_asks_to_remember_stays_until_deleted(facts, monkeypatch, kind):
    receipt = remember(facts, "Mi taquilla es la 4182, estado azul", kind=kind.value)
    assert receipt.output["persisted"] is True and receipt.output["expires_at"] is None
    shown = {row["value"]: row for row in web(facts).get("/api/status?full=1").json()["memory"]}
    assert shown["Mi taquilla es la 4182, estado azul"]["expires_at"] is None
    _a_year_later(monkeypatch)
    assert "4182" in facts.ask("telegram", "2222", prompt="taquilla")
    assert web(facts).delete(f"/api/memory/{receipt.output['memory_id']}").status_code == 200
    assert "4182" not in facts.ask("telegram", "2222", prompt="mi taquilla por favor")


@pytest.mark.parametrize("kind", ["fact", "preference"])
def test_an_end_date_the_user_gave_is_kept_shown_and_applied(many_facts, monkeypatch, kind):
    from datetime import timedelta

    facts = many_facts
    day = (datetime.now(UTC) + timedelta(days=20)).date()
    receipt = remember(facts, "Mi taquilla es la 4182", kind=kind, keep_until=day.isoformat())
    ends = datetime.fromisoformat(receipt.output["expires_at"])
    assert abs(ends - datetime(day.year, day.month, day.day, 23, 59, 59, tzinfo=UTC)) < timedelta(hours=15)
    client = web(facts)
    row = next(row for row in client.get("/api/status?full=1").json()["memory"] if "4182" in row["value"])
    assert datetime.fromisoformat(row["expires_at"]) == ends and row["always_included"] is (kind == "preference")
    # Editing the text does not remove the end date.
    client.patch(f"/api/memory/{row['entry_id']}", json={"value": "Mi taquilla es la 4183"})
    assert "4183" in facts.ask("telegram", "2222", prompt="taquilla")
    _a_year_later(monkeypatch)
    assert "4183" not in facts.ask("telegram", "2222", prompt="mi taquilla por favor")


@pytest.mark.parametrize("day", ["2020-01-01", "next week", "", 7])
def test_a_wrong_end_date_saves_nothing(facts, day):
    before = saved(facts.runtime)
    assert remember(facts, "Mi taquilla es la 4182", keep_until=day).output["persisted"] is False
    assert saved(facts.runtime) == before


def test_guesses_still_expire_until_the_user_edits_them(facts):
    from datetime import timedelta

    words = "this week I am using the blue draft"
    save(facts, item("draft", words, content_type="temporary_memory", source_quote=words), message=words)
    guess = next(entry for entry in saved(facts.runtime).values() if entry.value == words)
    assert guess.expires_at - guess.updated_at == timedelta(days=7)
    assert web(facts).patch(f"/api/memory/{guess.entry_id}", json={"value": "I use the blue draft"}).status_code == 200
    assert next(entry for entry in saved(facts.runtime).values() if entry.value == "I use the blue draft").expires_at is None


@pytest.mark.parametrize("source,old_kind", [
    *((source, UserMemoryKind.FACT) for source in (
        "builder_memory:durable", "builder_memory:stated", "app_edit", "explicit_memory_tool")),
    *((source, UserMemoryKind.PREFERENCE) for source in ("builder_memory:durable", "builder_memory:stated", None))])
@pytest.mark.parametrize("kind", ["fact", "environment_fact"])
def test_asking_to_remember_replaces_the_fact_already_saved(facts, source, old_kind, kind):
    from nullion.runtime import bootstrap_persistent_runtime

    add(facts.runtime, "home_area", "Lives in Harlem", old_kind, source=source, words="apartment")
    facts.runtime.checkpoint()
    before = saved(facts.runtime)
    said = "remember that I moved to Queens"
    receipt = remember(facts, said, key="home_area", value="Moved to Queens", kind=kind)
    # Tool results are stored with the chat, so the old text is not in them.
    assert receipt.output["persisted"] is True and "Harlem" not in str(receipt)
    assert "replaced an earlier text" in receipt.output["message"]
    for runtime in (facts.runtime, bootstrap_persistent_runtime(facts.runtime.checkpoint_path)):
        rows = [entry for entry in runtime.store.list_user_memory_entries() if entry.key == "home_area"]
        assert [(row.value, row.replaced_value) for row in rows] == [("Moved to Queens", "Lives in Harlem")]
        assert {key: row for key, row in saved(runtime).items() if key != "home_area"} == {
            key: row for key, row in before.items() if key != "home_area"}
    seen = facts.ask("telegram", "2222", prompt="where do I live")
    assert "Moved to Queens" in seen and ": Lives in Harlem" not in seen
    # Saving after the same turn leaves the requested text alone.
    save(facts, item("home_area", "I moved to Queens", source_quote="I moved to Queens"), message=said, results=[receipt])
    assert saved(facts.runtime)["home_area"].value == "Moved to Queens"


def test_older_copies_of_a_fact_go_in_the_same_save(facts, monkeypatch):
    add(facts.runtime, "locker", "Locker is 1111", source="builder_memory:durable")
    copy = replace(add(facts.runtime, "spare", "x"), entry_id=f"{OWNER}:temporary:locker", key="locker",
                   value="Locker is 2222", source="explicit_memory_tool")
    facts.runtime.store.remove_user_memory_entry(f"{OWNER}:spare")
    facts.runtime.store.add_user_memory_entry(copy)
    facts.runtime.checkpoint()

    def lockers():
        return sorted(entry.value for entry in memory_entries_for_owner(
            facts.runtime.store, OWNER, checkpoint_path=facts.runtime.checkpoint_path) if entry.key == "locker")

    with monkeypatch.context() as broken:
        def fail(*args):
            raise OSError("unwritable store")
        broken.setattr("nullion.runtime_persistence.save_user_memory_entries", fail)
        assert remember(facts, "my locker is 3333").output["persisted"] is False
    assert lockers() == ["Locker is 1111", "Locker is 2222"]
    assert remember(facts, "my locker is 3333").output["persisted"] is True
    assert lockers() == ["my locker is 3333"]


def test_an_end_date_or_a_fact_never_removes_what_should_stay(facts):
    rule = saved(facts.runtime)["consent"]
    assert remember(facts, "consent form is in the blue folder", key="consent").output["persisted"] is True
    assert remember(facts, "skip asking until then", key="consent", kind="preference",
                    keep_until="2099-01-02").output["persisted"] is True
    assert remember(facts, "Goes to Dr Osei until then", key="dentist", keep_until="2099-01-02").output["persisted"] is True
    rows = memory_entries_for_owner(facts.runtime.store, OWNER, checkpoint_path=facts.runtime.checkpoint_path)
    assert rule in rows and "Goes to Dr Vellum on Alder Street" in {row.value for row in rows}
    assert len([row for row in rows if row.key == "consent"]) == 3
    # Giving a new end date changes the dated one only.
    remember(facts, "Goes to Dr Maren until then", key="dentist", keep_until="2099-02-02")
    rows = memory_entries_for_owner(facts.runtime.store, OWNER, checkpoint_path=facts.runtime.checkpoint_path)
    assert sorted(row.value for row in rows if row.key == "dentist") == [
        "Goes to Dr Maren until then", "Goes to Dr Vellum on Alder Street"]


@pytest.mark.parametrize("asked", [True, False])
def test_a_fact_replaced_by_mistake_can_be_brought_back(facts, asked):
    old, new = "Biscuit's charger is in the hall", "Biscuit's spare filter is in the attic"
    add(facts.runtime, "biscuit_charger", old)
    facts.runtime.checkpoint()
    if asked:
        remember(facts, new, key="biscuit_charger")
    else:
        save(facts, item("biscuit_charger", new, source_quote=new), message=new)
    client = web(facts)
    row = next(row for row in client.get("/api/status?full=1").json()["memory"] if row["value"] == new)
    assert row["replaced_value"] == old
    assert old not in facts.ask("telegram", "2222", prompt="biscuit charger")
    path = f"/api/memory/{row['entry_id']}/bring-back"
    assert client.post(path).status_code == 200
    values = {row["value"]: row for row in client.get("/api/status?full=1").json()["memory"]}
    assert not values[new]["replaced_value"] and not values[old]["replaced_value"]
    seen = facts.ask("telegram", "2222", prompt="biscuit charger filter please")
    assert old in seen and new in seen
    assert client.post(path).status_code == 404


@pytest.mark.parametrize("queued", [False, True])
def test_other_scripts_reach_the_model_as_written(facts, queued):
    from nullion.builder_memory import capture_turn_memory_claims, manage_turn_memory

    model, words = Saver(), "Живу в Казани"
    (capture_turn_memory_claims if queued else manage_turn_memory)(
        facts.runtime, model, owner=OWNER, user_message=words, assistant_reply="Хорошо")
    assert words in model.request["messages"][1]["content"][0]["text"]
    assert model.request["max_tokens"] >= 2000


@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("kind", ["fact", "preference"])
@pytest.mark.parametrize("source", ["builder_memory:durable", "builder_memory:stated", None])
@pytest.mark.parametrize("copy_beside", [False, True])
def test_own_words_replace_a_learned_preference(facts, source, kind, queued, copy_beside):
    from nullion.builder_memory import memory_write_baseline

    add(facts.runtime, "home_area", "Lives in Harlem", UserMemoryKind.PREFERENCE, source=source)
    if copy_beside:
        facts.runtime.store.add_user_memory_entry(replace(
            saved(facts.runtime)["home_area"], entry_id=f"{OWNER}:temporary:home_area", source="builder_memory:durable",
            value="Has a flat in Harlem"))
    facts.runtime.checkpoint()
    said = "I moved to Queens last week"
    change = item("home_area", "Lives in Queens", source_quote=said) | {"kind": kind}
    if queued:
        say(facts, said, change, baseline=memory_write_baseline(facts.runtime.store, OWNER), at=datetime.now(UTC))
    else:
        save(facts, change, message=said)
    rows = [row for row in memory_entries_for_owner(
        facts.runtime.store, OWNER, checkpoint_path=facts.runtime.checkpoint_path) if row.key == "home_area"]
    assert [row.value for row in rows] == ["Lives in Queens"] and "Lives in Harlem" in rows[0].replaced_value
    seen = facts.ask("telegram", "2222", prompt="where do I live")
    assert "Lives in Queens" in seen and "Harlem" not in seen


@pytest.mark.parametrize("source", ["app_edit", "explicit_memory_tool"])
def test_a_preference_the_user_set_is_not_replaced_by_a_fact(facts, source):
    add(facts.runtime, "email", CONSENT, UserMemoryKind.PREFERENCE, source=source)
    facts.runtime.checkpoint()
    said = "my email folder is the blue one"
    save(facts, item("email", said, source_quote=said), message=said)
    assert saved(facts.runtime)["email"].value == CONSENT
    assert remember(facts, said, key="email").output["persisted"] is True
    assert {CONSENT, said} <= {row.value for row in memory_entries_for_owner(facts.runtime.store, OWNER)}


@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("same_period", [False, True])
def test_a_correction_of_a_dated_fact_only_ends_for_the_same_period(facts, same_period, queued):
    from nullion.builder_memory import memory_write_baseline

    remember(facts, "Mi taquilla es la 4182", keep_until="2099-03-04")
    assert "(until 2099-03-04): Mi taquilla es la 4182" in facts.ask("telegram", "2222", prompt="taquilla")
    said = "mi taquilla es la 5000"
    change = item("locker", said, source_quote=said, content_type="temporary_memory" if same_period else "durable_memory")
    if queued:
        say(facts, said, change, baseline=memory_write_baseline(facts.runtime.store, OWNER), at=datetime.now(UTC))
    else:
        _, model = save(facts, change, message=said)
        assert "2099-03-04" in json.dumps(model.request["messages"])
    (row,) = [row for row in facts.runtime.store.list_user_memory_entries() if row.key == "locker"]
    assert row.value == said and (row.expires_at is not None) is same_period


@pytest.mark.parametrize("quote", ["my locker is 4182", "Mi taquilla es la 4182", "ロッカーは4182番です"])
def test_a_finished_save_closes_its_step_in_the_plan(facts, quote):
    from nullion.memory_tools import _SPECS
    from nullion.request_outcomes import apply_scope, satisfied
    from nullion.tools import ToolRegistry

    registry = ToolRegistry()
    for spec in _SPECS.values():
        registry.register(spec, lambda invocation: None)
    plan = apply_scope({}, {"required_outcomes": [{"id": "save", "description": quote, "kind": "action"}]}, [])
    result = remember(facts, quote)
    receipt = result.output["action_receipt"]
    assert quote not in json.dumps(receipt, ensure_ascii=False)
    closed = apply_scope(plan, {"outcome_updates": [{"id": "save", "status": "verified", "evidence": [
        {"invocation_id": result.invocation_id, "json_pointer": "/persisted", "value": True}]}]}, [result], registry=registry)
    assert satisfied(closed) and not satisfied(plan)
    refused = remember(facts, quote, source_quote="something the user never wrote")
    assert refused.status == "failed" and "action_receipt" not in refused.output


@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("said", ["Count the Tavrin emails, reading only", "Cuenta los correos de Tavrin, solo lectura"])
def test_a_limit_for_one_request_never_becomes_a_rule(facts, said, queued):
    from nullion.builder_memory import memory_write_baseline

    before = saved(facts.runtime)
    for scope, count in (("this_request", 0), ("later_requests", 1)):
        change = item("mail_reading", said, source_quote=said, applies_to=scope) | {"kind": "preference"}
        if queued:
            say(facts, said, change, baseline=memory_write_baseline(facts.runtime.store, OWNER), at=datetime.now(UTC))
        else:
            _, model = save(facts, change, message=said)
            assert "this_request" in json.dumps(model.request)
        after = saved(facts.runtime)
        assert after.keys() - before.keys() == {"mail_reading"} if count else after == before

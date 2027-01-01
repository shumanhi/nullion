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


def personal_tools(world, said, resumed=None):  # noqa: F811
    from nullion.conversation_history_tools import with_conversation_history_tool

    return with_conversation_history_tool(world.registry, runtime=world.runtime, conversation_id="telegram:2222",
                                          workspace_id="workspace_admin", user_message=said, resumed_turn=resumed)


def forget(world, said, *ids, quote=None, tools=None, call="forget"):  # noqa: F811
    from nullion.tools import ToolInvocation

    return (tools or personal_tools(world, said)).invoke(ToolInvocation(call, "memory_forget", "telegram_chat", {
        "memory_ids": list(ids), "source_quote": quote or said}))


def decide(world, result, answer):  # noqa: F811
    from nullion.approval_decisions import approve_request_with_mode

    store, ident = world.runtime.store, result.output["approval_id"]
    if answer == "allow":
        approve_request_with_mode(world.runtime, ident, mode="once", source="web")
    else:
        world.runtime.deny_approval_request(ident, actor="operator")
    return store.get_approval_request(ident)


@pytest.mark.parametrize("answer", ["allow", "deny", "changed"])
def test_several_memories_go_only_after_a_yes_to_exactly_those(facts, answer):
    from nullion.approval_display import approval_display_from_request

    said, before = "Forget that", saved(facts.runtime)
    keys = [key for key in before if key.startswith("topic_")][:12]
    ids = [before[key].entry_id for key in keys]
    asked = forget(facts, said, *ids)
    assert asked.output["reason"] == "approval_required" and asked.output["deleted"] is False
    assert saved(facts.runtime) == before
    assert forget(facts, said, *ids).output["approval_id"] == asked.output["approval_id"]
    approval = facts.runtime.store.get_approval_request(asked.output["approval_id"])
    card = approval_display_from_request(approval)
    assert card.choices == ("Delete", "Cancel") and "12 saved memories" in card.title
    assert card.detail.splitlines() == [f"- {key.replace('_', ' ')}" for key in keys]
    decide(facts, asked, "deny" if answer == "deny" else "allow")
    if answer == "changed":
        assert web(facts).patch(f"/api/memory/{ids[0]}", json={"value": "Something newer"}).status_code == 200
        before = saved(facts.runtime)
    # The yes covers neither other memories nor another request.
    other = forget(facts, said, *ids[1:], f"{OWNER}:dentist")
    assert other.output["reason"] == "approval_required" and other.output["approval_id"] != approval.approval_id
    assert forget(facts, said, *ids, call="later").output["reason"] == "approval_required"
    assert saved(facts.runtime) == before

    result = forget(facts, said, *ids)
    if answer == "allow":
        assert result.output["deleted_count"] == 12
        assert saved(facts.runtime).keys() == before.keys() - set(keys)
    else:
        assert result.output["reason"] == ("memory_changed" if answer == "changed" else "memory_delete_not_approved")
        assert saved(facts.runtime) == before
    again = forget(facts, said, *ids).output
    assert again["deleted"] is False and again.get("already_deleted", False) is (answer == "allow")


@pytest.mark.parametrize("first", ["file_read", "chat_history_search", "memory_forget", "after a pause"])
def test_one_memory_needs_a_yes_when_anything_else_came_first(facts, first):
    from nullion.tools import ToolInvocation

    said = "Summarize this page for me"
    tools = personal_tools(facts, said, resumed=SimpleNamespace() if first == "after a pause" else None)
    if first == "memory_forget":
        assert forget(facts, said, f"{OWNER}:topic_1", quote="this", tools=tools).output["deleted"] is True
    elif first != "after a pause":
        tools.invoke(ToolInvocation("first", first, "telegram:2222", {"path": "/none", "query": "page"}))
    tools.invoke(ToolInvocation("search", "memory_search", "telegram:2222", {"query": "dentist"}))
    before = saved(facts.runtime)
    result = forget(facts, said, f"{OWNER}:dentist", quote="this", tools=tools, call="second")
    assert result.output["reason"] == "approval_required" and saved(facts.runtime) == before


def member_chat(world, chat):  # noqa: F811
    """A member with three memories, whose request to forget two of them waits for an answer. Returns how to go on."""
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.memory import memory_owner_for_workspace
    from nullion.messaging_adapters import MessagingIngress, handle_messaging_ingress_result
    from nullion.telegram_app import ChatOperatorService
    from tests.e2e.test_code_mode_memory_scope import ForgetModel

    channel, person, workspace = chat
    owner, said = memory_owner_for_workspace(workspace), "Forget my shoe size and my allergy"
    for key in ("shoe", "allergy", "bike"):
        world.runtime.store.add_user_memory_entry(
            UserMemoryEntry(f"{owner}:{key}", owner, UserMemoryKind.FACT, key, "38", source="app_edit"))
    world.runtime.checkpoint(force=True)
    model = ForgetModel(said, [f"{owner}:shoe", f"{owner}:allergy"])
    service = ChatOperatorService(runtime=world.runtime, bot_token="123456:abcdefghijklmnopqrstuv",
                                  operator_chat_id="2222", settings=world.settings, model_client=model,
                                  agent_orchestrator=AgentOrchestrator(model_client=model))

    def send(text):
        if channel == "telegram":
            return str(service.handle_text_message(text=text, chat_id=person, request_id=f"r-{text}"))
        return handle_messaging_ingress_result(service, MessagingIngress(
            channel=channel, user_id=person, text=text, delivery_target_id="D2", request_id=f"r-{text}",
            is_private=True)).reply

    shown = send(said)
    approval, = [row for row in world.runtime.store.list_approval_requests() if row.resource == "memory_forget"]

    def left():
        return {row.key for row in memory_entries_for_owner(
            world.runtime.store, owner, checkpoint_path=world.runtime.checkpoint_path) if row.owner == owner}

    return SimpleNamespace(service=service, send=send, shown=shown, approval=approval, left=left)


MEMBERS = [("telegram", "3333", "workspace_guest"), ("slack", "UGUEST", "workspace_slack")]


@pytest.mark.parametrize("chat", MEMBERS)
@pytest.mark.parametrize("answer", ["1", "2"])
def test_a_member_confirms_deleting_their_own_memories(world, chat, answer):  # noqa: F811
    asked = member_chat(world, chat)
    if chat[0] == "slack":
        assert "1. Delete" in asked.shown and "2. Cancel" in asked.shown and "allergy" in asked.shown
    assert asked.left() >= {"shoe", "allergy", "bike"}
    reply = asked.send(answer)
    assert "bike" in asked.left() and asked.left().isdisjoint({"shoe", "allergy"}) == (answer == "1"), reply
    assert ("MEMORY DELETED" if answer == "1" else "Nothing was deleted") in reply


@pytest.mark.parametrize("presser,action,gone", [
    ("3333", "allow_once", True), ("3333", "deny", False), ("4444", "allow_once", False),
    ("2222", "allow_once", False), ("2222", "deny", False)])
def test_only_the_member_can_press_the_buttons_of_their_card(world, presser, action, gone):  # noqa: F811
    import asyncio
    from nullion.telegram_app import _approval_decision_card, _build_callback_data

    asked = member_chat(world, MEMBERS[0])
    card = _approval_decision_card(asked.approval)
    assert "allergy" in card.text and card.reply_markup is not None
    notices = []

    class Message:
        chat = SimpleNamespace(id=int(presser))
        chat_id, message_id, text = int(presser), 5, "card"

        async def reply_text(self, value, **kwargs):
            return self

        async def edit_text(self, value, **kwargs):
            return self

        async def delete(self):
            pass

    async def answer(text=None, **kwargs):
        notices.append(text)

    callback = SimpleNamespace(message=Message(), from_user=SimpleNamespace(id=int(presser)), answer=answer,
                               data=_build_callback_data(kind="approval", action=action, record_id=asked.approval.approval_id))
    asyncio.run(asked.service.on_callback_query(SimpleNamespace(callback_query=callback), None))
    assert asked.left().isdisjoint({"shoe", "allergy"}) is gone, notices
    status = world.runtime.store.get_approval_request(asked.approval.approval_id).status.value
    assert status == ("pending" if presser != "3333" else "approved" if gone else "denied")


def test_the_admin_neither_sees_nor_answers_a_members_memory_card(world):  # noqa: F811
    from nullion.operator_commands import handle_operator_command
    from nullion.workspace_notifications import broadcast_approval_request

    asked = member_chat(world, MEMBERS[0])
    ident, client = asked.approval.approval_id, web(world)
    approvals = client.get("/api/status?full=1").json()["approvals"]
    assert ident not in json.dumps(approvals) and "allergy" not in json.dumps(approvals)
    for command in ("/approvals", f"/approval {ident}", f"/approve {ident}", f"/deny {ident}"):
        reply = handle_operator_command(world.runtime, command)
        assert "allergy" not in reply and "shoe" not in reply, reply
    for path in (f"/api/approve/{ident}", f"/api/reject/{ident}", f"/api/decisions/{ident}/allow"):
        assert client.post(path, json={"mode": "once"}).status_code == 409
    assert broadcast_approval_request(world.runtime, asked.approval, settings=world.settings) == ()
    assert world.runtime.store.get_approval_request(ident).status.value == "pending"
    assert asked.left() >= {"shoe", "allergy", "bike"}


def test_a_number_after_another_answer_deletes_nothing(world):  # noqa: F811
    asked = member_chat(world, MEMBERS[1])
    asked.send("Which one is better?")
    asked.send("1")
    assert asked.left() >= {"shoe", "allergy", "bike"}


@pytest.mark.parametrize("said", ["Forget where my dentist is", "歯医者のことは忘れて", "Olvida lo de mi dentista"])
def test_a_forgotten_memory_is_gone_everywhere_and_cannot_be_brought_back(facts, said):
    from nullion.runtime import bootstrap_persistent_runtime

    new = "Goes to Dr Maren on Birch Lane"
    remember(facts, new, key="dentist")
    before = saved(facts.runtime)
    entry = before.pop("dentist")
    assert "Vellum" in entry.replaced_value
    other_program = bootstrap_persistent_runtime(facts.runtime.checkpoint_path)
    other_program.store.add_user_memory_entry(replace(other_program.store.get_user_memory_entry(f"{OWNER}:topic_1"), use_count=4))

    result = forget(facts, said, entry.entry_id)
    assert result.status == "completed" and result.output["deleted"] is True
    assert result.output["action_receipt"]["action"] == "deleted"
    assert not any(word in json.dumps(result.output) for word in ("Maren", "Vellum"))
    assert "Earlier chats still contain" in result.output["message"]

    facts.runtime.checkpoint(force=True)
    other_program.checkpoint(force=True)
    restarted = bootstrap_persistent_runtime(facts.runtime.checkpoint_path)
    assert saved(restarted).keys() == saved(facts.runtime).keys() == before.keys()
    client = web(facts)
    shown = json.dumps(client.get("/api/status?full=1").json()["memory"])
    assert "Maren" not in shown and "Vellum" not in shown
    assert client.post(f"/api/memory/{entry.entry_id}/bring-back").status_code == 404
    seen = facts.ask("telegram", "2222", prompt="dentist tooth please")
    assert "Maren" not in seen and "Vellum" not in seen


@pytest.mark.parametrize("case,reason", [
    ("not said by the user", "unverified_memory_source"), ("one unknown", "memory_not_found"),
    ("another person's", "memory_not_found"), ("database fails", "memory_persistence_failed")])
def test_a_refused_forget_deletes_nothing_and_says_so(facts, monkeypatch, case, reason):
    other = UserMemoryEntry("workspace:nora:shoe", "workspace:nora", UserMemoryKind.FACT, "shoe", "Size 38", source="app_edit")
    facts.runtime.store.add_user_memory_entry(other)
    facts.runtime.checkpoint(force=True)
    before = saved(facts.runtime)
    ids = [f"{OWNER}:dentist", *{"one unknown": ["made-up"], "another person's": [other.entry_id]}.get(case, [])]
    if case == "database fails":
        def fail(*args, **kwargs):
            raise OSError("full")
        monkeypatch.setattr("nullion.runtime_persistence.save_user_memory_entries", fail)
    result = forget(facts, "Forget my dentist", *ids, quote="Delete it" if case == "not said by the user" else None)
    assert result.status == "failed" and result.output["deleted"] is False and result.output["reason"] == reason
    assert saved(facts.runtime) == before and facts.runtime.store.get_user_memory_entry(other.entry_id) == other


def test_a_request_to_forget_is_not_saved_again_from_its_own_words(facts):
    said = "Forget that my locker is 4182"
    again = item("locker_number", "my locker is 4182", source_quote="my locker is 4182")
    done = SimpleNamespace(tool_name="memory_forget", status="completed", output={"deleted": True}, error=None)
    result, model = save(facts, again, message=said, results=[done])
    assert result.skipped == "forget_request" and not hasattr(model, "request")


@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("said", ["Forget that my locker is 4182", "ロッカーが4182番だということは忘れて"])
def test_a_request_to_forget_is_not_saved_when_nullion_asks_back_first(facts, said, queued):
    from nullion.builder_memory import memory_write_baseline

    before = saved(facts.runtime)
    again = item("locker_number", said, source_quote=said, content_type="forget_request")
    if queued:
        say(facts, said, again, baseline=memory_write_baseline(facts.runtime.store, OWNER), at=datetime.now(UTC))
    else:
        _, model = save(facts, again, message=said)
        assert "forget_request" in json.dumps(model.request)
    assert saved(facts.runtime) == before


@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("state,wish", [
    ("The Harbor connection has the visits of nullion.ai", "For nullion.ai visits use my Harbor connection"),
    ("Harbor接続にはnullion.aiの訪問数があります", "nullion.aiの訪問数はHarbor接続を使って")])
def test_what_is_connected_is_not_saved_but_how_to_use_it_is(facts, state, wish, queued):
    from nullion.builder_memory import memory_write_baseline

    before = saved(facts.runtime)
    for said, change in ((state, {"kind": "environment_fact", "content_type": "connection_state"}), (wish, {"kind": "preference"})):
        change = item("visits_source", said, source_quote=said) | change
        if queued:
            say(facts, said, change, baseline=memory_write_baseline(facts.runtime.store, OWNER), at=datetime.now(UTC))
        else:
            _, model = save(facts, change, message=said)
            assert "connection_state" in json.dumps(model.request)
        assert saved(facts.runtime).keys() - before.keys() == ({"visits_source"} if said == wish else set())
    seen = facts.ask("telegram", "2222", prompt="nullion.ai Harbor visits")
    assert wish in seen and "told only by the live connections" in seen

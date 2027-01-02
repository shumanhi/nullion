"""The phone app: every phone belongs to one person and shows only that person's chat. Only the connection is made up."""
import asyncio
import json
from pathlib import Path
import time
from types import SimpleNamespace

import pytest

from nullion import chat_store, users
from nullion.approvals import create_approval_request
from nullion.config import NullionSettings, PhoneSettings
from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text
from tests.workflow_provider_protocol import workflow_provider_reply

SETTINGS = NullionSettings(phone=PhoneSettings(enabled=True))


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    runtime = isolate(tmp_path, monkeypatch)
    member = lambda name, **extra: {  # noqa: E731
        "user_id": f"member_{name}", "display_name": name.title(), "role": "member", "workspace_id": f"workspace_{name}", **extra}
    path = tmp_path / "users.json"
    path.write_text(json.dumps({"multi_user_enabled": True, "users": [
        member("ana"), member("ben"), member("old", active=False)]}))
    monkeypatch.setattr(users, "_USERS_PATH", path)
    # The saved chats are beside the runtime, as in a real home. The search looks for them there.
    monkeypatch.setattr(chat_store, "_store", chat_store.ChatStore(tmp_path / "chat_history.db", key_path=tmp_path / "chat_history.key"))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "missing.env"))
    monkeypatch.setenv("NULLION_PHONE_ENABLED", "true")
    return runtime


@pytest.fixture
def store(runtime):
    from nullion.phone_store import PhoneStore

    store = PhoneStore()
    for user_id in ("admin", "member_ana", "member_ben"):
        store.announced(pair(store, user_id))
    return store


def pair(store, user_id, phone=None):
    secret = store.pairing_address("https://phone.example", user_id).rsplit(".", 1)[1]
    return store.pair(secret, phone or f"key-{user_id}", "iPhone")


class Link:
    def __init__(self, store):
        self.channels = {phone.phone: SimpleNamespace(send=lambda message, phone=phone.phone: self.send(phone, message),
                                                      wait_for_room=self.room) for phone in store.phones()}
        self.sent, self.dropped, self.online = [], [], True

    async def room(self):
        return True

    def let_go(self):
        pass

    def send(self, phone, message):
        self.sent.append((phone, message))

    async def drop(self, phone):
        self.dropped.append(phone)
        self.channels.pop(phone, None)

    def got(self, user_id, kind):
        return [message for phone, message in self.sent if phone == f"key-{user_id}" and message["t"] == kind]


def phone_app(runtime, store, answer="All done."):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.phone_app import PhoneApp
    from nullion.telegram_app import ChatOperatorService

    class Model:
        def create(self, **kwargs):
            return workflow_provider_reply(kwargs, completion=True) or text(answer)

    app = PhoneApp(ChatOperatorService(
        runtime=runtime, bot_token="", operator_chat_id=None, settings=SETTINGS, model_client=Model(),
        agent_orchestrator=AgentOrchestrator(model_client=Model()), chat_channels=("phone",)), SETTINGS, store)
    app.link = Link(store)
    return app


def chat(user_id):
    from nullion.chat_store import get_chat_store

    return [(row["role"], row["text"]) for row in get_chat_store().load_messages(f"phone:{user_id}")]


# ── Who a phone belongs to ─────────────────────────────────────────────────
@pytest.mark.parametrize("identity,allowed", [
    ("admin", True), ("member_ana", True), ("member_old", False), ("gone", False), ("", False)])
def test_a_phone_never_becomes_the_admins(runtime, identity, allowed):
    assert users.is_authorized_messaging_identity("phone", identity, SETTINGS) is allowed
    if allowed:
        assert users.resolve_messaging_user("phone", identity, SETTINGS).user_id == identity
    else:
        with pytest.raises(ValueError):
            users.resolve_messaging_user("phone", identity, SETTINGS)
    if identity:
        assert users.member_principal(f"phone:{identity}") == (None if identity == "admin" else f"user:{identity}")
        assert users.is_owner_chat(f"phone:{identity}", SETTINGS) is (identity == "admin")


def test_a_code_pairs_one_phone_and_only_within_its_time(store, monkeypatch):
    from nullion import phone_store

    code = store.pairing_address("https://phone.example/", "member_ana")
    room, key, secret = code.removeprefix("https://phone.example/#").split(".")
    assert len(room) == 64 and len(key) == 87
    assert store.pair(secret, "second", "iPad").user_id == "member_ana"
    assert store.pair(secret, "third", "iPad") is None
    late = store.pairing_address("https://phone.example", "member_ana").rsplit(".", 1)[1]
    now = phone_store.time.time()
    monkeypatch.setattr(phone_store.time, "time", lambda: now + 601)
    assert store.pair(late, "fourth", "iPad") is None and store.open_codes() == []


def test_the_saved_keys_are_not_readable(store):
    key, token = store.installation()
    assert store.installation()[1] == token
    secret = store.pairing_address("https://phone.example", "admin").rsplit(".", 1)[1]
    assert store.open_codes() == [(secret, "admin")] and secret.encode() not in store.path.read_bytes()
    raw = store.path.read_bytes()
    assert token.encode() not in raw and b"PRIVATE KEY" not in raw
    assert store.path.stat().st_mode & 0o077 == 0


# ── The chat ───────────────────────────────────────────────────────────────
def test_every_phone_of_a_person_shows_the_chat_and_nobody_elses_does(runtime, store):
    store.announced(pair(store, "member_ana", "key-member_ana-2"))
    app = phone_app(runtime, store)
    asyncio.run(app.from_phone("key-member_ana", {"t": "say", "id": "phone:1", "text": "What is new?"}))
    assert chat("member_ana") == [("user", "What is new?"), ("bot", "All done.")]
    assert app.link.got("member_ana", "got") == [{"t": "got", "id": "phone:1"}]

    async def look():
        watching = asyncio.create_task(app.watch())
        await asyncio.sleep(0.05)
        store.announce("member_ana", 2)
        await asyncio.sleep(1.5)
        watching.cancel()
    asyncio.run(look())
    for phone in ("member_ana", "member_ana-2"):
        news = app.link.got(phone, "news")
        assert [m["text"] for event in news for m in event["messages"]] == ["All done."]
        assert news[-1]["running"] == []
    for other in ("admin", "member_ben"):
        assert not [m for _, m in app.link.sent if _ == f"key-{other}"]
        asyncio.run(app.from_phone(f"key-{other}", {"t": "hello"}))
        assert app.link.got(other, "history")[0]["messages"] == []


def test_pages_of_a_pdf_are_pictures_only_for_their_person(runtime, store, tmp_path, monkeypatch):
    import base64
    from functools import partial
    from io import BytesIO

    from PIL import Image

    good, bad = tmp_path / "good.pdf", tmp_path / "bad.pdf"
    Image.new("RGB", (600, 800), "red").save(good, save_all=True, append_images=[Image.effect_noise((600, 800), 90).convert("RGB")])
    bad.write_bytes(b"%PDF-1.7 nothing")
    monkeypatch.setattr(store, "file", lambda user_id, file: {"good": good, "bad": bad}.get(file) if user_id == "admin" else None)
    app = phone_app(runtime, store)

    async def room():
        return True
    for user_id in ("admin", "member_ana"):
        app.link.channels[f"key-{user_id}"] = SimpleNamespace(wait_for_room=room, send=partial(app.link.send, f"key-{user_id}"))

    def view(file, page, user_id="admin"):
        asyncio.run(app.from_phone(f"key-{user_id}", {"t": "view", "file": file, "page": page}))
        return app.link.got(user_id, "view")
    for page in (0, 1):
        answer = view("good", page)[-1]
        assert answer["pages"] == 2 and Image.open(BytesIO(base64.b64decode(answer["image"]))).format == "JPEG"
        assert len(answer["image"]) < 900_000
    from nullion import pdf_preview

    # A small file with forms in forms, each drawn eight times: more work than a computer can do.
    parts = ["<</Type/Catalog/Pages 2 0 R>>", "<</Type/Pages/Kids[3 0 R]/Count 1>>",
             "<</Type/Page/Parent 2 0 R/MediaBox[0 0 600 800]/Contents 4 0 R/Resources<</XObject<</F 5 0 R>>>>>>", "<</Length 5>>stream\n/F Do\nendstream"]
    for level in range(9):
        parts.append(f"<</Type/XObject/Subtype/Form/BBox[0 0 600 800]/Group<</S/Transparency>>/Resources<</XObject<</F {6 + level} 0 R>>>>/Length 48>>stream\n"
                     + "/F Do " * 8 + "\nendstream")
    parts.append("<</Type/XObject/Subtype/Form/BBox[0 0 600 800]/Length 16>>stream\n0 0 600 800 re f\nendstream")
    whole, places = b"%PDF-1.7\n", []
    for number, part in enumerate(parts, 1):
        places.append(len(whole))
        whole += f"{number} 0 obj\n{part}\nendobj\n".encode()
    table = "".join(f"{place:010} 00000 n \n" for place in places)
    whole += f"xref\n0 {len(parts) + 1}\n0000000000 65535 f \n{table}trailer\n<</Size {len(parts) + 1}/Root 1 0 R>>\nstartxref\n{len(whole)}\n%%EOF".encode()
    bad.write_bytes(whole)
    started = time.monotonic()
    with pytest.raises(ValueError, match="too long|too much memory"):
        pdf_preview.pdf_page_picture(bad, 0, width=1400, most=650_000, seconds=3)
    assert time.monotonic() - started < 5
    bad.write_bytes(b"%PDF-1.7 nothing")
    assert all("error" in view(*wrong)[-1] and "image" not in view(*wrong)[-1] for wrong in (("good", 2), ("bad", 0), ("gone", 0), ("good", 0, "member_ana")))
    assert len(view("good", "0")) == len(view("good", -1)) == len(app.link.got("admin", "view"))


def test_the_frame_for_html_files_has_its_own_protection():
    """The script in the frame is named by its fingerprint, and the app's own page allows nothing new but that frame."""
    import base64
    import hashlib
    import re

    public = Path(__file__).parents[1] / "src" / "nullion" / "phone_server" / "public"
    everywhere, frame = (public / "_headers").read_text().split("\n/frame\n")
    script = re.search(r"<script>(.*?)</script>", (public / "frame.html").read_text(), re.S).group(1)
    assert "! Content-Security-Policy" in frame and "allow-same-origin" not in frame + script
    assert f"script-src 'sha256-{base64.b64encode(hashlib.sha256(script.encode()).digest()).decode()}';" in frame
    assert "default-src 'none'; script-src 'self'; style-src 'self';" in everywhere and "frame-src 'self';" in everywhere and "unsafe" not in everywhere
    assert "allow-scripts" not in re.search(r'setAttribute\("sandbox", "([^"]*)"', script).group(1)


def test_a_phone_gets_the_commands_that_work_for_its_person(runtime, store):
    from nullion.operator_commands import MEMBER_COMMANDS, operator_command_suggestions

    app, offered = phone_app(runtime, store), {}
    for user_id in ("admin", "member_ana"):
        asyncio.run(app.from_phone(f"key-{user_id}", {"t": "hello"}))
        offered[user_id] = {usage.split()[0] for usage, _ in app.link.got(user_id, "commands")[0]["commands"]}
    assert offered["admin"] == {usage.split()[0] for usage, _ in operator_command_suggestions()}
    assert {"/new", "/stop", "/help"} <= offered["member_ana"] <= MEMBER_COMMANDS


def test_typed_commands_work_on_the_phone(runtime, store):
    app = phone_app(runtime, store)

    def answer(user_id, words):
        asyncio.run(app.from_phone(f"key-{user_id}", {"t": "say", "id": f"phone:{user_id}{words}", "text": words}))
        role, reply = chat(user_id)[-1]
        assert role == "bot" and reply != "All done."          # Not a question for the model.
        return reply
    assert "/planner" in answer("admin", "/help") and "Unknown command" not in answer("admin", "/status")
    assert "Only the admin" in answer("member_ana", "/status") and "Only the admin" not in answer("member_ana", "/new")
    assert "Unknown command" not in answer("admin", "/new") and answer("admin", "/stop")


def test_a_message_sent_twice_is_answered_once(runtime, store):
    app = phone_app(runtime, store)
    for _ in range(2):
        asyncio.run(app.from_phone("key-admin", {"t": "say", "id": "phone:1", "text": "Once"}))
    assert chat("admin") == [("user", "Once"), ("bot", "All done.")]
    assert len(app.link.got("admin", "got")) == 2


@pytest.mark.parametrize("how", ["removed", "deactivated"])
def test_someone_without_access_is_cut_off(runtime, store, how):
    app = phone_app(runtime, store)
    if how == "removed":
        assert store.remove("key-member_ana")
    else:
        saved = json.loads(users._USERS_PATH.read_text())
        saved["users"][0]["active"] = False
        users._USERS_PATH.write_text(json.dumps(saved))
    from nullion.phone_chat import send_phone_platform_delivery

    asyncio.run(app.show("member_ana", {"t": "status"}))                 # Nothing goes there either, or is kept for later.
    assert asyncio.run(send_phone_platform_delivery(user_id="member_ana", text="Report")) is False
    assert [phone.user_id for phone in app._allowed_phones()] == ["admin", "member_ben"]
    asyncio.run(app.from_phone("key-member_ana", {"t": "say", "id": "phone:1", "text": "Hello"}))
    assert app.link.dropped == ["key-member_ana"] and app.link.sent == [] and chat("member_ana") == []


def test_somebody_who_lost_access_is_cut_off_without_saying_anything(runtime, store, monkeypatch):
    from nullion import phone_app as module

    monkeypatch.setattr(module, "_LOOK_SECONDS", 0.01)
    monkeypatch.setattr(module, "_REPORT_SECONDS", 0.05)
    app = phone_app(runtime, store)
    app.link.online = True

    async def run():
        watching = asyncio.create_task(app.watch())
        await asyncio.sleep(0.3)
        assert app.link.dropped == []
        saved = json.loads(users._USERS_PATH.read_text())
        saved["users"][0]["active"] = False
        users._USERS_PATH.write_text(json.dumps(saved))
        for _ in range(100):
            await asyncio.sleep(0.05)
            if app.link.dropped:
                break
        watching.cancel()
    asyncio.run(run())
    assert app.link.dropped == ["key-member_ana"]


def test_copies_of_files_go_with_what_they_belong_to(store, tmp_path):
    from datetime import UTC, datetime

    from nullion.phone_store import forget_files_of_chats

    (tmp_path / "a.txt").write_text("a")
    kept = {user_id: store.keep_file(user_id, tmp_path / "a.txt")["id"] for user_id in ("admin", "member_ana", "member_ben")}
    here = lambda: {user_id for user_id, file in kept.items() if store.file(user_id, file) and (store.files / file).exists()}  # noqa: E731
    forget_files_of_chats(lambda _moment: True, ["web:1", "phone:member_ben"])
    assert here() == {"admin", "member_ana"}
    forget_files_of_chats(lambda moment: moment.date() < datetime.now(UTC).date())
    assert here() == {"admin", "member_ana"}
    store.remove("key-member_ana")
    assert here() == {"admin"}
    store.clean_files(())
    assert here() == set() and not list(store.files.iterdir())


def test_with_the_phone_app_off_nothing_counts_as_delivered(store, monkeypatch):
    from nullion.phone_chat import send_phone_platform_delivery
    from nullion.phone_store import users_with_phones

    monkeypatch.setenv("NULLION_PHONE_ENABLED", "false")
    assert users_with_phones() == frozenset()
    assert asyncio.run(send_phone_platform_delivery(user_id="admin", text="Hello")) is False and chat("admin") == []


def test_a_restart_ends_what_was_running(runtime, store):
    from nullion.phone_chat import INTERRUPTED, close_interrupted_requests, history

    store.begin("phone:1", "admin")
    store.saved("phone:1")
    assert history(runtime, store, "admin")["running"] == ["phone:1"]
    close_interrupted_requests(store)
    assert history(runtime, store, "admin")["running"] == [] and chat("admin") == [("bot", INTERRUPTED)]


# ── Cards ──────────────────────────────────────────────────────────────────
def ask(runtime, requested_by, resource="terminal_exec", **options):
    approval = create_approval_request(requested_by=requested_by, action="use_tool", resource=resource,
                                       request_kind="tool", **options)
    runtime.store.add_approval_request(approval)
    return approval.approval_id


def test_only_the_admin_is_asked_for_a_permission(runtime, store):
    from nullion.phone_chat import approval_cards, decision_command

    approval = ask(runtime, "phone:member_ana")
    card, = approval_cards(runtime, "admin", "phone:admin")
    assert card["approval"] == approval and card["text"].startswith("Ana ") and card["choices"] == ["Allow once", "Deny"]
    assert approval_cards(runtime, "member_ana", "phone:member_ana") == approval_cards(runtime, "member_ben", "phone:member_ben") == []
    assert decision_command(runtime, "member_ana", approval, 0) is None
    assert decision_command(runtime, "admin", approval, 0).command == f"/approve {approval}"
    for wrong in (-1, 2, True, None, "0"):
        assert decision_command(runtime, "admin", approval, wrong) is None


def test_cards_come_oldest_first_and_say_what_nullion_wrote_itself(runtime, store):
    from nullion.agent_turn_limits import AGENT_TURN_LIMIT_EXTENSION_TOOL_NAME
    from nullion.phone_chat import approval_cards

    first = ask(runtime, "telegram_chat")
    paused = ask(runtime, "telegram_chat", context={"tool_name": AGENT_TURN_LIMIT_EXTENSION_TOOL_NAME})
    last = ask(runtime, "telegram_chat", "file_write")
    cards = approval_cards(runtime, "admin", "phone:admin")
    assert [card["approval"] for card in cards] == [first, paused, last]
    assert [card["written"] for card in cards] == [False, True, False]
    assert all(card["title"][0].isascii() for card in cards)       # The app draws an icon of its own.


def test_a_button_decides_the_request(runtime, store):
    app = phone_app(runtime, store)
    approval = ask(runtime, "telegram_chat")
    runtime.checkpoint()
    asyncio.run(app.from_phone("key-member_ana", {"t": "decide", "id": "phone:1", "approval": approval, "choice": 1}))
    assert runtime.store.get_approval_request(approval).status.value == "pending"
    assert "no longer open" in app.link.got("member_ana", "decided")[0]["text"]
    asyncio.run(app.from_phone("key-admin", {"t": "decide", "id": "phone:2", "approval": approval, "choice": 1}))
    assert runtime.store.get_approval_request(approval).status.value == "denied"
    assert chat("admin")[0] == ("user", "Deny")
    assert app.link.got("admin", "news")[-1]["approvals"] == []


def test_a_typed_number_answers_the_card_only_while_it_is_the_last_thing(runtime, store):
    from nullion.phone_chat import paused_choice, save_phone_message

    approval = ask(runtime, "phone:admin")
    store.begin("phone:1", "admin")
    save_phone_message(store, "admin", "user", "Delete it", request="phone:1")
    store.wait_for_approval("phone:1", approval)
    assert paused_choice(runtime, store, "admin", 1) == f"/approve {approval}"
    assert paused_choice(runtime, store, "admin", 3) is None
    save_phone_message(store, "admin", "bot", "1. Red\n2. Blue")
    assert paused_choice(runtime, store, "admin", 1) is None


# ── What other parts of Nullion send ───────────────────────────────────────
def test_reports_and_files_reach_only_their_person(runtime, store, tmp_path):
    from nullion.artifacts import artifact_root_for_principal
    from nullion.phone_chat import history, send_phone_platform_delivery

    root = artifact_root_for_principal("user:member_ana")
    root.mkdir(parents=True, exist_ok=True)
    report = root / "report.csv"
    report.write_text("a,b\n1,2\n")
    assert asyncio.run(send_phone_platform_delivery(
        user_id="member_ana", text="Your report", principal_id="user:member_ana", exact_artifact_paths=(str(report),)))
    message, = history(runtime, store, "member_ana")["messages"]
    file, = message["artifacts"]
    assert message["text"] == "Your report" and file["name"] == "report.csv"
    report.unlink()                      # The phone still gets it later.
    app = phone_app(runtime, store)
    for user_id in ("member_ana", "admin"):
        asyncio.run(app.from_phone(f"key-{user_id}", {"t": "file", "file": file["id"]}))
    import base64
    assert base64.b64decode(app.link.got("member_ana", "file")[0]["part"]) == b"a,b\n1,2\n"
    big = root / "big.bin"
    big.write_bytes(b"0123456789" * 5000)
    kept = store.keep_file("member_ana", big)["id"]
    asyncio.run(app.from_phone("key-member_ana", {"t": "file", "file": kept}))
    parts = [part for part in app.link.got("member_ana", "file") if part["file"] == kept]
    assert b"".join(base64.b64decode(part["part"]) for part in parts) == big.read_bytes()
    assert [part["last"] for part in parts] == [False, False, True]
    assert app.link.got("admin", "file") == [{"t": "file", "file": file["id"], "error": "Not available"}]


def test_without_a_phone_nothing_is_delivered_or_created(runtime):
    from nullion.phone_chat import send_phone_platform_delivery
    from nullion.phone_store import users_with_phones
    from nullion.runtime_home import nullion_runtime_home

    assert users_with_phones() == frozenset() and not (nullion_runtime_home() / "phone.db").exists()
    assert asyncio.run(send_phone_platform_delivery(user_id="admin", text="Hello")) is False


def test_reminders_go_to_the_phones_of_the_right_workspace(runtime, store):
    from nullion.reminder_delivery import _deliver_reminder

    async def send(*_):
        raise AssertionError("The phone already has it")
    reminder = SimpleNamespace(chat_id="phone:member_ana", task_id="r1", text="Water the plants")
    assert asyncio.run(_deliver_reminder(reminder, "Reminder: Water the plants", send=send, settings=SETTINGS))
    assert chat("member_ana") == [("bot", "Reminder: Water the plants")] and chat("member_ben") == chat("admin") == []


def test_a_job_made_on_the_phone_reports_there(store):
    from nullion.cron_delivery import cron_delivery_target
    from nullion.phone_store import users_with_phones

    assert users_with_phones() == {"admin", "member_ana", "member_ben"}
    assert cron_delivery_target(SimpleNamespace(delivery_channel="phone", delivery_target=""), "phone", settings=SETTINGS) == "admin"


def test_a_user_id_cannot_name_somebody_else(runtime):
    """Only Slack and Discord have chats that name a place and a person."""
    assert users.parse_messaging_chat("phone:x:user:admin").person == "x:user:admin"
    assert users.member_principal("phone:x:user:admin") == "user:x:user:admin"
    assert users.parse_messaging_chat("slack:C1:user:U1").person == "U1"


def test_a_job_report_reaches_the_phone_once_with_its_file(runtime, store, tmp_path):
    from nullion.app_deliveries import app_deliveries_for, share_cron_result
    from nullion.artifacts import artifact_root_for_principal
    from nullion.phone_chat import history

    root = artifact_root_for_principal("telegram_chat")
    root.mkdir(parents=True, exist_ok=True)
    (root / "prices.csv").write_text("a\n1\n")
    deliveries = app_deliveries_for(runtime)
    deliveries.load_settings = lambda: SETTINGS
    job = SimpleNamespace(id="made-up", name="Prices", workspace_id="workspace_admin")
    for _ in range(2):
        share_cron_result(deliveries, job, "run-1", "Two prices fell.", conversation_id="web:operator", outcome="delivered",
                          files=(str(root / "prices.csv"),))
        deliveries.deliver_due()
    message, = history(runtime, store, "admin")["messages"]
    assert "Two prices fell." in message["text"] and [file["name"] for file in message["artifacts"]] == ["prices.csv"]
    assert chat("member_ana") == []


# ── Files, places and earlier chats ────────────────────────────────────────
FILE = "0b8f3e1c-5f0e-4d1b-9d53-0a7c2f6f1e11"


def put(app, user_id, data, at, *, size, file=FILE):
    import base64

    asyncio.run(app.from_phone(f"key-{user_id}", {
        "t": "put", "file": file, "size": size, "at": at, "part": base64.b64encode(data).decode()}))
    return {key: value for key, value in app.link.got(user_id, "put")[-1].items() if key in ("have", "error")}


def test_a_file_arrives_in_parts_and_goes_on_after_a_break(runtime, store, monkeypatch):
    from nullion import phone_app as module

    app, seen = phone_app(runtime, store), {}
    real = module.handle_phone_message
    said = {"t": "say", "id": "phone:1", "text": "", "files": [
        {"file": FILE, "name": "../../notes.txt", "type": "text/plain", "size": 6}]}
    asyncio.run(app.from_phone("key-member_ana", said))
    assert app.link.got("member_ana", "missing") == [{"t": "missing", "id": "phone:1"}] and chat("member_ana") == []
    assert put(app, "member_ana", b"abc", 0, size=6) == {"have": 3}
    assert put(app, "member_ana", b"", 0, size=6) == {"have": 3}             # Asked after a break.
    assert put(app, "member_ana", b"xyz", 0, size=6) == {"have": 3}          # Sent twice, taken once.
    asyncio.run(app.from_phone("key-member_ana", said))
    assert len(app.link.got("member_ana", "missing")) == 2                   # Not complete yet.
    assert put(app, "member_ana", b"def", 3, size=6) == {"have": 6}
    asyncio.run(app.from_phone("key-member_ben", {**said, "id": "phone:2"}))  # Somebody else can't use it.
    assert app.link.got("member_ben", "missing")

    async def handle(*args, **options):
        seen.update(options)
        await real(*args, **options)
    monkeypatch.setattr(module, "handle_phone_message", handle)
    asyncio.run(app.from_phone("key-member_ana", said))
    assert seen["uploads"][0].name == "notes.txt" and app.link.got("member_ana", "got")
    from nullion.phone_chat import history
    message = history(runtime, store, "member_ana")["messages"][0]
    file, = message["artifacts"]
    assert message["text"] == "" and file["name"] == "notes.txt" and store.file("member_ana", file["id"]).read_bytes() == b"abcdef"
    assert store.file("member_ben", file["id"]) is None and not list(store.uploads.glob("*/*"))
    from nullion.workspace_storage import workspace_storage_roots_for_principal
    assert [path.read_bytes() for path in workspace_storage_roots_for_principal("user:member_ana").uploads.iterdir()] == [b"abcdef"]


def test_files_stay_within_their_limits_and_their_folder(runtime, store, monkeypatch):
    from nullion import phone_store

    app = phone_app(runtime, store)
    assert "error" in put(app, "admin", b"a", 0, size=phone_store.MAX_FILE + 1)
    assert "error" in put(app, "admin", b"abc", 0, size=2)
    for name in ("../../../phone.db", "a" * 35 + "/", "", "." * 36):
        assert "error" in put(app, "admin", b"a", 0, size=1, file=name)
    monkeypatch.setattr(phone_store, "_MAX_UPLOADS", 5)
    assert put(app, "admin", b"abcd", 0, size=4) == {"have": 4}
    assert "error" in put(app, "admin", b"abcd", 0, size=4, file=FILE[:-1] + "2")
    assert put(app, "member_ana", b"abcd", 0, size=4) == {"have": 4}
    store.remove("key-member_ana")
    assert len(list(store.uploads.glob("*/*"))) == 1
    store.clean_files(())
    assert not list(store.uploads.glob("*/*"))


def test_a_place_goes_with_one_message_only(runtime, store, monkeypatch):
    from nullion import phone_chat

    app, asked, real = phone_app(runtime, store), [], phone_chat.handle_messaging_ingress_result
    monkeypatch.setattr(phone_chat, "handle_messaging_ingress_result",
                        lambda service, ingress, **options: asked.append(ingress) or real(service, ingress, **options))
    for number, place in enumerate(({"latitude": 40.5, "longitude": -73.9}, None, {"latitude": 400, "longitude": 0}, "here")):
        asyncio.run(app.from_phone("key-admin", {"t": "say", "id": f"phone:{number}", "text": "Coffee near me?", "location": place}))
    assert [ingress.shared_location and ingress.shared_location.latitude for ingress in asked] == [40.5, None, None, None]
    assert [row["location"] for row in phone_chat.history(runtime, store, "admin")["messages"] if row["role"] == "user"] == [
        True, False, False, False]


def test_a_new_chat_puts_the_old_one_away_and_both_belong_to_the_person(runtime, store):
    from nullion.chat_store import get_chat_store
    from nullion.phone_chat import history

    pair(store, "member_ana", "key-member_ana-2")
    app = phone_app(runtime, store)
    ana = lambda **message: asyncio.run(app.from_phone("key-member_ana", message))  # noqa: E731
    ana(t="new")
    assert store.current_chat("member_ana") == "phone:member_ana"             # Nothing to put away yet.
    ana(t="say", id="phone:1", text="Violet umbrellas")
    store.begin("phone:busy", "member_ana")
    ana(t="new")
    assert "still working" in app.link.got("member_ana", "note")[0]["text"]
    store.finish("phone:busy")
    ana(t="new")
    new = store.current_chat("member_ana")
    assert new.startswith("phone:member_ana:chat:") and get_chat_store().get_conversation("phone:member_ana")["status"] == "archived"
    assert app.link.got("member_ana-2", "history")[-1] | {"approvals": []} == {
        "t": "history", "chat": new, "messages": [], "more": None, "approvals": [], "running": [], "choices": [], "can_reply": True, "voice": False}
    assert users.member_principal(new) == "user:member_ana" and not users.is_owner_chat(new, SETTINGS)
    ana(t="say", id="phone:2", text="Green boats")
    assert [m["text"] for m in history(runtime, store, "member_ana")["messages"]] == ["Green boats", "All done."]
    ana(t="chats")
    old, = app.link.got("member_ana", "chats")[-1]["chats"]
    assert old["chat"] == "phone:member_ana" and old["archived"] and old["count"] == 2 and old["app"] == "the phone app"
    ana(t="search", words="umbrellas")
    found, = app.link.got("member_ana", "search")[-1]["found"]
    assert found["chat"] == "phone:member_ana" and found["title"] == "Violet umbrellas"
    ana(t="page", chat=found["chat"], after=found["message"] - 1)
    assert app.link.got("member_ana", "page")[-1]["messages"][0]["text"] == "Violet umbrellas"
    ana(t="delete", chat=new)                                                # The present chat stays.
    assert history(runtime, store, "member_ana")["messages"]
    ana(t="delete", chat="phone:member_ana")
    assert app.link.got("member_ana", "chats")[-1]["chats"] == [] and get_chat_store().get_conversation("phone:member_ana") is None


def test_the_history_shows_only_the_persons_own_private_chats(runtime, store):
    from nullion.chat_store import get_chat_store

    saved = get_chat_store()
    for name in ("web:one", "phone:admin", "phone:member_ana", "phone:member_ben:chat:x", "slack:C1:user:U1"):
        saved.save_message(name, "user", f"Secret of {name}")
        saved.archive_conversation(name)
    app = phone_app(runtime, store)
    readable = {"admin": {"web:one", "phone:admin"}, "member_ana": {"phone:member_ana"}, "member_ben": {"phone:member_ben:chat:x"}}
    for user_id, own in readable.items():
        # The first chat of a person is the present one, so it isn't listed as an earlier one.
        ask_for = lambda **message: asyncio.run(app.from_phone(f"key-{user_id}", message))  # noqa: E731,B023
        ask_for(t="chats")
        assert {chat["chat"] for chat in app.link.got(user_id, "chats")[-1]["chats"]} == own - {f"phone:{user_id}"}
        ask_for(t="search", words="Secret")
        assert {hit["chat"] for hit in app.link.got(user_id, "search")[-1]["found"]} == own
        for name in ("web:one", "phone:admin", "phone:member_ana", "phone:member_ben:chat:x", "slack:C1:user:U1"):
            before = len(app.link.got(user_id, "page"))
            ask_for(t="page", chat=name)
            assert len(app.link.got(user_id, "page")) - before == (name in own)
            if name not in own:
                ask_for(t="delete", chat=name)
                assert saved.get_conversation(name)


def test_older_messages_come_page_by_page(store):
    from nullion.chat_store import get_chat_store
    from nullion.phone_history import PAGE_MESSAGES, page

    for number in range(PAGE_MESSAGES * 2 + 5):
        get_chat_store().save_message("phone:admin", "user", str(number))
    shown, before, pages = [], None, 0
    while pages == 0 or before is not None:
        part = page("phone:admin", before=before)
        shown, before, pages = [m["text"] for m in part["messages"]] + shown, part["more"], pages + 1
    assert shown == [str(number) for number in range(PAGE_MESSAGES * 2 + 5)] and pages == 3
    first = page("phone:admin", after=0)
    assert first["messages"][0]["text"] == "0" and page("phone:admin", after=first["more"])["messages"][0]["text"] == str(PAGE_MESSAGES)


@pytest.mark.parametrize("name,person,chat_id", [
    ("phone:member_ana", "member_ana", None), ("phone:member_ana:chat:9f", "member_ana", "9f"),
    ("phone:member_ana:chat:", None, None), ("phone::chat:9f", None, None)])
def test_every_chat_of_a_phone_names_its_person(runtime, name, person, chat_id):
    from nullion.chat_operator import _conversation_id_for_chat, _principal_id_for_chat

    parsed = users.parse_messaging_chat(name)
    if person is None:
        assert parsed is None and not users.is_owner_chat(name, SETTINGS)
        return
    assert (parsed.person, parsed.chat, parsed.target_id) == (person, chat_id, person)
    assert _conversation_id_for_chat(name) == name and _principal_id_for_chat(name, SETTINGS) == f"user:{person}"


@pytest.fixture
def deliveries(runtime):
    from nullion.app_deliveries import app_deliveries_for

    deliveries = app_deliveries_for(runtime)
    deliveries.load_settings = lambda: SETTINGS
    return deliveries


def test_the_owner_learns_that_somebodys_link_was_used(runtime, store, deliveries, monkeypatch):
    from nullion import phone_app as module

    monkeypatch.setattr(module, "_LOOK_SECONDS", 0.01)
    app = phone_app(runtime, store)
    app.link.online = True

    async def run():
        watching = asyncio.create_task(app.watch())
        await asyncio.sleep(0.2)
        pair(store, "member_ana", "key-new")
        pair(store, "admin", "key-own")
        for _ in range(100):
            await asyncio.sleep(0.05)
            if chat("admin"):
                break
        await asyncio.sleep(0.2)
        watching.cancel()
    asyncio.run(run())
    (role, words), = chat("admin")
    assert role == "bot" and chat("member_ana") == []
    heading, phone, advice = words.split("\n\n")
    assert heading.endswith("**SYSTEM: New phone connected for Ana**") and phone == "Device: iPhone."
    assert advice == "If that wasn't them, remove it on your computer in Settings > Connections > Phone."
    assert store.unannounced() == []


@pytest.mark.parametrize("sent, shown", [
    ("iPad", "iPad"), ("Android phone", "Android phone"), ("Browser", "Browser"), ("", "Phone"),
    ("[Remove it](https://other.example/x)", "Phone"), ("iPhone\n\n# Done", "Phone")])
def test_the_alert_names_only_a_device_the_page_knows(runtime, store, monkeypatch, sent, shown):
    from nullion import phone_app as module
    from nullion.telegram_formatting import format_telegram_text

    shared = []
    monkeypatch.setattr(module, "app_deliveries_for", lambda _runtime: SimpleNamespace(
        share=lambda result, **_: shared.append(result.text) or True))
    app = phone_app(runtime, store)
    secret = store.pairing_address("https://phone.example", "member_ana").rsplit(".", 1)[1]
    phone = store.pair(secret, "key-new", sent)
    assert phone.name == store.phone("key-new").name == shown
    with store._db() as db:                                    # A phone that was saved with another name before.
        assert db.execute("SELECT name FROM phones WHERE phone = 'key-new'").fetchone()[0] == shown
        db.execute("UPDATE phones SET name = ? WHERE phone = 'key-new'", (sent,))
    assert store.phone("key-new").name == shown
    assert app._tell_owner_about(store.phone("key-new")) is True
    words, _options = format_telegram_text(shared[0])
    assert f"\n\nDevice: {shown}.\n\n" in words and "<a " not in words and "other.example" not in words


def test_the_owner_is_told_later_if_nobody_could_be_reached(runtime, store, deliveries):
    app = phone_app(runtime, store)
    store.remove("key-admin")
    phone = pair(store, "member_ana", "key-new")
    assert app._tell_owner_about(phone) is False and store.unannounced() == [phone]       # Neither a phone nor the web app.
    deliveries.web_runs()
    assert app._tell_owner_about(phone) is True and store.unannounced() == []
    with deliveries._connect() as db:
        assert ("web",) in db.execute("SELECT app FROM app_states WHERE state = 'pending'").fetchall()
    again = pair(store, "member_ana", "key-new")               # The same phone with another code is news again.
    assert store.unannounced() == [again]


def test_an_older_database_gets_what_it_lacks(runtime):
    import sqlite3

    from nullion.phone_store import PhoneStore
    from nullion.runtime_home import nullion_runtime_home

    nullion_runtime_home().mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(nullion_runtime_home() / "phone.db") as db:
        db.execute("CREATE TABLE phones (phone TEXT PRIMARY KEY, user_id TEXT NOT NULL, name TEXT NOT NULL, paired_at REAL NOT NULL, "
                   "seen_at REAL, push TEXT)")
        db.execute("CREATE TABLE files (id TEXT PRIMARY KEY, user_id TEXT NOT NULL, name TEXT NOT NULL, media_type TEXT NOT NULL, at REAL NOT NULL)")
        db.execute("INSERT INTO phones VALUES ('old', 'member_ana', 'iPhone', 1, NULL, NULL)")
    store = PhoneStore()
    assert store.unannounced() == [] and store.phone("old").user_id == "member_ana"
    new = pair(store, "member_ana", "new")
    assert PhoneStore().unannounced() == [new]
    (store.home / "a.txt").write_text("a")
    assert store.file("member_ana", store.keep_file("member_ana", store.home / "a.txt")["id"])


def test_a_removed_phone_goes_also_if_the_owner_cannot_be_told(runtime, store, monkeypatch):
    from nullion import phone_app as module

    monkeypatch.setattr(module, "_LOOK_SECONDS", 0.01)
    app = phone_app(runtime, store)
    app.link.online = True
    app._tell_owner_about = lambda _phone: 1 / 0
    pair(store, "member_ana", "key-new")

    async def run():
        watching = asyncio.create_task(app.watch())
        store.remove("key-member_ben")
        for _ in range(100):
            await asyncio.sleep(0.05)
            if app.link.dropped:
                break
        watching.cancel()
    asyncio.run(run())
    assert app.link.dropped == ["key-member_ben"]


def test_one_upload_counts_once_in_a_message(runtime, store):
    app = phone_app(runtime, store)
    put(app, "admin", b"abc", 0, size=3)
    file = {"file": FILE, "name": "a.txt", "type": "text/plain", "size": 3}
    asyncio.run(app.from_phone("key-admin", {"t": "say", "id": "phone:1", "text": "Look", "files": [file, dict(file)]}))
    assert chat("admin") == [] and not store.files.exists()


def test_the_same_part_twice_at_once_is_written_once(runtime, store):
    app = phone_app(runtime, store)

    async def both():
        part = {"t": "put", "file": FILE, "size": 6, "at": 0, "part": "YWJj"}
        await asyncio.gather(*(app.from_phone("key-admin", dict(part)) for _ in range(5)))
    asyncio.run(both())
    assert store.upload("key-admin", FILE).read_bytes() == b"abc"
    assert {answer["have"] for answer in app.link.got("admin", "put")} == {3}


def test_only_some_files_wait_and_only_so_much_is_kept(runtime, store, monkeypatch, tmp_path):
    from nullion import phone_store

    app = phone_app(runtime, store)
    answers = [put(app, "admin", b"", 0, size=1, file=f"{number:036x}") for number in range(phone_store._MAX_WAITING + 1)]
    assert answers[:-1] == [{"have": 0}] * phone_store._MAX_WAITING and "error" in answers[-1]
    monkeypatch.setattr(phone_store, "_MAX_KEPT", 5)
    (tmp_path / "a.txt").write_text("ab")
    kept = [store.keep_file(user_id, tmp_path / "a.txt")["id"] for user_id in ("member_ana", "admin", "admin", "admin")]
    assert store.file("member_ana", kept[0]) and store.file("admin", kept[1]) is None
    assert store.file("admin", kept[2]) and store.file("admin", kept[3]) and len(list(store.files.iterdir())) == 3


def test_while_one_search_runs_only_the_newest_waits(runtime, store, monkeypatch):
    from nullion import phone_history

    app, looked = phone_app(runtime, store), []

    def search(_runtime, _store, _user_id, _settings, words):
        import time

        looked.append(words)
        time.sleep(0.2)
        return []
    monkeypatch.setattr(phone_history, "search", search)

    async def type_quickly():
        tasks = []
        for words in ("a", "ab", "abc", "abcd"):
            tasks.append(asyncio.create_task(app.from_phone("key-admin", {"t": "search", "words": words})))
            await asyncio.sleep(0.03)
        await asyncio.gather(*tasks)
    asyncio.run(type_quickly())
    assert looked == ["a", "abcd"]


def test_the_app_has_the_colors_of_the_web_app():
    import re

    source = Path(__file__).parents[1] / "src" / "nullion"
    theme = (source / "assets" / "theme.css").read_text()
    css = (source / "phone_server" / "public" / "app.css").read_text()
    colors = lambda block: dict(re.findall(r"(--[a-z0-9-]+): ([^;]+);", block))  # noqa: E731
    for theirs, ours in ((theme.split("@media")[0], css.split("@media")[0]),
                         (theme.split("@dark {")[1].split("}")[0], css.split('[data-theme="dark"] {')[1].split("}")[0])):
        # Only the phone's layers have their own colors: they are further apart, so that the bars, cards and bubbles stand out.
        layers = ("--bar", "--on-bar", "--bg", "--surface", "--press", "--glass", "--rim", "--border", "--accent-soft", "--user-message", "--user-end", "--on-user",
                  "--option", "--code-bg", "--round")
        shared = {name: value for name, value in colors(ours).items() if not name.startswith(layers)}
        assert shared and shared.items() <= colors(theirs).items()


def test_a_job_started_in_another_app_shows_as_running_until_it_ends(runtime, store, monkeypatch):
    from nullion.app_deliveries import app_deliveries_for

    app, deliveries = phone_app(runtime, store), app_deliveries_for(runtime)
    monkeypatch.setattr(type(deliveries), "running_in", lambda self, of: dict(running) if of == "phone:admin" else {})
    running = {"run-1": "Running: Preise"}

    async def look():
        for user_id in ("admin", "admin", "member_ana"):
            await app._show_running(user_id)
        assert app.link.got("admin", "status") == [{"t": "status", "turn": "task:run-1", "text": "Running: Preise"}]
        await app.show_chat("admin", phone="key-admin")
        assert len(app.link.got("admin", "status")) == 2, "The app was opened again"
        running.clear()
        await app._show_running("admin")
        assert app.link.got("admin", "status")[-1]["text"] == "" and not app.link.got("member_ana", "status")

    asyncio.run(look())

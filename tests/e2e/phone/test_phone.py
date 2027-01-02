"""The phone app from end to end: a browser as the phone, the meeting server as Cloudflare runs it, and Nullion's own chat.

Only the model's answers are made up. Run it with ``tests/e2e/phone/run.sh``.
"""
import asyncio
from dataclasses import replace
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import time
import wave
from types import SimpleNamespace

import pytest

pytestmark = [
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1" or not shutil.which("wrangler"), reason="run tests/e2e/phone/run.sh")]
if not shutil.which("wrangler"):
    pytest.skip("run tests/e2e/phone/run.sh", allow_module_level=True)

import aiohttp  # noqa: E402
from playwright.async_api import async_playwright, expect  # noqa: E402
import pytest_asyncio  # noqa: E402

from nullion import chat_store  # noqa: E402
from nullion.config import NullionSettings, PhoneSettings  # noqa: E402
from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text  # noqa: E402
from tests.workflow_provider_protocol import workflow_provider_reply  # noqa: E402

SERVER = "http://127.0.0.1:8787"
SETTINGS = NullionSettings(phone=PhoneSettings(enabled=True, server=SERVER))
SOURCES = Path(__file__).resolve().parents[3] / "src" / "nullion" / "phone_server"
ANSWERS = {
    "long": "word " * 9000 + "Zürich 𝄞 end",
    "tricky": "<img src=x onerror=\"document.title='bad'\"> [bad](javascript:alert(1)) [good](https://example.com)",
}
READ_PICTURE = """async bytes => {
    const image = await createImageBitmap(new Blob([new Uint8Array(bytes)]));
    const canvas = Object.assign(document.createElement('canvas'), {width: image.width, height: image.height});
    const draw = canvas.getContext('2d');
    draw.drawImage(image, 0, 0);
    return jsQR(draw.getImageData(0, 0, image.width, image.height).data, image.width, image.height).data;
}"""
OFFERS_SOUND = """const createOffer = RTCPeerConnection.prototype.createOffer;
RTCPeerConnection.prototype.createOffer = function (...options) { this.addTransceiver('audio'); return createOffer.apply(this, options); };"""
NO_DIRECT_WAY = "RTCPeerConnection.prototype.setRemoteDescription = async () => {};"


async def until(check, seconds=20):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            if value := await check():
                return value
        except (aiohttp.ClientError, OSError):
            pass
        await asyncio.sleep(0.1)
    raise AssertionError("It did not happen in time")


class Model:
    """Says what it was asked, or a prepared text. A question that starts with "slow" waits for ``release``."""

    def __init__(self):
        import threading

        self.release, self.asked, self.got = threading.Event(), [], []
        self.release.set()

    def create(self, **kwargs):
        if (reply := workflow_provider_reply(kwargs, completion=True)) is not None:
            return reply
        if not self.release.is_set() and any(tool.get("name") == "SelectTurnRelationship" for tool in kwargs.get("tools") or ()):
            return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": "relation", "name": "SelectTurnRelationship",
                                                            "input": {"relationship": "separate", "confidence": 0.98}}]}
        content = next(m["content"] for m in reversed(kwargs["messages"]) if m["role"] == "user")
        words = content if isinstance(content, str) else " ".join(block.get("text", "") for block in content)
        questions = re.findall(r"(long|tricky|(?:slow|plain) [a-z ]+)\s*$", words, re.MULTILINE)      # A place comes after it.
        asked = questions[-1] if questions else words[-60:]
        self.asked.append(asked)
        self.got.append(json.dumps([kwargs.get("system"), kwargs["messages"]], ensure_ascii=False))
        if asked.startswith("slow"):
            self.release.wait(30)
        return text(ANSWERS.get(asked, f"**{asked}**"))


class World:
    async def start(self, folder: Path, monkeypatch):
        from nullion.phone_libraries import fetch_libraries, load_libraries
        from nullion.phone_store import PhoneStore

        monkeypatch.setenv("NULLION_ENV_FILE", str(folder / "missing.env"))
        monkeypatch.setenv("NULLION_PHONE_ENABLED", "true")
        self.folder, self.http, self.model = folder, aiohttp.ClientSession(), Model()
        self.runtime = isolate(folder, monkeypatch)
        # The saved chats are beside the runtime, as in a real home. The search looks for them there.
        monkeypatch.setattr(chat_store, "_store", chat_store.ChatStore(folder / "chat_history.db", key_path=folder / "chat_history.key"))
        await asyncio.to_thread(fetch_libraries)       # The real packages, as on a person's computer.
        load_libraries()
        self.store = PhoneStore()
        await self.start_server()
        await self.start_app()
        self.playwright = await async_playwright().start()
        self.browser = await self.playwright.chromium.launch(args=[
            "--disable-features=WebRtcHideLocalIpsWithMdns", "--use-fake-device-for-media-stream",
            "--use-fake-ui-for-media-stream"])       # This browser has no question of its own for the microphone.

    async def start_server(self, *options, state="wrangler"):
        copy = self.folder / "server"
        if not copy.exists():
            shutil.copytree(SOURCES, copy)
            config = copy / "wrangler.jsonc"      # All tests knock from one address.
            config.write_text(config.read_text().replace('"limit": 60', '"limit": 5000'))
        self.server = await asyncio.create_subprocess_exec(
            "wrangler", "dev", "--port", "8787", "--ip", "127.0.0.1", "--persist-to", str(self.folder / state), *options,
            cwd=copy, start_new_session=True, stdout=(self.folder / "server.log").open("w"), stderr=asyncio.subprocess.STDOUT)

        async def runs():
            async with self.http.get(f"{SERVER}/meet/version") as response:
                return response.status == 200
        await until(runs, 60)

    async def stop_server(self):
        os.killpg(self.server.pid, signal.SIGKILL)
        await self.server.wait()

    async def start_app(self):
        from nullion.agent_orchestrator import AgentOrchestrator
        from nullion.phone_app import PhoneApp
        from nullion.phone_link import PhoneLink
        from nullion.telegram_app import ChatOperatorService

        self.app = PhoneApp(ChatOperatorService(
            runtime=self.runtime, bot_token="", operator_chat_id=None, settings=SETTINGS, model_client=self.model,
            agent_orchestrator=AgentOrchestrator(model_client=self.model), chat_channels=("phone",)), SETTINGS, self.store)
        self.app.link = PhoneLink(self.store, SERVER, self.app.from_phone)
        self.beside = [asyncio.create_task(self.app.link.stay_online()), asyncio.create_task(self.app.watch())]

        async def online():
            return self.app.link.online
        await until(online, 40)

    async def stop_app(self):
        for task in self.beside:
            task.cancel()
        await asyncio.gather(*self.beside, return_exceptions=True)
        await self.app.link.close()

    async def stop(self):
        await self.browser.close()
        await self.playwright.stop()
        await self.stop_app()
        await self.stop_server()
        await self.http.close()

    async def phone(self, user_id="admin", script="", state="Connected", **options):
        context = await self.browser.new_context(viewport={"width": 390, "height": 844}, **options)
        if script:
            await context.add_init_script(script)
        page = await context.new_page()
        page.frames_sent, page.frames_got = [], []

        def listen(socket):
            socket.on("framesent", lambda frame: page.frames_sent.append(frame))
            socket.on("framereceived", lambda frame: page.frames_got.append(frame))
        page.on("websocket", listen)
        await self.enter(page, self.store.pairing_address(SERVER, user_id))
        await expect(page.locator("#state")).to_have_text(state, timeout=40000)
        # The field for the code was just left, and for 0.4 s the page glides down as with a keyboard that closes.
        await expect(page.locator("html.closing")).to_have_count(0)
        return page

    async def enter(self, page, code):
        await page.goto(SERVER)
        await page.fill("#code", code)
        await page.get_by_role("button", name="Connect").click()

    def saved(self, words, user_id="admin", role="bot"):
        from nullion.chat_store import get_chat_store

        return [row for row in get_chat_store().load_messages(self.store.current_chat(user_id)) if row["role"] == role and words in row["text"]]


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def _world(tmp_path_factory):
    with pytest.MonkeyPatch.context() as monkeypatch:
        world = World()
        await world.start(tmp_path_factory.mktemp("phone"), monkeypatch)
        yield world
        await world.stop()


@pytest_asyncio.fixture(loop_scope="module")
async def world(_world):
    yield _world
    _world.model.release.set()                   # So that a failed test doesn't hold back an answer until the next one.
    for context in _world.browser.contexts:      # A phone that a failed test left open would go on knocking.
        await context.close()
    for approval in _world.runtime.store.list_approval_requests():
        if approval.status.value == "pending":
            _world.runtime.deny_approval_request(approval.approval_id, actor="operator")


async def say(page, words):
    await page.fill("#input", words)
    await page.click("#send")


async def new_chat(page):
    """So that no earlier messages load while the test scrolls."""
    await page.get_by_role("button", name="New chat").click()
    await expect(page.locator(".empty")).to_be_visible(timeout=20000)


async def test_formatting_is_shown_and_names_keep_their_signs(world):
    page = await world.phone()
    ANSWERS["plain formats"] = (r"_whole words_ and *these* and **bold** and ***both*** and ~~gone~~ and \_as written\_" "\n\n"
                          r"my_file_name.txt, __init__.py, `_code_`, _see https://example.com/a_b_c_ and [the _late_ show](https://example.com/_x_)" "\n\n"
             "https://example.com/invite/_q_")
    await say(page, "plain formats")
    answer = page.locator(".msg.bot[data-id]").last
    await expect(answer.locator("del")).to_have_text("gone", timeout=20000)
    assert await answer.locator("em").all_text_contents() == ["whole words", "these", "both", "see https://example.com/a_b_c", "late"]
    assert await answer.locator("strong").all_text_contents() == ["bold", "both"]
    assert await answer.locator("code").all_text_contents() == ["_code_"]
    assert await answer.locator("a").evaluate_all("links => links.map(a => a.href)") == [
        "https://example.com/a_b_c", "https://example.com/_x_", "https://example.com/invite/_q_"]
    words = await answer.inner_text()
    assert "_as written_" in words and "my_file_name.txt, __init__.py" in words


async def test_a_quote_is_one_block_without_its_signs(world):
    page = await world.phone()
    ANSWERS["plain quote"] = ("**Antwort**\n\n> Erstens **fett** und [hier](https://a.example/).\n>\n> Zweitens 5 > 3.\n>> Tiefer\n\n"
                              "Dazwischen\n> - eins\n> - zwei\n\n>\n\n`> kein Zitat`\n\n```\n> Code\n```\n\n" + ">" * 20000 + " tief\n\n" + ">\t" * 20000 + "weit\n\nEnde")
    await say(page, "plain quote")
    answer = page.locator(".msg.bot[data-id]").last
    quotes = answer.locator("blockquote")
    await expect(quotes).to_have_count(4, timeout=20000)
    assert await quotes.evaluate_all("all => all.map(quote => [...quote.children].map(part => part.innerText))") == [
        ["Erstens fett und hier.", "Zweitens 5 > 3.\nTiefer"], ["eins\nzwei"], ["tief"], ["weit"]]
    assert await quotes.first.locator("strong, a").all_text_contents() == ["fett", "hier"]
    assert await answer.locator("code").all_text_contents() == ["> kein Zitat", "> Code"]
    edges = await quotes.evaluate_all("""all => all.map(quote => { const box = quote.getBoundingClientRect(), bubble = quote.closest('.msg').getBoundingClientRect();
        return box.left - bubble.left >= 17 && bubble.right - box.right >= 17 && quote.previousElementSibling.getBoundingClientRect().bottom <= box.top - 10; })""")
    assert edges == [True] * 4
    await page.context.close()


CONTACTS = ("Call [(212) 665-0009](tel:+12126650009) or [_write_ us](mailto:front_desk@example.com). "
            "[a](javascript:alert(1)) [b](data:text/html,x) [c](mailto:x@example.com?bcc=y@example.com) [d](sms:+12126650009) "
            "[e](tel:*21*5551234#) [f](mailto:x\"onclick=alert`1`@example.com)")


async def test_a_phone_number_and_a_mail_address_open_their_app_and_nothing_else_does(world):
    page = await world.phone()
    ANSWERS["plain contacts"] = CONTACTS
    await say(page, "plain contacts")
    links = page.locator(".msg.bot[data-id]").last.locator("a")
    await expect(links).to_have_text(["(212) 665-0009", "write us"], timeout=20000)
    assert await links.evaluate_all("links => links.map(a => [a.getAttribute('href'), a.target])") == [
        ["tel:+12126650009", ""], ["mailto:front_desk@example.com", ""]]
    await page.context.close()


async def test_each_entry_of_a_list_stands_apart(world):
    """However the entries are written, and in any language. What belongs to one entry stays together."""
    page = await world.phone()
    forms = {
        "Zwei Hotels:\n\n**Haus Eins**\nAb 119 $.\n\n- **Lage:** Mitte\n- **Preis:** 119 $\n\n[a.example](https://a.example/)\n\n**Haus Zwei**\n\n- **Lage:** Nord\n\n[b.example](https://b.example/)": ["Haus Eins", "Haus Zwei"],
        "### Eins\nText\n\n### Zwei\nText": ["Zwei"],
        "1. **Eins**\n   Text\n2. **Zwei**\n   Text": ["Zwei"],
        "1. **Eins** (nah)\n   - Lage\n2. **Zwei** (fern)\n   - Lage": ["Zwei"],
        "[**Eins**](https://a.example/)\nText\n\n🏨 [**Zwei**](https://b.example/)\nText": ["🏨 Zwei"],
        "- **Lage:** Mitte\n- **Preis:** 119 $": [],
        "**Hinweis:** ein Satz.\n\n**Tipp:** noch ein Satz.": [],
        "1. Eins\n2. Zwei": [],
        "1. **Eins**\n2. **Zwei**": [],
    }
    from nullion.phone_chat import save_phone_message
    for words, names in forms.items():
        message = save_phone_message(world.store, "admin", "bot", words)
        bubble = page.locator(f'.msg.bot[data-id="{message}"]')
        await expect(bubble).to_be_visible(timeout=20000)
        found = await bubble.evaluate("""node => [...node.querySelectorAll('.entry')].map(e => [e.innerText.split('\\n')[0].trim(), e.getBoundingClientRect().top - Math.max(...[...node.querySelectorAll('p, li, h3')]
            .filter(o => o.compareDocumentPosition(e) & 4 && !o.contains(e)).map(o => o.getBoundingClientRect().bottom))])""")
        assert [name for name, _ in found] and len(found) == len(names) if names else not found, (words, found)
        assert all(name in shown and 18 <= gap <= 20 for name, (shown, gap) in zip(names, found)), (words, found)
    await page.context.close()


async def test_follow_up_options_are_small_and_easy_to_tap(world):
    from nullion.phone_chat import save_phone_message
    page = await world.phone()
    words = ["Book it", "Show the menu", "Compare it with the three other places nearby that are open late", "plain [Open](https://example.com/)"]
    save_phone_message(world.store, "admin", "bot", "It is open.\n\n" + "\n".join(f"{i}. {w}" for i, w in enumerate(words, 1)), choices=words)
    rows = page.locator(".choices > li")
    await expect(rows).to_have_count(4, timeout=20000)
    await page.wait_for_function("() => !document.getAnimations().some(a => a.playState === 'running')")       # The answer has arrived in its place.
    boxes = [await rows.nth(i).bounding_box() for i in range(4)]
    await expect(page.locator(".choices")).to_have_attribute("data-time", re.compile(r"\d"))
    assert boxes[0]["y"] == boxes[1]["y"] and boxes[0]["height"] <= 36          # Short ones side by side.
    assert all(box["x"] + box["width"] <= 390 for box in boxes)
    assert boxes[3]["y"] + boxes[3]["height"] - boxes[0]["y"] <= 140
    # They stand below the words above them, on the same line at the left, and their edge can be seen.
    look = await page.evaluate("""() => { const list = document.querySelector('.choices'), row = list.firstElementChild, above = list.previousElementSibling.getBoundingClientRect();
        return [list.getBoundingClientRect().top - above.bottom, row.getBoundingClientRect().left - above.left, getComputedStyle(row).borderTopColor, getComputedStyle(row.closest('.msg')).backgroundColor]; }""")
    assert 10 <= look[0] <= 12 and abs(look[1]) < 1

    def light(color):
        parts = [int(part) / 255 for part in re.findall(r"\d+", color)[:3]]
        return sum(share * (part / 12.92 if part <= .04 else ((part + .055) / 1.055) ** 2.4) for share, part in zip((.2126, .7152, .0722), parts))
    low, high = sorted(map(light, look[2:]))
    assert (high + .05) / (low + .05) >= 3
    # A tap beside the number, even just outside, still counts. A link in an option stays a link.
    hit = "([x, y]) => { const n = document.elementFromPoint(x, y); return n.closest('a') ? 'link' : n.textContent; }"
    for i, box in enumerate(boxes[:3]):
        assert await page.evaluate(hit, [box["x"] + box["width"] - 6, box["y"] + box["height"] + 2]) == str(i + 1)
    link = await rows.nth(3).locator("a").bounding_box()
    assert await page.evaluate(hit, [link["x"] + 5, link["y"] + 5]) == "link"
    await page.mouse.click(boxes[1]["x"] + boxes[1]["width"] - 8, boxes[1]["y"] + 17)
    await expect(page.locator(".msg.user").last).to_contain_text("2", timeout=20000)
    await expect(page.locator(".choices")).to_have_count(0)
    await expect(page.locator(".msg.bot", has_text="It is open.").locator("li[data-time]")).to_have_count(1)         # An ordinary list again.
    await page.context.close()


async def test_what_nullion_is_doing_looks_smaller_than_an_answer(world):
    page = await world.phone()
    await new_chat(page)
    await say(page, "plain hello")
    await expect(page.locator(".msg.bot[data-id] strong")).to_have_text("plain hello", timeout=20000)
    world.model.release.clear()
    await say(page, "slow swan")
    await expect(page.locator(".msg.working .now")).to_be_visible(timeout=20000)
    look = "node => { const s = getComputedStyle(node); return [parseFloat(s.fontSize), s.backgroundColor]; }"
    size, _ = await page.locator(".msg.working .now").evaluate(look)
    _, behind = await page.locator(".msg.working").evaluate(look)
    answer, _ = await page.locator(".msg.bot[data-id] strong").evaluate(look)
    assert 12 <= size < .9 * answer and behind == "rgba(0, 0, 0, 0)"
    world.model.release.set()
    await expect(page.locator(".msg.bot[data-id] strong", has_text="slow swan")).to_have_count(1, timeout=20000)


MOVES = "() => [...document.querySelectorAll('#messages .msg')].flatMap(node => node.getAnimations()).length"


async def test_messages_come_in_softly_and_stand_still_afterwards(world):
    page = await world.phone()
    await new_chat(page)
    await page.evaluate("""() => { window.moved = new Set(); const real = Element.prototype.animate;
        Element.prototype.animate = function (...how) { window.moved.add(this.className.includes('user') ? 'user' : 'answer'); return real.apply(this, how); }; }""")
    await say(page, "plain hello")
    await expect(page.locator(".msg.bot[data-id] strong")).to_have_text("plain hello", timeout=20000)
    assert set(await page.evaluate("[...moved]")) == {"user", "answer"}
    await asyncio.sleep(0.5)
    assert await page.evaluate(MOVES) == 0
    assert await page.evaluate("(() => { const m = document.querySelector('#messages'); return m.scrollHeight - m.scrollTop - m.clientHeight < 2; })()")


async def test_the_end_of_the_chat_stays_the_end_after_long_answers(world):
    """While a long answer glided up, its place counted as length of the chat, and the button to the newest message stayed."""
    page = await world.phone()
    await new_chat(page)
    where = "(() => { const m = document.querySelector('#messages'); return m.scrollHeight - m.scrollTop - m.clientHeight; })()"
    for number, lines in enumerate((14, 20, 9, 14)):
        ANSWERS[f"plain long {number}"] = "\n\n".join(f"Line {line} of answer {number}" for line in range(lines))
        await say(page, f"plain long {number}")
        await expect(page.get_by_text(f"Line {lines - 1} of answer {number}", exact=True)).to_have_count(1, timeout=20000)
        for _ in range(6):
            await expect(page.locator("#jump")).to_be_hidden(timeout=1)
            await asyncio.sleep(0.1)
        assert await page.evaluate(where) < 2
    # A picture that loads later still keeps the end in view.
    await page.evaluate("document.querySelector('#messages').lastElementChild.style.paddingBottom = '300px'")
    await page.set_viewport_size({"width": 390, "height": 700})
    await asyncio.sleep(0.3)
    assert await page.evaluate(where) < 2
    await expect(page.locator("#jump")).to_be_hidden()


async def test_nothing_moves_for_who_asked_for_less_motion(world):
    page = await world.phone(reduced_motion="reduce")
    await new_chat(page)
    await page.evaluate("""() => { window.moved = 0; const real = Element.prototype.animate;
        Element.prototype.animate = function (...how) { window.moved++; return real.apply(this, how); }; }""")
    await say(page, "plain hello")
    await expect(page.locator(".msg.bot[data-id] strong")).to_have_text("plain hello", timeout=20000)
    assert await page.evaluate("moved") == 0


async def test_pages_and_sheets_follow_the_finger_and_leave(world):
    page = await world.phone(has_touch=True)
    fingers = Fingers(page, await page.context.new_cdp_session(page))
    settings = page.locator("#settings")
    await page.click("#open-settings")
    await expect(settings).to_be_visible()
    await asyncio.sleep(0.4)
    await fingers.send("touchStart", (60, 400))                      # Not far enough, and it rests before it lets go.
    for x in range(65, 115, 5):
        await fingers.send("touchMove", (x, 402))
    await asyncio.sleep(0.3)
    assert (await settings.bounding_box())["x"] > 30
    await fingers.send("touchEnd")
    await asyncio.sleep(0.5)
    await expect(settings).to_be_visible()
    assert (await settings.bounding_box())["x"] == 0
    await fingers.go([(100, 600)], [(115, 300)])                   # That is scrolling.
    await asyncio.sleep(0.5)
    assert (await settings.bounding_box())["x"] == 0
    await fingers.go([(40, 400)], [(330, 410)])
    await expect(settings).to_be_hidden()
    await page.click("#open-settings")                               # It opens again where it belongs.
    await asyncio.sleep(0.5)
    assert (await settings.bounding_box())["x"] == 0
    await page.locator("#settings [data-close]").click()
    await expect(settings).to_be_hidden()
    await page.click("#attach")
    sheet = page.locator("#sheet .sheet")
    await expect(sheet).to_be_visible()
    await asyncio.sleep(0.4)
    box = await sheet.bounding_box()
    await fingers.go([(195, box["y"] + 12)], [(195, box["y"] + box["height"] - 10)])
    await expect(sheet).to_be_hidden()


async def test_chat_goes_only_through_the_direct_connection(world):
    page = await world.phone()
    await say(page, "plain hello")
    await expect(page.locator(".msg.bot strong").last).to_have_text("plain hello")
    await expect(page.locator(".msg.user.waiting")).to_have_count(0)
    # What the meeting server got: who the phone is and one sealed text, no address, no message.
    assert page.frames_sent
    for frame in page.frames_sent:
        assert set(json.loads(frame)["envelope"]) == {"kind", "phone", "sealed"}
        assert "hello" not in frame and "candidate" not in frame
    await say(page, "long")
    await expect(page.locator(".msg.bot").last).to_contain_text(re.compile(r"Zürich 𝄞 end$"))
    await page.context.close()


async def test_text_is_shown_as_text_and_pictures_as_pictures(world):
    from PIL import Image

    from nullion.artifacts import artifact_root_for_principal
    from nullion.phone_chat import send_phone_platform_delivery

    page = await world.phone()
    await say(page, "tricky")
    await expect(page.locator(".msg.bot").last).to_contain_text("<img src=x")
    assert await page.locator(".msg.bot").last.locator("a").count() == 1
    assert await page.title() == "Nullion"
    root = artifact_root_for_principal("telegram_chat")
    root.mkdir(parents=True, exist_ok=True)
    Image.new("RGB", (3, 1)).save(root / "dot.png")
    assert await send_phone_platform_delivery(
        user_id="admin", text="Your picture", principal_id="telegram_chat", exact_artifact_paths=(str(root / "dot.png"),))
    await expect(page.locator(".msg img")).to_have_js_property("naturalWidth", 3)
    await page.context.close()


async def test_the_end_of_the_chat_is_there_before_the_connection_and_goes_with_the_phone(world):
    page = await world.phone()
    kept = """() => new Promise(done => { const open = indexedDB.open('nullion-phone', 1); open.onsuccess = () => {
        const ask = open.result.transaction('kept').objectStore('kept').get('recent'); ask.onsuccess = () => { open.result.close(); done(ask.result || null); }; }; })"""
    for number in range(17):
        await say(page, f"plain number {number}")
        await expect(page.locator(".msg.bot strong", has_text=re.compile(f"number {number}$"))).to_have_count(1, timeout=20000)

    async def complete():
        copy = await page.evaluate(kept)
        return copy and "number 16" in copy["messages"][-1]["text"] and copy
    await until(complete)
    assert len((await complete())["messages"]) == 30
    await world.stop_app()
    await page.reload()
    await expect(page.locator(".msg.bot strong", has_text="number 16")).to_be_visible(timeout=3000)
    assert await page.locator(".msg[data-id]").count() == 30 and await page.locator(".approval").count() == 0
    await say(page, "plain written early")
    await world.start_app()
    await expect(page.locator(".msg.bot strong", has_text="written early")).to_have_count(1, timeout=40000)
    await world.stop_app()
    await page.reload()
    await expect(page.locator(".msg.bot strong", has_text="written early")).to_be_visible(timeout=3000)
    place = await page.evaluate("""() => { const list = document.querySelector('#messages'); list.scrollTop = 300;
        window.read = [...list.querySelectorAll('.msg')].find(node => node.getBoundingClientRect().top > 200); return read.getBoundingClientRect().top; }""")
    await world.start_app()
    await expect(page.locator("#state")).to_have_text("Connected", timeout=40000)
    await expect(page.locator(".msg.bot strong", has_text=re.compile("number 0$"))).to_have_count(1, timeout=20000)      # Only the computer has it.
    assert abs(await page.evaluate("document.querySelector(`[data-id='${read.dataset.id}']`).getBoundingClientRect().top") - place) < 2
    for words in ("number 0", "number 16"):           # The computer's list took its place, and nothing is there twice.
        await expect(page.locator(".msg.bot strong", has_text=re.compile(f"{words}$"))).to_have_count(1)
    phone = world.store.phones()[-1]
    world.store.remove(phone.phone)
    await expect(page.locator("#pair")).to_be_visible(timeout=20000)
    assert await page.evaluate(kept) is None
    await page.context.close()


async def test_nullion_notices_a_changed_page_or_weaker_protection(world, monkeypatch):
    from nullion import phone_own_server

    assert await asyncio.to_thread(phone_own_server.page_is_unchanged, SERVER) is True
    policies = phone_own_server._policies()
    assert set(policies) == {"/", "/frame"}
    monkeypatch.setattr(phone_own_server, "_policies", lambda: policies | {"/frame": policies["/"]})
    assert await asyncio.to_thread(phone_own_server.page_is_unchanged, SERVER) is False
    monkeypatch.setattr(phone_own_server, "_policies", lambda: policies | {
        "/": policies["/"] | {"Permissions-Policy": "camera=(), microphone=(), geolocation=()"}})
    assert await asyncio.to_thread(phone_own_server.page_is_unchanged, SERVER) is False


HOSTILE = """<html><head><title>Report</title><style>h1 { color: rgb(1, 2, 3); }</style>
<meta http-equiv="refresh" content="0;url=SITE/stolen-refresh"></head><body><h1 onclick="top.hit=1">Weekly report</h1>
<script>parent.postMessage('hit', '*'); top.document.title = 'hit'; fetch('SITE/stolen-fetch')</script>
<img src="SITE/stolen-image" onerror="top.document.title='hit'"><iframe src="SITE/stolen-frame"></iframe><link rel="stylesheet" href="SITE/stolen-style">
<form action="SITE/stolen-form"><button id="send">Send</button></form><a id="out" href="https://example.com/">More</a>
<svg onload="top.document.title='hit'"><a id="drawn"><text y="20">Drawn</text><set attributeName="href" to="/#code"/></a></svg>
<link rel="preconnect" href="SITE"><link rel="dns-prefetch" href="SITE"><template shadowrootmode="open"><a href="/#code">Hidden</a></template>
<a id="own" href="/#code" rel="opener">Own</a><a id="self" href="/" target="_self">Self</a><b @x:href="https://example.com/">x</b><a @x:href="https://example.com/">x</a><a id="space" href="\u00a0https://../../#code">Space</a><a id="bad" href="javascript:top.document.title='hit'">Bad</a>
<math><mtext><table><mglyph><style><!--</style><img title="--&gt;&lt;link rel=preconnect href=SITE&gt;"></body></html>"""


async def test_files_open_in_the_app_and_an_html_file_can_do_nothing(world):
    from PIL import Image, ImageDraw
    from nullion.artifacts import artifact_root_for_principal
    from nullion.phone_chat import send_phone_platform_delivery

    root = artifact_root_for_principal("telegram_chat")
    root.mkdir(parents=True, exist_ok=True)
    pages = [Image.new("RGB", (600, 850), color) for color in ("red", "green", "blue")]
    ImageDraw.Draw(pages[0]).text((50, 50), "One")
    pages[0].save(root / "trip.pdf", save_all=True, append_images=pages[1:])
    reached = []                         # A place of its own that notices every connection, also one that gets no answer.
    outside = await asyncio.start_server(lambda reader, writer: (reached.append(1), writer.close()), "127.0.0.1", 0)
    (root / "report.html").write_text(HOSTILE.replace("SITE", f"http://127.0.0.1:{outside.sockets[0].getsockname()[1]}"))
    (root / "list.csv").write_text('Item,Note\n"Shoes, brown","Size ""9"""\n<b>Hat</b>,\n')
    (root / "data.zip").write_bytes(b"PK\x05\x06" + bytes(18))
    page = await world.phone()
    assert await send_phone_platform_delivery(user_id="admin", text="Your files", principal_id="telegram_chat", exact_artifact_paths=tuple(
        str(root / name) for name in ("trip.pdf", "report.html", "list.csv", "data.zip")))

    async def open_file(name):
        await page.locator(".msg.bot .file", has_text=name).last.click(timeout=20000)
        await expect(page.locator("#viewer-title")).to_have_text(name)

    async def close():
        await page.get_by_role("button", name="Close the file").click()
        await expect(page.locator("#viewer")).to_be_hidden()
        assert await page.locator("#viewed").evaluate("node => node.childElementCount") == 0

    await open_file("trip.pdf")
    await expect(page.locator("#viewer-about")).to_have_text("3 pages", timeout=20000)
    await page.locator("#viewed").evaluate("node => node.scrollTo(0, node.scrollHeight)")
    await expect(page.locator(".papers img")).to_have_count(3, timeout=20000)      # All of them, not only the first.
    colors = await page.locator(".papers img").evaluate_all("""images => images.map(image => { const canvas = document.createElement('canvas');
        canvas.width = canvas.height = 1; const draw = canvas.getContext('2d'); draw.drawImage(image, -image.naturalWidth / 2, -image.naturalHeight / 2);
        return [...draw.getImageData(0, 0, 1, 1).data].slice(0, 3).map(part => part > 100 ? 1 : 0).join(''); })""")
    assert colors == ["100", "010", "001"]
    await close()

    await open_file("report.html")
    report = page.frame_locator("#viewed iframe").frame_locator("iframe")
    await expect(report.locator("h1")).to_have_text("Weekly report", timeout=20000)
    assert await report.locator("h1").evaluate("node => getComputedStyle(node).color") == "rgb(1, 2, 3)"      # It keeps its look.
    outer = await page.locator("#viewed iframe").element_handle()
    outer = await outer.content_frame()
    assert await outer.evaluate("self.origin") == "null"
    assert await outer.evaluate("(() => { try { return String(parent.document.title); } catch { return 'closed'; } })()") == "closed"
    assert await outer.evaluate("fetch('/').then(() => 'open', () => 'closed')") == "closed"
    assert await outer.evaluate("(() => { try { return String(localStorage.length); } catch { return 'closed'; } })()") == "closed"
    await report.locator("h1").click()
    await report.locator("#send").click()
    await report.locator("#bad").click()
    await report.locator("#own").click()
    await report.locator("#self").click()
    await report.locator("#space").click()
    await report.locator("#drawn").click()
    assert await report.locator("a[href]").count() == 1 and await report.locator("link, template, set, base").count() == 0
    await asyncio.sleep(1)
    assert not reached
    assert await page.title() == "Nullion" and await page.evaluate("window.hit") is None
    assert page.url.rstrip("/") == SERVER
    await expect(report.locator("h1")).to_have_text("Weekly report")
    await page.context.route("https://example.com/**", lambda route: route.fulfill(body="Out"))
    async with page.context.expect_page() as opened:
        await report.locator("#out").click()
    out = await opened.value
    assert out.url == "https://example.com/" and len(page.context.pages) == 2
    assert await out.evaluate("window.opener") is None
    await out.close()
    await close()
    outside.close()

    await open_file("list.csv")
    await expect(page.locator("#viewed td")).to_have_text(["Shoes, brown", 'Size "9"', "<b>Hat</b>", ""], timeout=20000)
    await close()
    await open_file("data.zip")
    await expect(page.get_by_role("button", name="Open or save")).to_be_visible(timeout=20000)
    await close()
    await page.context.close()


class Fingers:
    """Real touches of one or two fingers, as the browser gets them from a screen."""

    def __init__(self, page, session):
        self.page, self.session = page, session

    async def send(self, kind, *points):
        await self.session.send("Input.dispatchTouchEvent", {"type": kind, "touchPoints": [
            {"x": x, "y": y, "id": number} for number, (x, y) in enumerate(points)]})

    async def go(self, start, end, steps=8):
        await self.send("touchStart", start[0])
        if len(start) > 1:
            await self.send("touchStart", *start)
        for step in range(1, steps + 1):
            await self.send("touchMove", *((a + (c - a) * step / steps, b + (d - b) * step / steps) for (a, b), (c, d) in zip(start, end)))
        await self.send("touchEnd")

    async def both(self, kind, left=0, right=0):
        """Two fingers in the very same event. An iPhone can do that, this browser's own touches come one by one."""
        await self.page.evaluate("""([kind, ...across]) => { const target = document.querySelector('#viewed');
            const fingers = across.filter(Boolean).map((x, i) => new Touch({identifier: i, target, clientX: x, clientY: 422}));
            target.dispatchEvent(new TouchEvent(kind, {touches: fingers, targetTouches: fingers, changedTouches: fingers, bubbles: true, cancelable: true})); }""", [kind, left, right])

    async def tap(self, x, y, times=1):
        for _ in range(times):
            await self.send("touchStart", (x, y))
            await self.send("touchEnd")


async def test_fingers_enlarge_only_the_picture_or_the_pages(world):
    from PIL import Image

    from nullion.artifacts import artifact_root_for_principal
    from nullion.phone_chat import send_phone_platform_delivery

    root = artifact_root_for_principal("telegram_chat")
    root.mkdir(parents=True, exist_ok=True)
    Image.new("RGB", (900, 600), "green").save(root / "meadow.png")
    Image.new("RGB", (200, 2400), "blue").save(root / "tower.png")
    pages = [Image.new("RGB", (600, 850), color) for color in ("red", "green")]
    pages[0].save(root / "guide.pdf", save_all=True, append_images=pages[1:])
    (root / "notes.txt").write_text("\n".join(f"Line {n} of the notes" for n in range(200)))
    (root / "page.html").write_text("<!doctype html><html lang='en'><head><meta charset='utf-8'><title>Report</title></head><body><h1>Report</h1>"
                                    + "<p>Three things went well this week, and one is still open.</p>" * 12 + "</body></html>")
    page = await world.phone(has_touch=True, is_mobile=True)
    names = ("meadow.png", "tower.png", "guide.pdf", "notes.txt", "page.html")
    for name, words in zip(names, ("The meadow", "The tower", "The guide", "The notes", "The page")):
        assert await send_phone_platform_delivery(user_id="admin", text=words, principal_id="telegram_chat", exact_artifact_paths=(str(root / name),)), name
    fingers = Fingers(page, await page.context.new_cdp_session(page))
    viewer, shown = page.locator("#viewer"), page.locator("#viewed > img")
    # The bars, the chat and the field: nothing of it may change its size or place.
    around = """[...document.querySelectorAll('#chat, #chat > header, #messages, #composer')].map(node => { const r = node.getBoundingClientRect();
        return [r.x, r.y, r.width, r.height].map(Math.round).join(); }).join(' ') + ' ' + visualViewport.scale"""
    place = "node => { const r = node.getBoundingClientRect(); return [r.x, r.y, r.width, r.height]; }"

    async def large(value):
        async def check():
            return abs((await shown.evaluate(place))[2] / 390 - value) < 0.02
        await until(check, 3)
        await shown.evaluate("node => Promise.all(node.getAnimations().map(glide => glide.finished))")

    async def open_picture(name):
        small = page.locator(f".msg img[alt='{name}']").last
        await small.scroll_into_view_if_needed()
        await small.tap()
        await expect(viewer).to_have_class("page photo")
        await expect(shown).to_be_visible()
        await asyncio.sleep(0.4)
        return small

    await expect(page.locator(".msg.bot", has_text="The page").last).to_be_visible(timeout=20000)
    for name in names[:2]:                # They load when they come into view.
        await page.locator(".msg.bot", has_text=f"The {name[:-4]}").last.scroll_into_view_if_needed()
        await expect(page.locator(f".msg img[alt='{name}']").last).to_be_visible(timeout=20000)
        await asyncio.sleep(0.3)
    before = await page.evaluate(around)
    in_chat = await page.locator(".msg img[alt='tower.png']").last.evaluate(place)
    assert in_chat[3] <= 844 * 0.45 + 1 and abs(in_chat[2] / in_chat[3] - 200 / 2400) < 0.01          # Whole, and not too tall.

    await open_picture("meadow.png")
    assert (await viewer.evaluate(place)) == [0, 0, 390, 844]
    await large(1)
    # Both fingers at once, and nothing in the view was touched before.
    await fingers.both("touchstart", 165, 225)
    await fingers.both("touchmove", 135, 255)
    await fingers.both("touchend")
    await large(2)
    await fingers.go([(135, 422), (255, 422)], [(165, 422), (225, 422)])
    await large(1)
    # Three times as large, and what was between them stays there.
    await fingers.go([(165, 422), (225, 422)], [(105, 422), (285, 422)])
    await large(3)
    x, y, width, height = await shown.evaluate(place)
    assert abs(x + width / 2 - 195) < 3 and abs(y + height / 2 - 422) < 3
    assert await page.evaluate(around) == before
    # One finger moves it, and only as far as there is something to see.
    await fingers.go([(100, 422)], [(180, 422)])
    assert abs((await shown.evaluate(place))[0] - x - 80) < 12
    for _ in range(5):
        await fingers.go([(40, 422)], [(380, 422)])
    assert abs((await shown.evaluate(place))[0]) < 2
    # Smaller than the screen isn't possible, and a pull down doesn't close it as long as it is large.
    await fingers.go([(195, 200)], [(195, 700)])
    await expect(viewer).to_be_visible()
    await fingers.go([(45, 422), (345, 422)], [(185, 422), (205, 422)])
    await large(1)
    assert [round(part) for part in await shown.evaluate(place)] == [0, 0, 390, 844]
    # A double tap both ways, and one tap for the buttons.
    await fingers.tap(195, 422, times=2)
    await large(3.25)                     # As high as the screen.
    await fingers.tap(195, 422, times=2)
    await large(1)
    await asyncio.sleep(0.4)
    await fingers.tap(195, 422)
    await expect(viewer).to_have_class("page photo bare")
    await asyncio.sleep(0.4)
    await fingers.tap(195, 422)
    await expect(viewer).to_have_class("page photo")
    # Turned with the picture large: it fits again.
    await asyncio.sleep(0.4)
    await fingers.tap(195, 422, times=2)
    await asyncio.sleep(0.4)
    await page.set_viewport_size({"width": 844, "height": 390})

    async def fits():
        return [round(part) for part in await shown.evaluate(place)] == [0, 0, 844, 390]
    await until(fits, 3)
    await page.set_viewport_size({"width": 390, "height": 844})
    await large(1)
    # Pulled a little it comes back, pulled further it closes. Then everything is as before.
    await fingers.go([(195, 300)], [(195, 350)])
    await asyncio.sleep(0.4)
    await expect(viewer).to_be_visible()
    assert [round(part) for part in await shown.evaluate(place)] == [0, 0, 390, 844]
    await fingers.go([(195, 300)], [(195, 560)])
    await expect(viewer).to_be_hidden()
    assert await page.evaluate(around) == before
    assert await page.locator(".msg img[alt='meadow.png']").last.evaluate("node => node.style.visibility") == ""
    # It comes while two fingers are already on it. They go on from there, and nothing gets stuck.
    await page.evaluate("""() => { const proto = HTMLImageElement.prototype, before = Object.getOwnPropertyDescriptor(HTMLElement.prototype, 'onload');
        Object.defineProperty(proto, 'onload', {configurable: true, set(done) { delete proto.onload; before.set.call(this, () => setTimeout(done, 700)); }}); }""")
    await page.locator(".msg img[alt='meadow.png']").last.tap()
    await fingers.both("touchstart", 165, 225)
    await asyncio.sleep(1)
    await fingers.both("touchmove", 125, 265)
    await fingers.both("touchmove", 55, 335)
    await fingers.both("touchend")
    await large(2)
    await fingers.tap(195, 422, times=2)
    await large(1)
    await page.get_by_role("button", name="Close the file").tap()
    await expect(viewer).to_be_hidden()
    # Closed while it is large.
    await open_picture("tower.png")
    await fingers.go([(165, 422), (225, 422)], [(105, 422), (285, 422)])
    await page.get_by_role("button", name="Close the file").tap()
    await expect(viewer).to_be_hidden()
    assert await page.evaluate(around) == before
    # In the chat two fingers change nothing.
    await fingers.go([(165, 422), (225, 422)], [(105, 422), (285, 422)])
    assert await page.evaluate(around) == before

    # Pages of a PDF and text: only they get larger, and they scroll.
    async def open_file(name):
        await page.locator(".msg.bot .file", has_text=name).last.tap()
        await expect(page.locator("#viewer-title")).to_have_text(name)
    await open_file("guide.pdf")
    await expect(page.locator(".papers img").first).to_be_visible(timeout=20000)
    await asyncio.sleep(0.4)
    await fingers.go([(165, 422), (225, 422)], [(135, 422), (255, 422)])
    assert abs(await page.locator(".papers").evaluate("node => node.offsetWidth") - 780) < 12
    assert await page.locator("#viewed").evaluate("node => node.scrollLeft") > 150
    await fingers.tap(195, 422, times=2)
    assert await page.locator(".papers").evaluate("node => node.offsetWidth") == 390
    await page.locator("#viewed").evaluate("node => node.scrollTo(0, 0)")
    await fingers.go([(195, 300)], [(195, 560)])
    await expect(viewer).to_be_hidden()
    await open_file("notes.txt")
    text = page.locator("#viewed pre")
    await expect(text).to_be_visible(timeout=20000)
    await asyncio.sleep(0.4)
    line = await text.evaluate("node => node.getBoundingClientRect().height")
    await fingers.go([(165, 422), (225, 422)], [(135, 422), (255, 422)])
    assert await text.evaluate("node => node.getBoundingClientRect().height") > line * 1.8
    await fingers.tap(195, 422, times=2)
    # Scrolled down, a finger scrolls. Only at the beginning, or on the bar, a pull closes it.
    await page.locator("#viewed").evaluate("node => node.scrollTo(0, 900)")
    await fingers.go([(195, 300)], [(195, 560)])
    await expect(viewer).to_be_visible()
    assert await page.locator("#viewed").evaluate("node => node.scrollTop") < 900
    await fingers.go([(195, 25)], [(195, 300)])
    await expect(viewer).to_be_hidden()
    # A web page gets larger from outside, by a button.
    await open_file("page.html")
    heading = page.frame_locator("#viewed iframe").frame_locator("iframe").locator("h1")
    await expect(heading).to_be_visible(timeout=20000)
    await asyncio.sleep(0.4)
    was = (await heading.bounding_box())["height"]
    await page.get_by_role("button", name="Larger or normal size").tap()
    assert abs((await heading.bounding_box())["height"] / was - 1.5) < 0.05
    assert [round(part) for part in (await page.locator("#viewed iframe").evaluate(place))[2:]] == await page.locator("#viewed").evaluate("node => [node.clientWidth, node.clientHeight]")
    await page.get_by_role("button", name="Close the file").tap()
    await expect(viewer).to_be_hidden()
    assert await page.evaluate(around) == before
    await page.context.close()


async def test_the_running_message_stays_until_the_answer_takes_its_place(world):
    page = await world.phone()
    world.model.release.clear()
    await say(page, "slow swan")
    await expect(page.locator(".msg.working")).to_be_visible(timeout=20000)
    # In every frame something has to stand below the question. Counted are the frames without anything.
    await page.evaluate("""() => { window.empty = 0; const list = document.querySelector('#messages'), mine = [...list.querySelectorAll('.msg.user')].at(-1);
        (function look() { if (!mine.isConnected || !mine.nextElementSibling?.matches('.msg.bot') || !mine.nextElementSibling.textContent) window.empty++; requestAnimationFrame(look); })(); }""")
    turn = await page.locator(".msg.working").get_attribute("data-turn")
    await world.app.show("admin", {"t": "draft", "turn": turn, "text": "A slow"})
    await expect(page.locator(".msg.draft")).to_have_text("A slow")
    await world.app.show("admin", {"t": "draft", "turn": turn, "text": ""})        # As at the end of every answer.
    await asyncio.sleep(0.5)
    assert await page.evaluate("empty") == 0
    world.model.release.set()
    await expect(page.locator(".msg.bot[data-id] strong", has_text="slow swan")).to_have_count(1, timeout=20000)
    await asyncio.sleep(3.5)
    assert await page.evaluate("empty") == 0
    await expect(page.locator(".msg.bot[data-id] strong", has_text="slow swan")).to_have_count(1)
    await expect(page.locator(".working, .draft, .ending")).to_have_count(0)
    # Work that ends without an answer goes by itself.
    await world.app.show("admin", {"t": "status", "turn": "phone:nothing", "text": "Reading"})
    await expect(page.locator(".msg.working")).to_be_visible()
    await world.app.show("admin", {"t": "status", "turn": "phone:nothing", "text": ""})
    await expect(page.locator(".working")).to_have_count(0, timeout=5000)
    await page.context.close()


async def test_the_beginning_of_an_answer_never_disappears_before_the_answer(world):
    """Nullion can take a beginning back and write another answer. Until that is there, the beginning stays."""
    page = await world.phone()
    world.model.release.clear()
    await say(page, "slow heron")
    await expect(page.locator(".msg.working")).to_be_visible(timeout=20000)
    turn = await page.locator(".msg.working").get_attribute("data-turn")
    await page.evaluate("""() => { window.gone = 0; window.begun = false; (function look() { const words = document.querySelector('#messages').textContent;
        begun ||= words.includes('A first beginning'); if (begun && !words.includes('A first beginning') && ![...document.querySelectorAll('.msg.bot[data-id] strong')].some(node => node.textContent.includes('slow heron'))) gone++;
        requestAnimationFrame(look); })(); }""")
    await world.app.show("admin", {"t": "draft", "turn": turn, "text": "A first beginning"})
    await expect(page.locator(".msg.draft")).to_have_text("A first beginning")
    await world.app.show("admin", {"t": "draft", "turn": turn, "text": ""})
    await world.app.show("admin", {"t": "status", "turn": turn, "text": "Reading more"})
    await expect(page.locator(".msg.draft .now")).to_have_text("Reading more")
    await asyncio.sleep(5)                                                         # The page has asked the computer meanwhile.
    await expect(page.locator(".msg.draft")).to_contain_text("A first beginning")
    await expect(page.locator(".msg.working")).to_have_count(0)
    world.model.release.set()
    await expect(page.locator(".msg.bot[data-id] strong", has_text="slow heron")).to_have_count(1, timeout=20000)
    await expect(page.locator(".msg.draft, .msg .now")).to_have_count(0)
    assert await page.evaluate("gone") == 0
    # Work that ends without an answer takes its beginning with it.
    await world.app.show("admin", {"t": "draft", "turn": "phone:nothing", "text": "Only begun"})
    await expect(page.locator(".msg.draft")).to_be_visible()
    await world.app.show("admin", {"t": "draft", "turn": "phone:nothing", "text": ""})
    await expect(page.locator(".msg.draft")).to_have_count(0, timeout=8000)
    await page.context.close()


async def test_the_keyboard_goes_when_a_finger_scrolls_the_chat(world):
    page = await world.phone(has_touch=True, is_mobile=True)
    for number in range(6):
        await say(page, f"plain scroll {number}\n\nmore\n\nmore")
        await expect(page.locator(".msg.bot[data-id]").last).to_contain_text(f"scroll {number}", timeout=20000)
    field, fingers = page.locator("#input"), Fingers(page, await page.context.new_cdp_session(page))
    await field.fill("Not sent yet")
    await field.focus()
    await page.evaluate("document.querySelector('#messages').scrollTop -= 200")         # The page by itself.
    await page.wait_for_timeout(300)
    await expect(field).to_be_focused()
    await fingers.go([(200, 400)], [(120, 404)])                                      # Sideways, as for a reply.
    await expect(field).to_be_focused()
    await fingers.go([(200, 300)], [(200, 420)])
    await expect(field).not_to_be_focused()
    await expect(field).to_have_value("Not sent yet")
    await page.context.close()


async def test_small_files_come_by_themselves_and_large_ones_after_a_tap(world, tmp_path):
    from nullion.phone_chat import save_phone_message

    page = await world.phone()
    await new_chat(page)
    await say(page, "plain files")
    await expect(page.locator(".msg.bot[data-id]")).to_have_count(1, timeout=20000)
    kept = []
    for name, size in (("small.txt", 3_900_000), ("large.txt", 4_100_000)):
        (tmp_path / name).write_bytes(b"a" * size)
        kept.append(world.store.keep_file("admin", tmp_path / name))
    asked, send = [], world.app._send_file

    async def went(files):
        return asked == [file["id"] for file in files]

    async def counted(phone, user_id, file):
        asked.append(file)
        await send(phone, user_id, file)
    world.app._send_file = counted
    try:
        save_phone_message(world.store, "admin", "bot", "Two files", files=kept)
        await expect(page.locator(".msg.bot .file")).to_have_count(2, timeout=20000)
        await until(lambda: went(kept[:1]))
        await asyncio.sleep(1.5)
        assert asked == [kept[0]["id"]]
        await page.locator(".file", has_text="large.txt").click()
        await until(lambda: went(kept))
    finally:
        world.app._send_file = send
        await page.context.close()


async def test_a_closed_app_gets_its_answer_later_and_only_once(world):
    page = await world.phone()
    world.model.release.clear()
    await say(page, "slow question")
    await expect(page.locator(".msg.working")).to_be_visible()
    context = page.context
    await page.close()
    world.model.release.set()

    async def saved():
        return world.saved("slow question")
    await until(saved)
    page = await context.new_page()
    await page.goto(SERVER)
    await expect(page.locator(".msg.bot strong", has_text="slow question")).to_have_count(1, timeout=20000)
    assert len(world.saved("slow question")) == 1
    await context.close()


async def test_a_message_written_without_a_connection_arrives_once(world):
    page = await world.phone()
    await world.stop_app()
    await say(page, "plain written offline")
    await expect(page.locator(".msg.user.waiting")).to_have_count(1)
    await page.reload()                  # Also after the app was closed.
    await world.start_app()
    await expect(page.locator(".msg.bot strong", has_text="written offline")).to_have_count(1, timeout=40000)
    await expect(page.locator(".msg.user.waiting")).to_have_count(0)
    assert len(world.saved("written offline", role="user")) == 1 and world.model.asked.count("plain written offline") == 1
    await page.context.close()


async def test_a_card_is_answered_once(world):
    from nullion.approvals import create_approval_request

    approval = create_approval_request(requested_by="telegram_chat", action="use_tool", resource="terminal_exec", request_kind="tool")
    world.runtime.store.add_approval_request(approval)
    world.runtime.checkpoint()
    page = await world.phone()
    await page.get_by_role("button", name="1 older request is waiting. Show it").click(timeout=20000)
    await expect(page.get_by_role("button", name="2. Deny")).to_be_visible()
    await page.reload()                  # The open question is still there.
    await page.get_by_role("button", name="1 older request is waiting. Show it").click(timeout=20000)
    await page.get_by_role("button", name="2. Deny").click(timeout=20000)
    await expect(page.locator("[data-approval]")).to_have_count(0, timeout=20000)
    assert world.runtime.store.get_approval_request(approval.approval_id).status.value == "denied"
    await page.context.close()


async def test_many_old_cards_do_not_push_the_chat_away(world):
    from nullion.approvals import create_approval_request

    asked = [create_approval_request(requested_by="telegram_chat", action="use_tool", resource="terminal_exec", request_kind="tool")
             for _ in range(5)]
    for approval in asked:
        world.runtime.store.add_approval_request(approval)
    world.runtime.checkpoint()
    page = await world.phone()
    cards = page.locator("[data-approval]")
    older = page.get_by_role("button", name="5 older requests are waiting. Show them")
    await expect(older).to_be_visible(timeout=20000)
    await say(page, "plain with many cards")
    await expect(page.locator(".msg.bot strong", has_text="with many cards")).to_have_count(1, timeout=20000)
    await expect(cards).to_have_count(0)                           # News do not open them.
    assert await older.evaluate("node => node === node.parentElement.lastElementChild")
    await older.click()
    await expect(cards).to_have_count(5)
    assert await cards.evaluate_all("nodes => nodes.map(node => node.dataset.approval)") == [approval.approval_id for approval in asked]
    for approval in asked:
        world.runtime.store.add_approval_request(replace(approval, status=type(approval.status).DENIED))
    world.runtime.checkpoint()
    await page.context.close()


async def test_connecting_does_not_change_the_picture(world):
    """The saved chat was shown first. Then old requests came below it, and the chat jumped to them."""
    from nullion.approvals import create_approval_request

    def ask():
        approval = create_approval_request(requested_by="telegram_chat", action="use_tool", resource="terminal_exec", request_kind="tool")
        world.runtime.store.add_approval_request(approval)
        world.runtime.checkpoint()
        return approval
    asked = [ask() for _ in range(3)]
    page = await world.phone(reduced_motion="reduce")
    for number in range(8):
        await say(page, f"plain picture {number}")
        await expect(page.locator(".msg.bot[data-id] strong", has_text=f"picture {number}")).to_have_count(1, timeout=20000)
    picture = """() => { const m = document.querySelector('#messages'), top = m.getBoundingClientRect().top;
        return [...m.children].filter(n => n.getBoundingClientRect().bottom > top).map(n => [n.innerText, Math.round(n.getBoundingClientRect().top)]); }"""
    await expect(page.locator(".older-cards")).to_have_text("3 older requests are waiting. Show them")
    await asyncio.sleep(1)
    await world.stop_app()
    await page.reload()
    await expect(page.locator(".msg.bot strong", has_text="picture 7")).to_be_visible(timeout=5000)
    await asyncio.sleep(0.5)
    before = await page.evaluate(picture)
    assert any("3 older requests" in words for words, _ in before)
    await world.start_app()
    await expect(page.locator("#state")).to_have_text("Connected", timeout=60000)
    await asyncio.sleep(1)
    assert await page.evaluate(picture) == before

    # Something new since then opens, and comes in from its beginning.
    await world.stop_app()
    await page.reload()
    await expect(page.locator(".msg.bot strong", has_text="picture 7")).to_be_visible(timeout=5000)
    asked.append(ask())
    await world.start_app()
    card = page.locator(f'[data-approval="{asked[-1].approval_id}"]')
    await expect(card).to_be_in_viewport(timeout=60000)
    await expect(page.locator("[data-approval]")).to_have_count(1)
    await expect(page.locator(".older-cards")).to_have_text("3 older requests are waiting. Show them")

    # Said something after it and opened again: it is an old one too. Its alert still leads to it.
    await say(page, "plain picture 8")
    await expect(page.locator(".msg.bot[data-id] strong", has_text="picture 8")).to_have_count(1, timeout=20000)
    await asyncio.sleep(0.5)
    await page.reload()
    await expect(page.locator(".older-cards")).to_have_text("4 older requests are waiting. Show them", timeout=20000)
    await page.goto("about:blank")
    await page.goto(f"{SERVER}/#request={asked[0].approval_id}")
    await expect(page.locator(f'[data-approval="{asked[0].approval_id}"]')).to_be_in_viewport(timeout=60000)
    assert "request=" not in page.url

    # The alert was tapped while the page was still open, before it was connected again.
    await world.stop_app()
    asked += [ask() for _ in range(3)]
    await page.evaluate("request => navigator.serviceWorker.dispatchEvent(new MessageEvent('message', { data: { request } }))", asked[-3].approval_id)
    await world.start_app()
    await expect(page.locator(f'[data-approval="{asked[-3].approval_id}"]')).to_be_in_viewport(timeout=60000)
    await page.context.close()


async def test_news_in_a_short_chat_stays_above_the_keyboard(world):
    """Nothing had to scroll, so the page forgot that the person is at the end."""
    from nullion.approvals import create_approval_request

    page = await world.phone()
    await new_chat(page)
    await say(page, "plain short")
    await expect(page.locator(".msg.bot[data-id] strong", has_text="plain short")).to_have_count(1, timeout=20000)
    await asyncio.sleep(1)
    await world.stop_app()
    world.runtime.store.add_approval_request(create_approval_request(
        requested_by="telegram_chat", action="use_tool", resource="terminal_exec", request_kind="tool"))
    world.runtime.checkpoint()
    await world.start_app()
    await expect(page.locator("[data-approval]")).to_have_count(1, timeout=60000)
    await asyncio.sleep(1.5)
    where = "(() => { const m = document.querySelector('#messages'); return [m.scrollHeight - m.clientHeight, m.scrollHeight - m.scrollTop - m.clientHeight]; })()"
    assert (await page.evaluate(where))[0] < 2                     # It all fits.
    await page.set_viewport_size({"width": 390, "height": 420})
    await asyncio.sleep(0.5)
    longer, below = await page.evaluate(where)
    assert longer > 50 and below < 2
    await page.context.close()


async def test_a_removed_phone_is_out(world):
    page = await world.phone()
    world.store.remove(world.store.phones()[-1].phone)
    await expect(page.locator("#pair-status")).to_contain_text("removed", timeout=20000)
    await page.context.close()
    away = await world.phone()
    context = away.context
    await away.close()                   # Removed while it was not connected.
    world.store.remove(world.store.phones()[-1].phone)
    away = await context.new_page()
    await away.goto(SERVER)
    await expect(away.locator("#pair-status")).to_contain_text("doesn't know this phone", timeout=20000)
    await context.close()


async def test_a_tap_while_writing_presses_the_button_and_keeps_the_keyboard(world):
    """On an iPhone the first tap only closed the keyboard: the field lost the focus, and the page moved under the finger."""
    from nullion.approvals import create_approval_request

    page = await world.phone(has_touch=True)
    writing = "document.activeElement === document.querySelector('#input')"
    await page.evaluate("() => { window.left = 0; document.querySelector('#input').addEventListener('blur', () => { left++; }); }")
    await page.locator("#input").tap()
    for words in ("plain first tap", "plain second tap"):
        await page.keyboard.type(words)
        await page.locator("#send").tap()
        await expect(page.locator(".msg.bot strong", has_text=words.removeprefix("plain "))).to_have_count(1, timeout=20000)
        assert await page.evaluate(writing) and await page.evaluate("left") == 0
        assert len(world.saved(words, role="user")) == 1 and world.model.asked.count(words) == 1
    approval = create_approval_request(requested_by="telegram_chat", action="use_tool", resource="terminal_exec", request_kind="tool")
    world.runtime.store.add_approval_request(approval)
    world.runtime.checkpoint()
    await world.app.show_chat("admin", ())
    await page.get_by_role("button", name="2. Deny").tap(timeout=30000)
    await expect(page.locator("[data-approval]")).to_have_count(0, timeout=20000)
    assert world.runtime.store.get_approval_request(approval.approval_id).status.value == "denied"
    assert await page.evaluate(writing)
    await page.locator("#attach").tap()                      # What opens from below needs the room of the keyboard.
    await expect(page.locator("#sheet")).to_be_visible()
    assert not await page.evaluate(writing)
    await page.context.close()


@pytest.mark.parametrize("focus", ["field", "button"])
async def test_a_slow_press_near_the_end_hits_what_was_under_it(world, focus):
    """The chat went to its end as soon as anything got or lost the focus, so the press landed beside the button."""
    page = await world.phone()
    for number in range(5):
        await say(page, f"plain press {number}\n\nmore\n\nmore")
        await expect(page.locator(".msg.bot[data-id]").last).to_contain_text(f"press {number}", timeout=20000)
    await page.evaluate("""() => { const last = [...document.querySelectorAll('.msg.bot[data-id]')].at(-1), hit = window.hit = [];
        last.insertAdjacentHTML('afterbegin', '<p><button id="one">One</button></p><p><a id="two" href="#x">Two</a></p>');
        addEventListener('click', event => { event.preventDefault(); hit.push(event.target.id); }, true); }""")
    for name in ("one", "two"):
        await page.locator("#input" if focus == "field" else "#attach").focus()
        await page.wait_for_timeout(900)
        place = await page.evaluate("() => { const list = document.querySelector('#messages'); list.scrollTop = 1e6; list.scrollTop -= 40; return list.scrollTop; }")
        await page.wait_for_timeout(100)
        box = await page.locator(f"#{name}").bounding_box()
        await page.mouse.move(box["x"] + 6, box["y"] + 3)
        await page.mouse.down()
        await page.wait_for_timeout(200)
        assert await page.evaluate("document.querySelector('#messages').scrollTop") == place
        await page.mouse.up()
    assert await page.evaluate("hit") == ["one", "two"]
    await page.context.close()


async def test_commands_are_offered_and_only_sent_by_a_second_tap(world):
    page = await world.phone(has_touch=True)
    offered, field = page.locator("#commands button"), page.locator("#input")
    await page.locator("#attach").tap()
    await page.get_by_role("button", name="Commands", exact=True).tap()
    await expect(page.locator("#sheet")).to_be_hidden()
    await expect(field).to_have_value("/")
    await expect(field).to_be_focused()
    assert await offered.count() > 20
    await page.keyboard.type("memory d")
    await expect(offered).to_have_count(1)
    await offered.tap()                                       # This one deletes, and nothing is sent yet.
    await expect(field).to_have_value("/memory delete ")
    await expect(page.locator("#commands")).to_be_hidden()
    assert not world.saved("/memory", role="user")
    await field.fill("/hel")
    await offered.first.tap()
    await expect(field).to_have_value("/help")
    await expect(field).to_be_focused()
    await page.locator("#send").tap()
    await expect(page.locator(".msg.bot", has_text="/planner")).to_be_visible(timeout=20000)
    await expect(page.locator("#commands")).to_be_hidden()
    await field.fill("either/or")                             # Only a command begins with the slash.
    await expect(page.locator("#commands")).to_be_hidden()
    await page.locator("#attach").tap()
    await page.get_by_role("button", name="Commands", exact=True).tap()
    await expect(field).to_have_value("either/or")
    await page.context.close()


async def test_the_room_above_the_field_is_the_same_with_and_without_the_keyboard(world):
    """Without the keyboard the row for writing also has the room for the line at the bottom of an iPhone."""
    page = await world.phone(has_touch=True, is_mobile=True)
    await page.evaluate("""() => { window.keyboard = {height: 844}; Object.defineProperty(visualViewport, 'height', {get: () => keyboard.height});
        window.slide = height => { keyboard.height = height; visualViewport.dispatchEvent(new Event('resize')); };
        const sheet = new CSSStyleSheet(); sheet.replaceSync(':root:not(.typing) { --inset-bottom: 34px !important; }'); document.adoptedStyleSheets = [sheet]; }""")
    await new_chat(page)
    for number in range(8):
        await say(page, f"plain number {number}\n\nmore\n\nmore")
        await expect(page.locator(".msg.bot[data-id]").last).to_contain_text(f"number {number}", timeout=20000)
    room = """() => { const list = document.querySelector('#messages'); return [Math.round(document.querySelector('.field').getBoundingClientRect().top
        - [...list.children].at(-1).getBoundingClientRect().bottom), document.documentElement.classList.contains('typing')]; }"""

    async def both():
        for _ in range(2):
            await page.locator("#input").focus()
            await page.evaluate("slide(508)")
            await page.wait_for_timeout(1500)
            assert await page.evaluate(room) == [20, True]
            await page.evaluate("slide(844); document.querySelector('#input').blur()")
            await page.wait_for_timeout(1500)                       # It glides down.
            assert await page.evaluate(room) == [20, False]
    await both()
    world.model.release.clear()
    await say(page, "slow swan")
    await expect(page.locator(".msg.working .now")).to_be_visible(timeout=20000)
    await both()
    world.model.release.set()
    await expect(page.locator(".msg.bot[data-id]").last).to_contain_text("slow swan", timeout=20000)
    await page.context.close()


async def test_the_end_stays_in_view_with_the_keyboard_and_a_larger_field(world):
    page = await world.phone(has_touch=True, is_mobile=True)
    await new_chat(page)
    for number in range(9):
        await say(page, f"plain end {number}")
        await expect(page.locator(".msg.bot strong", has_text=f"end {number}")).to_have_count(1, timeout=20000)
    left = "(() => { const list = document.querySelector('#messages'); return Math.round(list.scrollHeight - list.scrollTop - list.clientHeight); })()"

    async def at_end():
        return await page.evaluate(left) <= 1
    await until(at_end, 3)
    # A field with many lines: every further letter keeps the last message in view.
    await page.fill("#input", "one\ntwo\nthree\nfour\nfive\nsix")
    await asyncio.sleep(0.3)
    await page.locator("#input").press_sequentially("abc", delay=60)
    await asyncio.sleep(0.3)
    assert await at_end()
    await page.fill("#input", "")
    await until(at_end, 3)
    # The keyboard, as an iPhone tells it. It can put the list back to where it was, after the room has changed.
    await page.evaluate("""() => { window.keyboard = {height: 844}; Object.defineProperty(visualViewport, 'height', {get: () => keyboard.height});
        window.slide = (height, back) => { const list = document.querySelector('#messages'), place = list.scrollTop; keyboard.height = height;
            if (height < 844) document.querySelector('#input').focus({preventScroll: true}); else document.querySelector('#input').blur();
            visualViewport.dispatchEvent(new Event('resize')); if (back) setTimeout(() => { list.scrollTop = place; }, 30); }; }""")
    for _ in range(2):
        await page.evaluate("slide(500, true)")
        await asyncio.sleep(1)
        assert await at_end() and await page.locator("#composer").evaluate("node => node.getBoundingClientRect().bottom") == 500
        await page.evaluate("slide(844, true)")
        await asyncio.sleep(1)
        assert await at_end()
    # An answer that comes while the keyboard opens.
    await page.fill("#input", "plain meanwhile")
    await page.locator("#send").tap()
    await page.evaluate("slide(500, true)")
    await expect(page.locator(".msg.bot strong", has_text="meanwhile")).to_have_count(1, timeout=20000)
    await asyncio.sleep(1)
    assert await at_end()
    await page.evaluate("slide(844)")
    await asyncio.sleep(2)               # Until the field has come down, a move without a finger is the phone's.
    # Who has scrolled up keeps the place, also with the keyboard.
    place = "document.querySelector('#messages').scrollTop"
    await page.evaluate(f"{place} = 40")
    await asyncio.sleep(0.2)
    await page.evaluate("slide(500)")
    await asyncio.sleep(1)
    assert await page.evaluate(place) == 40
    await page.evaluate("slide(844)")
    await asyncio.sleep(1)
    assert await page.evaluate(place) == 40
    # And a finger that scrolls up right after the keyboard came wins.
    await page.evaluate(f"{place} = 1e6")
    await asyncio.sleep(0.2)
    await page.evaluate("slide(500)")
    await asyncio.sleep(0.05)
    fingers = Fingers(page, await page.context.new_cdp_session(page))
    for _ in range(2):                   # The keyboard goes with the first, and the chat gets its room.
        await fingers.go([(195, 200)], [(195, 420)])
    await page.evaluate("slide(844)")
    await asyncio.sleep(1)
    assert await page.evaluate(left) > 50
    await page.context.close()


async def test_answers_come_as_they_are_ready_and_show_their_question(world):
    """Two messages in a row are worked on at the same time. The quick one doesn't wait, and the order stays after a reload."""
    page = await world.phone()
    world.model.release.clear()
    await say(page, "slow heron")
    await expect(page.locator(".msg.working")).to_be_visible(timeout=20000)
    await say(page, "plain robin")
    await expect(page.locator(".msg.bot[data-id] strong", has_text="plain robin")).to_have_count(1, timeout=20000)
    order = """() => { const all = [...document.querySelectorAll('#messages > .msg')], first = all.findIndex(node => node.matches('.user') && node.textContent.trim() === 'slow heron');
        return all.slice(first).map(node => (node.classList.contains('user') ? 'asked ' : node.dataset.id ? 'answer ' : 'working ')
        + (node.querySelector('.question')?.textContent || '-') + ' / ' + (node.querySelector('strong') || node).textContent.trim()); }"""
    seen = await page.evaluate(order)
    assert seen[:3] == ["asked - / slow heron", "asked - / plain robin", "answer - / plain robin"] and len(seen) == 4
    assert seen[3].startswith("working slow heron / ")
    world.model.release.set()
    await expect(page.locator(".msg.bot[data-id] strong", has_text="slow heron")).to_have_count(1, timeout=20000)
    done = [*seen[:3], "answer slow heron / slow heron"]
    await until(lambda: _equals(page, order, done), 5)
    await page.reload()
    await until(lambda: _equals(page, order, done), 20)
    # A tap on the question leads to it, also from further down, and lights it up.
    for number in range(4):
        await say(page, f"plain later {number}")
        await expect(page.locator(".msg.bot[data-id] strong", has_text=f"later {number}")).to_have_count(1, timeout=20000)
    question = page.locator(".question", has_text="slow heron")
    await question.evaluate("node => { document.querySelector('#messages').style.paddingTop = '900px'; node.scrollIntoView({block: 'end'}); }")
    await question.click()
    asked = page.locator(".msg.user", has_text="slow heron")
    await expect(asked).to_have_class(re.compile("found"))
    await expect(asked).to_be_in_viewport(timeout=5000)
    await page.context.close()


async def _equals(page, script, expected):
    return await page.evaluate(script) == expected


async def test_a_button_leads_back_to_the_newest_message(world):
    page = await world.phone(has_touch=True, is_mobile=True)
    await new_chat(page)
    for number in range(12):
        await say(page, f"plain way {number}")
        await expect(page.locator(".msg.bot strong", has_text=f"way {number}")).to_have_count(1, timeout=20000)
    jump, fresh, place = page.locator("#jump"), page.locator("#fresh"), "document.querySelector('#messages').scrollTop"
    await expect(jump).to_be_hidden()
    # The last message stands above the row for writing, also when that grows, and the chat goes on behind the row.
    clear = """() => { const row = document.querySelector('#composer > .line').getBoundingClientRect(), list = document.querySelector('#messages');
        const last = [...list.querySelectorAll('.msg')].at(-1).getBoundingClientRect(); return last.bottom <= row.top && list.getBoundingClientRect().bottom >= row.bottom; }"""
    assert await page.evaluate(clear)
    await page.fill("#input", "one\ntwo\nthree\nfour")
    await asyncio.sleep(0.4)
    assert await page.evaluate(clear)
    await page.fill("#input", "")
    await asyncio.sleep(1)
    await page.evaluate(f"{place} = 20")
    await expect(jump).to_be_visible()
    await expect(fresh).to_be_hidden()
    box, send = await jump.bounding_box(), await page.locator("#send").bounding_box()
    assert abs(box["x"] - send["x"]) < 1 and box["y"] + box["height"] <= send["y"]
    # A message from elsewhere is counted and doesn't move the chat.
    world.model.release.clear()
    await page.fill("#input", "slow while reading")
    await page.locator("#send").tap()
    await expect(page.locator(".msg.working")).to_be_visible(timeout=20000)
    await asyncio.sleep(1)
    await page.evaluate(f"{place} = 20")
    await expect(jump).to_be_visible()
    world.model.release.set()
    await expect(page.locator(".msg.bot[data-id]", has_text="while reading")).to_have_count(1, timeout=30000)
    await expect(fresh).to_have_text("1")
    assert await page.evaluate(place) == 20
    await expect(jump).to_have_attribute("aria-label", "To the newest message, 1 new")
    await jump.tap()
    await expect(jump).to_be_hidden(timeout=5000)
    await asyncio.sleep(0.8)
    assert await page.evaluate(clear)
    await page.evaluate(f"{place} = 20")
    await expect(jump).to_be_visible()
    await expect(fresh).to_be_hidden()
    # An answer that came during a break, so it isn't on the page yet when the whole chat comes again.
    await page.evaluate("[...document.querySelectorAll('.msg.bot[data-id]')].at(-1).remove()")
    await world.app.show_chat("admin")
    await expect(fresh).to_have_text("1")
    await page.context.close()


async def test_a_tap_beside_the_message_box_presses_nothing_behind_it(world):
    from nullion.approvals import create_approval_request

    page = await world.phone(has_touch=True, is_mobile=True)
    await page.evaluate("document.documentElement.style.setProperty('--inset-bottom', '34px')")
    approval = create_approval_request(requested_by="telegram_chat", action="use_tool", resource="terminal_exec", request_kind="tool")
    world.runtime.store.add_approval_request(approval)
    world.runtime.checkpoint()
    await world.app.show_chat("admin", ())
    button = page.locator("[data-approval] .actions button").first
    await expect(button).to_be_visible(timeout=20000)
    for number in range(3):
        await say(page, f"plain below {number}")
        await expect(page.locator(".msg.bot[data-id] strong", has_text=f"below {number}")).to_have_count(1, timeout=20000)
    await page.evaluate("document.querySelector('#messages').style.paddingTop = '900px'")       # Room to scroll.
    await asyncio.sleep(0.5)
    # The button stands behind the strip below the box, then behind the gap in the row.
    row = await page.locator("#composer > .line").bounding_box()
    strip, gap = (200, row["y"] + row["height"] + 10), (row["x"] + 50, row["y"] + 20)
    for x, y in (strip, gap):
        await page.evaluate("""([y]) => { const list = document.querySelector('#messages');
            list.scrollTop = 0; const now = document.querySelector('[data-approval] .actions button').getBoundingClientRect();
            list.scrollTop = now.top + now.height / 2 - y; }""", [y])
        await asyncio.sleep(0.3)
        box = await button.bounding_box()
        assert box["y"] < y < box["y"] + box["height"] and box["x"] < x < box["x"] + box["width"]
        await page.touchscreen.tap(x, y)
        await asyncio.sleep(0.5)
        assert [r.approval_id for r in world.runtime.store.list_approval_requests() if r.status.value == "pending"] == [approval.approval_id]
        await expect(button).to_be_enabled()
    world.runtime.deny_approval_request(approval.approval_id, actor="operator")
    await page.context.close()


async def test_nothing_moves_while_somebody_reads(world):
    """Notices, a new card and connecting again leave the chat where it is, and unchanged messages aren't built again."""
    from nullion.approvals import create_approval_request

    page = await world.phone(reduced_motion="reduce")
    for number in range(16):
        await say(page, f"plain reading {number}")
        await expect(page.locator(".msg.bot[data-id] strong", has_text=f"reading {number}")).to_have_count(1, timeout=20000)
    middle = await page.evaluate("""() => { const list = document.querySelector('#messages'); list.scrollTop = Math.round(list.scrollHeight / 3);
        window.kept = [...list.querySelectorAll('.msg[data-id]')]; return list.scrollTop; }""")
    where = "[document.querySelector('#messages').scrollTop, document.querySelector('#messages').getBoundingClientRect().top]"
    await asyncio.sleep(0.2)
    before = await page.evaluate(where)
    assert before[0] == middle > 0
    await page.evaluate("document.querySelector('#note').hidden = document.querySelector('#offline').hidden = false")
    assert await page.evaluate(where) == before
    approval = create_approval_request(requested_by="telegram_chat", action="use_tool", resource="terminal_exec", request_kind="tool")
    world.runtime.store.add_approval_request(approval)
    world.runtime.checkpoint()
    await world.app.show_chat("admin", ())
    await expect(page.locator("[data-approval]")).to_have_count(1, timeout=30000)
    assert await page.evaluate(where) == before
    await world.app.show_chat("admin")                         # The whole chat again, as after a break.
    await asyncio.sleep(1)
    assert await page.evaluate(where) == before
    assert await page.evaluate("kept.every(node => node.isConnected)")
    world.runtime.deny_approval_request(approval.approval_id, actor="operator")
    await page.context.close()


async def test_a_field_shows_its_focus_once(world):
    """The box around the field has the frame. A second one inside it cut into the send button."""
    page = await world.phone()
    look = """box => { const input = box.matches('input') ? box : box.querySelector('input, textarea');
        const before = getComputedStyle(box).borderTopColor; input.focus();
        return [input.matches(':focus-visible'), getComputedStyle(input).outlineStyle, getComputedStyle(box).borderTopColor !== before]; }"""
    assert await page.locator(".field").evaluate(look) == [True, "none", True]
    await page.get_by_role("button", name="History", exact=True).click()
    assert await page.locator(".search label").evaluate(look) == [True, "none", True]
    await page.context.close()


async def test_the_app_fills_an_iphone_screen(world):
    page = await world.phone()
    bottom = "document.querySelector('#composer').getBoundingClientRect().bottom"
    # What an iPhone tells a home screen app: a full screen of 844, but a page that ends 47 above its bottom.
    await page.set_viewport_size({"width": 390, "height": 797})
    await page.evaluate("""() => {
        Object.defineProperty(navigator, 'standalone', {value: true});
        Object.defineProperty(screen, 'height', {value: 844});
        Object.defineProperty(screen, 'width', {value: 390});
        document.documentElement.style.setProperty('--inset-top', '47px');
        document.documentElement.style.setProperty('--inset-bottom', '34px');
        dispatchEvent(new Event('resize'));
    }""")
    assert await page.evaluate(bottom) == 844
    # A tap on the field moves it above the keyboard before the keyboard is there, so iOS has nothing to push up.
    await page.evaluate("""() => {
        window.keyboard = {height: 797, offsetTop: 0};
        for (const name of ['height', 'offsetTop']) Object.defineProperty(visualViewport, name, {get: () => keyboard[name]});
        const input = document.querySelector('#input'), at = {identifier: 1, target: input, clientX: 100, clientY: 800};
        input.addEventListener('focus', () => { window.whenFocused = document.querySelector('#composer').getBoundingClientRect().bottom; });
        input.dispatchEvent(new TouchEvent('touchstart', {touches: [new Touch(at)], changedTouches: [new Touch(at)]}));
        input.dispatchEvent(new TouchEvent('touchend', {changedTouches: [new Touch(at)], cancelable: true}));
    }""")
    assert await page.evaluate("document.activeElement.id") == "input"
    assert await page.evaluate("whenFocused") < 500
    await page.evaluate("keyboard.height = 505; visualViewport.dispatchEvent(new Event('resize'))")
    assert await page.evaluate(bottom) == 505
    # What shows behind the keyboard goes on like the row for writing, also with an old icon and its dark blue bar.
    assert await page.evaluate("document.documentElement.classList.contains('under-clock')")
    for look in ("dark", "light"):
        await page.evaluate("look => { document.documentElement.dataset.theme = look; }", look)
        colors = await page.evaluate("['html', 'body', '#chat'].map(name => getComputedStyle(document.querySelector(name)).backgroundColor)")
        assert len(set(colors)) == 1, colors
    assert await page.evaluate("document.querySelector('#chat > header').getBoundingClientRect().top") == 0
    # Closed again. iPhones can keep the old shift for a while.
    await page.evaluate("keyboard.height = 797; document.querySelector('#input').blur()")

    async def closed():
        return await page.evaluate(bottom) == 844
    await until(closed, 3)
    assert await page.evaluate("document.querySelector('#chat > header').getBoundingClientRect().top") == 0
    # In Safari the page ends where Safari says.
    await page.evaluate("Object.defineProperty(window, 'innerHeight', {value: 700}); document.documentElement.style.setProperty('--inset-top', '0px'); keyboard.height = 700; dispatchEvent(new Event('resize'))")

    async def in_safari():
        return await page.evaluate(bottom) == 700
    await until(in_safari, 3)
    await page.context.close()


async def test_the_text_size_is_kept_and_fields_never_make_an_iphone_zoom(world):
    page = await world.phone()
    size = "name => parseFloat(getComputedStyle(document.querySelector(name)).fontSize)"
    assert await page.evaluate(size, "body") == 15 and await page.evaluate(size, "#input") == 16
    await page.get_by_role("button", name="Settings", exact=True).click()
    for button, text, field in (("Smaller text", 12, 16), ("Larger text", 22, 22)):
        while await page.get_by_role("button", name=button).is_enabled():
            await page.get_by_role("button", name=button).click()
        assert await page.evaluate(size, "#settings .msg p") == text and await page.evaluate(size, "#input") == field
    await page.locator("[data-close=settings]").click()
    await page.reload()
    await expect(page.locator("#input")).to_be_visible()
    assert await page.evaluate(size, "body") == 22
    await page.context.close()


def picture_file(path):
    from PIL import Image

    Image.effect_noise((900, 700), 90).convert("RGB").save(path)      # Noise, so that it needs several parts.
    return path


async def test_a_photo_and_a_place_reach_the_question(world, tmp_path, monkeypatch):
    from nullion import phone_chat

    asked, real = [], phone_chat.handle_messaging_ingress_result
    monkeypatch.setattr(phone_chat, "handle_messaging_ingress_result",
                        lambda service, ingress, **options: asked.append(ingress) or real(service, ingress, **options))
    page = await world.phone()
    await page.context.grant_permissions(["geolocation"], origin=SERVER)
    await page.context.set_geolocation({"latitude": 40.5, "longitude": -73.9})
    await page.locator("#attach").click()
    async with page.expect_file_chooser() as chooser:
        await page.get_by_role("button", name="Photos", exact=True).click()
    await (await chooser.value).set_files(picture_file(tmp_path / "noise.png"))
    await expect(page.locator(".chip.picture")).to_have_count(1)
    await page.locator("#attach").click()
    await page.get_by_role("button", name="Location", exact=True).click()
    await expect(page.locator(".chip")).to_have_count(2)
    await expect(page.locator("#send")).to_be_enabled()
    await say(page, "plain where is this")
    await expect(page.locator(".msg.bot strong", has_text="where is this")).to_have_count(1)
    await expect(page.locator(".msg.user .place")).to_have_count(1)
    await expect(page.locator(".msg.user img")).to_have_js_property("naturalWidth", 900)
    ingress, = asked
    sent, = ingress.attachments
    data = Path(sent["path"]).read_bytes()
    assert sent["media_type"] == "image/jpeg" and data[:2] == b"\xff\xd8" and len(data) > 200_000
    assert (ingress.shared_location.latitude, ingress.shared_location.longitude) == (40.5, -73.9)
    # Another phone of the same person gets the picture from the computer.
    other = await world.phone()
    await expect(other.locator(".msg.user img").last).to_have_js_property("naturalWidth", 900)
    await other.context.close()
    await page.context.close()


@pytest.fixture
def ears(world, monkeypatch):
    """What Nullion was given to hear, and what it understands."""
    from nullion.tools import ToolRegistry, register_media_plugin

    heard = SimpleNamespace(sounds=[], words="plain spoken words")

    def hear(path, _language):
        heard.sounds.append((Path(path).name, Path(path).read_bytes()))
        if heard.words is None:
            raise RuntimeError("The provider is down")
        return {"text": heard.words}
    monkeypatch.setattr(world.runtime, "active_tool_registry", register_media_plugin(ToolRegistry(), audio_transcriber=hear))
    monkeypatch.setenv("NULLION_AUDIO_TRANSCRIBE_COMMAND", "set up")
    return heard


async def test_a_spoken_message_is_asked_and_only_its_words_stay(world, ears):
    page = await world.phone()
    await page.context.grant_permissions(["microphone"], origin=SERVER)
    await new_chat(page)
    button, chat = page.locator("#send"), page.locator(".msg.user")
    await expect(button).to_have_accessible_name("Record a voice message")
    await page.fill("#input", "a")                   # With something to send it is the button for that.
    await expect(button).to_have_accessible_name("Send")
    await page.fill("#input", "")
    await button.click()
    await expect(page.locator("#recording")).to_contain_text("0:01Recording")
    await page.get_by_role("button", name="Throw the recording away").click()
    await expect(page.locator("#input")).to_be_visible()
    assert await chat.count() == 0 and not ears.sounds
    await button.click()
    await expect(page.locator("#recording")).to_contain_text("0:01Recording")
    await button.click()
    await expect(page.locator(".msg.bot strong", has_text="spoken words")).to_have_count(1, timeout=20000)
    await expect(chat).to_have_text("Voice messageplain spoken words")
    (name, sound), = ears.sounds
    assert name.startswith("voice") and len(sound) > 1000
    assert sound[:4] == b"RIFF" and not [path for path in world.folder.rglob("voice*.*") if path.name != "voice.js"]
    assert not list(world.store.uploads.glob("*/*")) and not list(world.store.sounds.iterdir())
    ears.words = " [BLANK_AUDIO] (wind)"
    await button.click()
    await expect(page.locator("#recording")).to_contain_text("0:01Recording")
    await button.click()
    await expect(page.locator(".msg.bot").last).to_contain_text("couldn’t turn this voice message into text", timeout=20000)
    await expect(chat.last).to_have_text("Voice message")
    await page.context.close()


async def test_a_recording_that_was_not_heard_or_sent_waits_for_a_decision(world, ears, monkeypatch):
    page = await world.phone()
    await page.context.grant_permissions(["microphone"], origin=SERVER)
    await new_chat(page)
    button, chat, unsent = page.locator("#send"), page.locator(".msg.user"), page.locator(".unsent")

    async def speak():
        await button.click()
        await expect(page.locator("#recording")).to_contain_text("0:01Recording")
        await button.click()
    ears.words = None
    await speak()
    await expect(unsent).to_contain_text("Nullion couldn’t turn this into text.", timeout=20000)
    await world.stop_app()                           # A new connection changes nothing about it.
    await world.start_app()
    await expect(page.locator("#state")).to_contain_text("Connected", timeout=60000)
    await expect(unsent).to_be_visible()
    assert len(ears.sounds) == 1
    ears.words = "plain spoken words"
    await page.get_by_role("button", name="Try again").click()
    await expect(page.locator(".msg.bot strong", has_text="spoken words")).to_have_count(1, timeout=20000)
    await expect(chat).to_have_text("Voice messageplain spoken words")
    assert ears.sounds[0] == ears.sounds[1] and not await unsent.count()
    real = world.store.add_to_upload
    monkeypatch.setattr(world.store, "add_to_upload", lambda *put: None if put[3] else real(*put[:4], b"half"))
    await speak()
    await expect(unsent).to_be_visible(timeout=20000)
    assert len(list(world.store.uploads.glob("*/*"))) == 1
    await page.get_by_role("button", name="Throw away").click()
    await expect(chat).to_have_count(1)
    for _ in range(50):
        if not list(world.store.uploads.glob("*/*")):
            break
        await asyncio.sleep(0.1)
    assert len(ears.sounds) == 2 and not list(world.store.uploads.glob("*/*"))
    await page.context.close()


async def test_a_message_that_was_not_saved_stays_in_view_and_is_answered_later(world, monkeypatch):
    from nullion import phone_chat

    page, real, broken = await world.phone(), phone_chat.save_phone_message, [True]
    await new_chat(page)

    def save(store, user_id, role, *args, **options):
        if role == "user" and broken:
            raise OSError("No space left")
        return real(store, user_id, role, *args, **options)
    monkeypatch.setattr(phone_chat, "save_phone_message", save)
    await say(page, "plain later")
    notice = page.locator(".msg.bot", has_text="sends it again by itself")
    await expect(notice).to_have_count(1, timeout=20000)
    await page.reload()
    await expect(page.locator(".msg.user.waiting")).to_contain_text("plain later", timeout=20000)
    await expect(notice).to_have_count(1)
    broken.clear()
    await page.reload()
    await expect(page.locator(".msg.bot strong", has_text="later")).to_have_count(1, timeout=20000)
    await expect(page.locator(".msg.user:not(.waiting)")).to_have_count(1)
    await page.context.close()


@pytest.mark.parametrize("name, options, seconds", [
    ("iphone", ["-c:a", "aac", "-f", "mp4", "-movflags", "frag_keyframe+empty_moov"], 2), ("chrome", ["-c:a", "libopus", "-f", "webm"], 2),
    ("long", ["-c:a", "libopus", "-b:a", "8k", "-f", "ogg"], 400)])
def test_real_sounds_are_read_up_to_five_minutes(tmp_path, name, options, seconds):
    from nullion import phone_voice
    from nullion.tools import ToolRegistry, register_media_plugin

    sound, lengths = tmp_path / name, []
    subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", f"sine=duration={seconds}", *options, str(sound)], check=True)

    def hear(path, _language):
        with wave.open(path) as heard:
            lengths.append(heard.getnframes() / heard.getframerate())
        return {"text": "words"}
    registry = register_media_plugin(ToolRegistry(), audio_transcriber=hear)
    assert phone_voice.words_of(registry, "telegram_chat", sound, tmp_path / "sounds") == "words"
    assert lengths == [pytest.approx(min(seconds, phone_voice.LONGEST), abs=0.2)] and not list((tmp_path / "sounds").iterdir())


async def test_the_microphone_goes_off_when_the_app_is_left(world, ears):
    page = await world.phone(script="""const real = MediaDevices.prototype.getUserMedia;
        MediaDevices.prototype.getUserMedia = async function (...wishes) { return window.stream = await real.apply(this, wishes); };""")
    live = "stream.getTracks().some(track => track.readyState === 'live')"
    leave = """hidden => { Object.defineProperty(document, 'hidden', {value: hidden, configurable: true});
        document.dispatchEvent(new Event('visibilitychange')); }"""
    await page.context.grant_permissions(["microphone"], origin=SERVER)
    await new_chat(page)
    assert await page.evaluate("window.stream === undefined")
    await page.click("#send")
    await expect(page.locator("#recording")).to_contain_text("0:01")
    assert await page.evaluate(live)
    await page.evaluate(leave, True)
    await expect(page.locator("#recording")).to_contain_text("Not sent yet")
    assert not await page.evaluate(live)
    await page.evaluate(leave, False)
    assert not ears.sounds and "voice" not in await page.evaluate("JSON.stringify(Object.keys(localStorage))")
    await page.click("#send")                        # What was said until then can still be sent.
    await expect(page.locator(".msg.bot strong", has_text="spoken words")).to_have_count(1, timeout=20000)
    await page.click("#send")
    await expect(page.locator("#recording")).to_contain_text("0:01")
    await page.locator("#open-history").click()
    assert not await page.evaluate(live)
    await page.context.close()


async def test_without_permission_or_ears_nothing_is_recorded(world, ears, monkeypatch):
    page = await world.phone(script="""MediaDevices.prototype.getUserMedia = async () => { throw new DOMException('', 'NotAllowedError'); };""")
    await new_chat(page)
    await page.click("#send")
    await expect(page.get_by_text("Nullion may not use the microphone.")).to_be_visible()
    await expect(page.locator("#input")).to_be_visible()
    await page.context.close()
    monkeypatch.delenv("NULLION_AUDIO_TRANSCRIBE_COMMAND")       # The tool is there, but nothing that could do the work.
    page = await world.phone()
    await new_chat(page)
    await expect(page.locator("#send")).to_be_disabled()
    await expect(page.locator("#send")).to_have_accessible_name("Send")
    await page.context.close()


async def test_a_file_chosen_without_a_connection_is_sent_later(world, tmp_path):
    (tmp_path / "notes.txt").write_text("important " * 60_000)       # More than two parts.
    page = await world.phone()
    await world.stop_app()
    await page.locator("#attach").click()
    async with page.expect_file_chooser() as chooser:
        await page.get_by_role("button", name="File", exact=True).click()
    await (await chooser.value).set_files(tmp_path / "notes.txt")
    await page.click("#send")
    await expect(page.locator(".msg.user.waiting .file")).to_contain_text("notes.txt")
    await page.reload()                  # Also after the app was closed.
    await world.start_app()
    await expect(page.locator(".msg.user:not(.waiting) .file", has_text="notes.txt")).to_have_count(1, timeout=60000)
    saved, = world.saved("notes.txt", role="user")
    file, = saved["metadata"]["phone_files"]
    assert world.store.file("admin", file["id"]).read_text() == "important " * 60_000
    await page.context.close()


async def test_a_new_chat_and_the_way_back_to_the_old_one(world):
    from nullion.chat_store import get_chat_store

    page = await world.phone()
    for number in range(60):             # More than one page of them.
        get_chat_store().save_message(world.store.current_chat("admin"), "user", f"Older note {number}")
    old = world.store.current_chat("admin")
    await say(page, "plain purple elephants")
    await expect(page.locator(".msg.bot strong", has_text="purple elephants")).to_have_count(1)
    await page.reload()
    await expect(page.locator("#state")).to_have_text("Connected", timeout=20000)
    await expect(page.locator(".msg.bot strong", has_text="purple elephants")).to_have_count(1, timeout=20000)
    await expect(page.locator(".msg", has_text="Older note 59")).to_have_count(1, timeout=20000)     # Not the copy kept on the phone.
    # Scrolling up loads more, and what is being read stays where it is.
    moved = await page.evaluate("""async () => {
        const list = document.querySelector('#messages'), before = list.querySelectorAll('.msg').length;
        list.dispatchEvent(new WheelEvent('wheel'));         // As a person scrolls.
        list.scrollTop = 200;
        const read = [...list.querySelectorAll('.msg')].find(node => node.getBoundingClientRect().top > 200);
        const top = read.getBoundingClientRect().top, now = () => list.querySelector(`[data-id="${read.dataset.id}"]`);
        for (let i = 0; i < 100 && list.querySelectorAll('.msg').length === before; i++) await new Promise(done => setTimeout(done, 50));
        return [list.querySelectorAll('.msg').length - before, now().getBoundingClientRect().top - top];
    }""")
    assert moved[0] > 0 and abs(moved[1]) < 2
    await page.get_by_role("button", name="New chat").click()
    await expect(page.locator(".empty")).to_be_visible()
    await say(page, "plain fresh start")
    await expect(page.locator(".msg.bot strong")).to_have_text(["plain fresh start"])
    await page.get_by_role("button", name="History", exact=True).click()
    await page.get_by_role("button", name="Archived", exact=True).click()
    await expect(page.locator("#chats .row").first).to_be_visible()
    await page.fill("#search", "elephants")
    await page.locator("#chats .row", has_text="purple elephants").first.click()
    await expect(page.locator("#old-messages .msg", has_text="purple elephants").first).to_be_visible()
    await page.get_by_role("button", name="Delete this chat").click()
    await page.get_by_role("button", name="Delete chat").click()
    await expect(page.locator("#reader")).to_be_hidden()

    async def gone():
        return get_chat_store().get_conversation(old) is None
    await until(gone)
    await page.context.close()


async def test_a_code_works_once(world):
    code = world.store.pairing_address(SERVER, "admin")
    pages = [await (await world.browser.new_context()).new_page() for _ in range(2)]
    await world.enter(pages[0], code)
    await expect(pages[0].locator("#state")).to_have_text("Connected", timeout=20000)
    await world.enter(pages[1], code)
    await expect(pages[1].locator("#pair-status")).to_contain_text("already used", timeout=20000)
    for page in pages:
        await page.context.close()


async def test_an_icon_added_again_says_what_to_do_and_a_new_link_works(world):
    """A new icon has no data of its own, only the link it was made from."""
    async def icon(link):
        context = await world.browser.new_context()
        await context.add_init_script("Object.defineProperty(navigator, 'standalone', {value: true});")
        page = await context.new_page()
        await page.goto(link)
        return page
    link = world.store.pairing_address(SERVER, "admin")
    first = await icon(link)
    await expect(first.locator("#state")).to_have_text("Connected", timeout=20000)
    again = await icon(link)
    status = again.locator("#pair-status")
    await expect(status).to_contain_text("another Nullion icon", timeout=20000)
    await expect(status).to_contain_text("still has an old link")
    await expect(again.locator("#code")).to_have_value("")
    # The icon keeps its address. Opened again, it doesn't bring the used code back and doesn't try it either.
    await again.goto("about:blank")
    await again.goto(link)
    await expect(status).to_contain_text("still has an old link", timeout=20000)
    await expect(again.locator("#code")).to_have_value("")
    # A new link pasted there works.
    await again.fill("#code", world.store.pairing_address(SERVER, "admin"))
    await again.get_by_role("button", name="Connect").click()
    await expect(again.locator("#state")).to_have_text("Connected", timeout=20000)
    await first.reload()
    await expect(first.locator("#state")).to_have_text("Connected", timeout=20000)
    fresh = await icon(world.store.pairing_address(SERVER, "admin"))
    await expect(fresh.locator("#state")).to_have_text("Connected", timeout=20000)
    picture = await fresh.evaluate("""async () => {
        const link = document.querySelector('link[rel=apple-touch-icon]'), image = new Image();
        image.src = link.href;
        await image.decode();
        return [new URL(link.href).pathname, image.naturalWidth];
    }""")
    assert picture == ["/apple-touch-icon.png", 180]
    for page in (first, again, fresh):
        await page.context.close()


HOME_SCREEN = "Object.defineProperty(navigator, 'standalone', {value: true});"


async def opened(world, link, script=HOME_SCREEN, server=None, **options):
    context = await world.browser.new_context(**options)
    await context.add_init_script(script)
    page = await context.new_page()
    page.lines = []
    page.on("websocket", lambda socket: page.lines.append(socket.url))
    if server:
        await page.route_web_socket(re.compile("/meet/"), server)
    await page.goto(link)
    return page


IPHONE = "Mozilla/5.0 (iPhone; CPU iPhone OS 26_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.1 Mobile/15E148 Safari/604.1"
MAC = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.1 Safari/605.1.15"


async def test_only_the_home_screen_app_uses_a_link_by_itself(world):
    """A preview or a browser runs the whole page too, and the link must still work afterwards."""
    link = world.store.pairing_address(SERVER, "admin")
    for agent, touch, steps in ((IPHONE, True, True), (MAC, True, True), (MAC, False, False), ("WhatsApp/2.23", False, False)):
        page = await opened(world, link, script=f"Object.defineProperty(navigator, 'maxTouchPoints', {{value: {5 if touch else 0}}});", user_agent=agent)
        await expect(page.locator("#pair")).to_be_visible()
        await asyncio.sleep(1)
        assert page.lines == [] and await page.locator("#pair-status").inner_text() == ""
        assert await page.locator("#install-steps").is_visible() is steps       # An iPad says that it is a Mac.
        assert await page.locator("#use-code").is_visible() is not steps
        await page.context.close()
    page = await opened(world, link)
    await expect(page.locator("#state")).to_have_text("Connected", timeout=20000)
    await page.context.close()


@pytest.mark.parametrize("comes_back", ["button", "reload"])
async def test_a_lost_answer_does_not_use_up_the_link(world, comes_back):
    lost = []

    def server(socket):
        there = socket.connect_to_server()

        async def back(message):
            if '"envelope"' in message and not lost:
                lost.append(message)
                await socket.close()
            else:
                socket.send(message)
        there.on_message(back)

    before = {phone.phone for phone in world.store.phones()}
    link = world.store.pairing_address(SERVER, "admin")
    page = await opened(world, link, server=server)
    await expect(page.locator("#pair-status")).to_contain_text("Check your internet connection", timeout=20000)
    [mine] = {phone.phone for phone in world.store.phones()} - before
    assert lost and not world.store.waiting_codes()             # The computer has used it up.
    if comes_back == "button":
        await page.get_by_role("button", name="Connect").click()
    else:
        await page.goto("about:blank")
        await page.goto(link)
    await expect(page.locator("#state")).to_have_text("Connected", timeout=30000)
    assert {phone.phone for phone in world.store.phones()} - before == {mine}
    # For everybody else it stays used up.
    other = await opened(world, link)
    await expect(other.locator("#pair-status")).to_contain_text("already used", timeout=20000)
    assert {phone.phone for phone in world.store.phones()} - before == {mine}
    await other.context.close()
    await page.context.close()


async def test_a_new_link_works_on_a_phone_with_an_old_connection(world):
    page = await opened(world, world.store.pairing_address(SERVER, "admin"))
    await expect(page.locator("#state")).to_have_text("Connected", timeout=20000)
    await page.goto("about:blank")
    world.store.remove(world.store.phones()[-1].phone)           # The phone doesn't hear about it.
    await page.goto(world.store.pairing_address(SERVER, "admin"))
    await expect(page.locator("#state")).to_have_text("Connected", timeout=30000)
    await page.context.close()


async def refused(world, url, **headers):
    with pytest.raises(aiohttp.WSServerHandshakeError) as error:
        await world.http.ws_connect(url, headers=headers)
    return error.value.status


async def test_strangers_are_turned_away(world):
    from nullion.phone_store import room_of

    room = f"{SERVER}/meet/{room_of(world.store.installation()[1])}"
    assert await refused(world, room, Authorization=f"Bearer {'x' * 43}") == 403
    assert await refused(world, room, Origin="https://example.com") == 403
    # In a room without its computer only two may wait.
    empty = f"{SERVER}/meet/{'0' * 64}"
    waiting = [await world.http.ws_connect(empty) for _ in range(2)]
    assert await refused(world, empty) == 429
    for socket in waiting:
        await socket.close()
    socket = await world.http.ws_connect(room)       # Floods end their own connection only.
    await socket.receive()
    for _ in range(5):
        await socket.send_json({"envelope": {"kind": "offer", "phone": "x", "sealed": "x"}})
    while (await socket.receive()).type is aiohttp.WSMsgType.TEXT:
        pass
    assert socket.close_code in (1008, 4001) and world.app.link.online


@pytest.mark.parametrize("message", ['{"sealed": "x"}', '{"other": 1}', "null", "not readable", '{"envelope": "' + "x" * 40_000 + '"}'])
async def test_a_stranger_may_only_ask(world, message):
    from nullion.phone_store import room_of

    socket = await world.http.ws_connect(f"{SERVER}/meet/{room_of(world.store.installation()[1])}")
    await socket.receive()
    await socket.send_str(message)
    assert (await socket.receive(timeout=10)).type is aiohttp.WSMsgType.CLOSE and socket.close_code == 1008


async def restart_server(world, *options, state="wrangler"):
    await world.stop_app()
    await world.stop_server()
    await world.start_server(*options, state=state)


async def told(world, room):
    """What a phone hears that isn't let in today."""
    socket = await world.http.ws_connect(room)
    message = await socket.receive_json(timeout=10)
    assert (await socket.receive(timeout=10)).type is aiohttp.WSMsgType.CLOSE
    return message


async def test_strangers_use_up_only_what_is_theirs(world):
    from nullion.phone_store import room_of

    room = f"{SERVER}/meet/{room_of(world.store.installation()[1])}"
    await restart_server(world, "--var", "STRANGERS:4", state="strangers")
    await world.start_app()
    page = await world.phone(script=NO_DIRECT_WAY, state="Connected through Cloudflare")
    for _ in range(4):
        socket = await world.http.ws_connect(room)
        assert "mac" in await socket.receive_json(timeout=10)
        await socket.close()
    assert await told(world, room) == {"full": "today"}
    await say(page, "plain still here")                  # Who was accepted goes on, and so does the computer.
    await expect(page.locator(".msg.bot strong", has_text="still here")).to_have_count(1)
    assert world.app.link.online
    await page.context.close()
    await restart_server(world)
    await world.start_app()


async def test_the_total_limit_closes_the_door_and_direct_connections_go_on(world):
    from nullion.phone_store import room_of

    room = f"{SERVER}/meet/{room_of(world.store.installation()[1])}"
    page = await world.phone()
    code = world.store.pairing_address(SERVER, "admin")
    await world.stop_server()
    await world.start_server("--var", "DAILY_TOTAL:0")
    assert await told(world, room) == {"full": "everyone"}
    assert await refused(world, room, Authorization=f"Bearer {world.store.installation()[1]}") == 429
    await say(page, "plain without the server")
    await expect(page.locator(".msg.bot strong", has_text="without the server")).to_have_count(1)
    new = await (await world.browser.new_context()).new_page()
    await world.enter(new, code)
    await expect(new.locator("#pair-status")).to_contain_text("limit for today", timeout=20000)
    await new.context.close()
    await page.context.close()
    await restart_server(world, "--var", "DAILY_TOTAL:100", state="total")      # One network gets five of them, so two connections.
    room = f"{SERVER}/meet/{'1' * 64}"
    for _ in range(2):
        socket = await world.http.ws_connect(room)
        assert await socket.receive_json(timeout=10) == {"mac": False}
        await socket.close()
    assert await told(world, room) == {"full": "today"}
    await world.stop_server()                           # It is saved, so a pause doesn't start it anew.
    await world.start_server("--var", "DAILY_TOTAL:100", state="total")
    assert await told(world, room) == {"full": "today"}
    await world.stop_server()
    await world.start_server()
    await world.start_app()


async def test_a_computer_cannot_send_what_it_likes(world):
    from nullion.phone_store import room_of

    token = "z" * 43
    room, headers = f"{SERVER}/meet/{room_of(token)}", {"Authorization": f"Bearer {token}"}
    for message in ({"other": 1}, {"to": "x", "sealed": "x", "envelope": {}}):
        socket = await world.http.ws_connect(room, headers=headers)
        await socket.send_json(message)
        assert (await socket.receive(timeout=10)).type is aiohttp.WSMsgType.CLOSE and socket.close_code == 1008
    await restart_server(world, "--var", "DAILY_TOTAL:100", state="stopped")        # Five for one network.
    socket = await world.http.ws_connect(room, headers=headers)
    for _ in range(20):                  # Then it pays for the next ones.
        await socket.send_json({"to": "nobody", "envelope": {"sealed": "x"}})

    async def closed():
        if not socket.closed:
            try:
                await socket.send_json({"to": "nobody", "envelope": {"sealed": "x"}})
                await socket.receive(timeout=0.2)
            except (asyncio.TimeoutError, ConnectionError):
                pass
        return socket.closed
    await until(closed, 20)
    assert socket.close_code == 4008 and await refused(world, room, **headers) == 429
    await restart_server(world)
    await world.start_app()


async def test_nothing_arrives_from_somebody_who_ignores_the_close(world):
    from nullion.phone_store import room_of

    token = "q" * 43
    room = f"{SERVER}/meet/{room_of(token)}"
    mac = await world.http.ws_connect(room, headers={"Authorization": f"Bearer {token}"})
    phone = await world.http.ws_connect(room, autoclose=False)
    for number in range(10):
        await phone.send_json({"envelope": {"number": number}})
    while (await phone.receive(timeout=10)).type is not aiohttp.WSMsgType.CLOSE:
        pass
    for number in range(10, 40):
        try:
            await phone.send_json({"envelope": {"number": number}})
        except ConnectionError:
            break
        await asyncio.sleep(0.05)
    got = []
    try:
        while True:
            message = await mac.receive_json(timeout=3)
            got += [message["envelope"]["number"]] if "envelope" in message else []
    except asyncio.TimeoutError:
        pass
    assert got == [0, 1, 2]
    await mac.close()


async def test_phones_that_nobody_accepts_have_to_go(world):
    from nullion.phone_store import room_of

    room = f"{SERVER}/meet/{room_of(world.store.installation()[1])}"
    crowd = [await world.http.ws_connect(room) for _ in range(8)]
    page = await world.phone()           # The room is full of strangers, and still a real phone gets in.
    for socket in crowd:
        async def closed(socket=socket):
            message = await socket.receive(timeout=40)
            return message.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED)
        await until(closed, 45)
    await expect(page.locator("#state")).to_have_text("Connected")
    await page.context.close()


async def test_a_moved_computer_leaves_the_old_place(world):
    from nullion.phone_store import room_of

    page = await world.phone()
    old = room_of(world.store.installation()[1])
    await world.stop_app()
    world.store.move("n" * 43)
    await world.start_app()
    await page.reload()
    await expect(page.locator("#offline")).to_contain_text("offline", timeout=60000)
    assert room_of(world.store.installation()[1]) != old
    await page.context.close()
    page = await world.phone()           # With a new code it works again.
    await page.context.close()


async def test_without_a_direct_way_everything_goes_sealed_through_the_server(world):
    page = await world.phone(script=NO_DIRECT_WAY, state="Connected through Cloudflare")
    await say(page, "plain secret words")
    await expect(page.locator(".msg.bot strong", has_text="secret words")).to_have_count(1)
    await say(page, "long")
    await expect(page.locator(".msg.bot").last).to_contain_text(re.compile(r"Zürich 𝄞 end$"))
    frames = page.frames_sent + page.frames_got
    assert sum("sealed" in json.loads(frame) for frame in frames) > 4
    assert not [frame for frame in frames if "secret" in frame or "Zürich" in frame]
    # The computer comes back after a break, and so does the phone.
    await world.stop_app()
    await world.start_app()
    await say(page, "plain after the break")
    await expect(page.locator(".msg.bot strong", has_text="after the break")).to_have_count(1, timeout=60000)
    await page.context.close()


async def test_an_offer_with_sound_never_reaches_aiortc(world, monkeypatch):
    from nullion import phone_link

    made, real = [], phone_link.RTCPeerConnection
    monkeypatch.setattr(phone_link, "RTCPeerConnection", lambda *options: made.append(1) or real(*options))
    page = await world.phone(script=OFFERS_SOUND, state="Connected through Cloudflare")
    assert not made
    await page.context.close()
    page = await world.phone()                             # The same without sound is a direct connection.
    assert made
    await page.context.close()


async def test_a_repeated_or_changed_sealed_message_ends_the_connection(world):
    from cryptography.hazmat.primitives.asymmetric import ec

    from nullion.phone_envelopes import envelope_key, load_private_key, new_private_key, public_text, seal, session_key, unseal
    from nullion.phone_store import room_of

    mac, token = world.store.installation()
    own, short = load_private_key(new_private_key()), ec.generate_private_key(ec.SECP256R1())
    phone = public_text(own)
    world.store.pair(world.store.pairing_address(SERVER, "admin").rsplit(".", 1)[1], phone, "Test")
    socket = await world.http.ws_connect(f"{SERVER}/meet/{room_of(token)}")
    key = envelope_key(own, public_text(mac), "signal")
    await socket.send_json({"envelope": {"kind": "session", "phone": phone, "sealed": seal(
        key, {"id": "1", "key": public_text(short)}, b"phone>mac")}})
    while "envelope" not in (answer := await socket.receive_json(timeout=10)):
        pass
    theirs = unseal(key, answer["envelope"]["sealed"], b"mac>phone")["key"]
    session = envelope_key(short, theirs, f"session {public_text(short)}.{theirs}")
    first = seal(session, {"p": '.{"t":"ping"}'}, b"phone>mac 0")
    await socket.send_json({"sealed": first})
    pong = await socket.receive_json(timeout=10)
    assert unseal(session, pong["sealed"], b"mac>phone 0") == {"p": '.{"t": "pong"}'}
    await socket.send_json({"sealed": first})

    async def ended():
        return not any(way.phone == phone for way in world.app.link.ways.values())
    await until(ended)
    assert not world.app.link.channels[phone].is_open
    await socket.close()
    assert session_key(short, phone) is not None


async def test_the_daily_limit_holds_and_other_rooms_can_be_closed(world):
    await restart_server(world, state="daily")           # Nothing was used here yet, and the computer becomes known.
    await world.start_app()
    await restart_server(world, "--var", "DAILY_MB:0.05", "--var", "NO_NEW_ROOMS:1", state="daily")
    from nullion.phone_history import start_new_chat
    start_new_chat(world.runtime, world.store, "admin")         # The long chat of the other tests would use it all up.
    await world.start_app()
    page = await world.phone(script=NO_DIRECT_WAY, state="Connected through Cloudflare")
    await say(page, "long")
    await expect(page.locator("#offline")).to_contain_text("limit", timeout=30000)
    await page.context.close()
    direct = await world.phone()         # A direct connection has no limit.
    await expect(direct.locator("#state")).to_have_text("Connected")
    await direct.context.close()
    from nullion.phone_store import room_of
    assert await refused(world, f"{SERVER}/meet/{room_of('y' * 43)}", Authorization=f"Bearer {'y' * 43}") == 503
    await restart_server(world)
    await world.start_app()


async def test_the_settings_page_starts_the_app_and_pairs_a_phone(world, tmp_path, monkeypatch):
    """The whole way of a person: switch on, read what the server sees, show the code, scan it. The phone app is a program of its own here."""
    from nullion import chat_store
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _web_app

    kept = chat_store._store
    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "home" / ".env"))
    monkeypatch.setenv("NULLION_PHONE_ENABLED", "false")
    monkeypatch.setenv("NULLION_PHONE_SERVER", SERVER)
    (tmp_path / "home").mkdir()
    (tmp_path / "home" / ".env").write_text(f"NULLION_PHONE_SERVER={SERVER}\n")
    (tmp_path / "home" / ".env").chmod(0o600)
    chat_store._store = None
    try:
        with _UvicornThread(_web_app(tmp_path)[0], _free_port()) as web:
            page = await (await world.browser.new_context(viewport={"width": 1100, "height": 900})).new_page()
            await page.goto(web.base_url)
            await page.evaluate("openSettings()")
            await page.locator('.snav-btn[data-tab="phone"]').click()
            await expect(page.locator("#phone-status")).to_have_text("Off")
            await expect(page.locator("#phone-privacy")).to_contain_text("can’t read")
            await expect(page.locator("#phone-pair-panel")).to_be_hidden()
            await page.locator(".toggle-switch:has(#phone-enabled)").click()
            await expect(page.locator("#phone-status")).to_have_text("Ready", timeout=60000)
            await page.locator("#phone-pair-btn").click()
            shot = await page.locator("#phone-code-picture svg").screenshot()
            phone = await (await world.browser.new_context(viewport={"width": 390, "height": 844})).new_page()
            await phone.goto(SERVER)
            await world.enter(phone, await phone.evaluate(READ_PICTURE, list(shot)))
            await expect(phone.locator("#state")).to_have_text("Connected", timeout=20000)
            await expect(page.locator("#phone-list .row")).to_have_count(1, timeout=10000)
            await expect(page.locator("#phone-code")).to_be_hidden()
            await page.locator("#phone-list button").click()
            await page.locator("#confirm-ok").click()
            await expect(phone.locator("#pair-status")).to_contain_text("removed", timeout=20000)
            await page.locator(".toggle-switch:has(#phone-enabled)").click()
            await expect(page.locator("#phone-status")).to_have_text("Off", timeout=40000)
            await phone.context.close()
            await page.context.close()
    finally:
        chat_store._store = kept


# ── A reply to one message ───────────────────────────────────────────────────
PULL = """(node, by) => {
    const box = node.getBoundingClientRect(), at = by => [new Touch({identifier: 1, target: node, clientX: box.right - 30 + by, clientY: box.top + 12})];
    const send = (kind, touches) => node.dispatchEvent(new TouchEvent(kind, {bubbles: true, cancelable: true, touches}));
    send('touchstart', at(0));
    for (let i = 1; i <= 8; i++) send('touchmove', at(by * i / 8));
    send('touchend', []);
}"""
HOLD = PULL.replace("for (let i = 1; i <= 8; i++) send('touchmove', at(by * i / 8));", "await new Promise(done => setTimeout(done, 600));").replace("(node, by)", "async (node, by)")


async def test_a_swiped_message_is_quoted_and_nullion_knows_which_one(world):
    page = await world.phone(has_touch=True)
    await new_chat(page)
    for words in ("plain red apples", "plain blue plums", "plain green pears"):
        await say(page, words)
        await expect(page.locator(".msg.bot[data-id]").last).to_contain_text(words, timeout=20000)
    first = page.locator(".msg.bot[data-id]", has_text="red apples")
    await first.evaluate(PULL, -20)                     # Not far enough.
    await expect(page.locator("#reply")).to_be_hidden()
    await first.evaluate(PULL, 90)                      # The other way.
    await expect(page.locator("#reply")).to_be_hidden()
    await first.evaluate(PULL, -90)
    await expect(page.locator("#reply-to")).to_have_text("plain red apples")      # Without the question above the answer.
    await expect(page.locator("#input")).to_be_focused()
    before = len(world.model.got)
    await say(page, "plain why that")
    await expect(page.locator("#reply")).to_be_hidden()
    sent = page.locator(".msg.user", has_text="plain why that")
    await expect(sent.locator(".question")).to_have_text("plain red apples")
    await expect(page.locator(".msg.bot[data-id]").last).to_contain_text("plain why that", timeout=20000)
    # The question above that answer is what was asked, not what was quoted.
    await expect(page.locator(".msg.bot[data-id]").last.locator(".question")).to_have_count(0)
    got = world.model.got[before]
    assert "red apples" in got and "blue plums" not in got and "green pears" not in got
    [row] = world.saved("plain why that", role="user")
    assert row["text"] == "plain why that" and row["metadata"]["reply_to"]["role"] == "bot"
    await page.reload()
    await expect(sent.locator(".question")).to_have_text("plain red apples", timeout=40000)
    await sent.locator(".question").click()
    await expect(first).to_have_class(re.compile("found"))
    await page.context.close()


async def test_a_message_that_is_held_can_be_replied_to_or_copied(world):
    page = await world.phone(has_touch=True)
    await page.context.grant_permissions(["clipboard-read", "clipboard-write"], origin=SERVER)
    await new_chat(page)
    await say(page, "plain warm bread")
    answer = page.locator(".msg.bot[data-id]").last
    await expect(answer).to_contain_text("warm bread", timeout=20000)
    await answer.evaluate(HOLD, 0)
    await page.get_by_role("button", name="Copy", exact=True).click()
    await expect(page.locator("#note")).to_have_text("Copied.")
    assert await page.evaluate("navigator.clipboard.readText()") == "plain warm bread"
    await page.locator(".msg.user").evaluate(HOLD, 0)
    await page.locator("#sheet").get_by_role("button", name="Reply", exact=True).click()
    await expect(page.locator("#reply-to")).to_have_text("plain warm bread")
    # Selecting ends with a touch somewhere else, also after touches inside the message.
    await answer.evaluate(HOLD, 0)
    await page.get_by_role("button", name="Select text").click()
    assert "plain warm bread" in await page.evaluate("getSelection().toString()")
    touch = "node => node.dispatchEvent(new TouchEvent('touchstart', {bubbles: true, touches: [new Touch({identifier: 1, target: node, clientX: 9, clientY: 9})]}))"
    await answer.evaluate(touch)
    await expect(answer).to_have_class(re.compile("selectable"))
    await page.locator("header.bar").first.evaluate(touch)
    await expect(answer).not_to_have_class(re.compile("selectable"))
    await page.click("#no-reply")
    await expect(page.locator("#reply")).to_be_hidden()
    await say(page, "plain cold milk")
    await expect(page.locator(".msg.user", has_text="cold milk").locator(".question")).to_have_count(0)
    await page.context.close()


TIMES = "() => [...document.querySelectorAll('#messages .msg')].map(m => { const t = m.querySelector('[data-time]'); return t && t.dataset.time; })"


async def test_every_message_shows_when_it_came(world):
    """In the phone's own time zone and way of writing it, also for a report that came long before the page opened."""
    from nullion.chat_store import get_chat_store

    page = await world.phone(locale="en-US", timezone_id="America/New_York")
    await new_chat(page)
    chat, saved = world.store.current_chat("admin"), get_chat_store()
    texts = ("Your report is ready.", "Two jobs ran:\n\n- Mail\n- Calendar", "| Job | State |\n|---|---|\n| Mail | done |", "```\ncode\n```")
    ids = [saved.save_message(chat, "bot", words, is_error=False) for words in texts]
    with saved._connect() as db:
        for number, row in enumerate(ids):
            db.execute("UPDATE messages SET created_at = ? WHERE id = ?", (f"2026-12-30T{12 + number}:05:00+00:00", row))
    await page.reload()
    await until(lambda: _equals(page, TIMES, ["7:05 AM", "8:05 AM", "9:05 AM", "10:05 AM"]), 30)
    corner = """() => [...document.querySelectorAll('#messages .msg')].every(m => { const t = m.querySelector('[data-time]').getBoundingClientRect(), b = m.getBoundingClientRect();
        return t.right <= b.right && t.bottom <= b.bottom && m.scrollWidth <= m.clientWidth + 60; })"""
    assert await page.evaluate(corner)
    assert "7:05" not in await page.locator(".msg.bot").first.inner_text()
    await say(page, "plain what time")
    # The person's own message has its time at once, also before the computer has it.
    await expect(page.locator(".msg.user [data-time]")).to_have_attribute("data-time", re.compile(r"^\d+:\d\d [AP]M$"))
    await page.context.close()
    other = await world.phone(locale="de-DE", timezone_id="Europe/Berlin")
    await until(lambda: _equals(other, "() => (" + TIMES + ")().slice(0, 2)", ["13:05", "14:05"]), 30)
    await other.context.close()


async def test_a_reply_to_a_very_old_message_opens_it(world):
    from nullion.chat_store import get_chat_store

    page = await world.phone(has_touch=True)
    await new_chat(page)
    chat, saved = world.store.current_chat("admin"), get_chat_store()
    old = saved.save_message(chat, "bot", "The boat leaves from pier 7.", is_error=False)
    for i in range(150):
        saved.save_message(chat, "bot", f"Notice {i}", is_error=False)
    request = "phone:very-old"
    before = len(world.model.got)
    await world.app._say("", "admin",
                         {"id": request, "text": "plain from where", "reply": old})
    assert "pier 7" in world.model.got[before] and "Notice 149" not in world.model.got[before]
    sent = page.locator(".msg.user", has_text="plain from where")
    await expect(sent.locator(".question")).to_have_text("The boat leaves from pier 7.", timeout=20000)
    await sent.locator(".question").click()
    await expect(page.locator("#reader .msg").first).to_contain_text("pier 7", timeout=20000)
    await page.locator("[data-close=reader]").click()
    # Read later from another chat, the quote still leads to the message of its own chat.
    await new_chat(page)
    await page.click("#open-history")
    await page.locator("#chats .row").first.click()
    await page.locator("#reader .question", has_text="pier 7").click(timeout=20000)
    await expect(page.locator("#reader .msg").first).to_contain_text("pier 7", timeout=20000)
    await page.context.close()


async def test_a_reply_to_a_photo_has_the_photo_and_other_chats_stay_closed(world, tmp_path):
    from nullion.chat_store import get_chat_store

    source = tmp_path / "cat.png"
    source.write_bytes((SOURCES / "public" / "icon.png").read_bytes())
    chat, saved = world.store.current_chat("admin"), get_chat_store()
    kept = world.store.keep_file("admin", source, chat)
    photo = saved.save_message(chat, "user", "A photo.", is_error=False, metadata={"phone_files": [kept]})
    elsewhere = saved.save_message("web:private", "bot", "The code is 4711.", is_error=False)
    before = len(world.model.got)
    await world.app._say("", "admin", {"id": "phone:about-photo", "text": "plain which animal", "reply": photo})
    assert "cat.png" in world.model.got[before]
    before = len(world.model.got)
    await world.app._say("", "admin", {"id": "phone:foreign", "text": "plain which code", "reply": elsewhere})
    assert "4711" not in world.model.got[before]
    [row] = world.saved("plain which code", role="user")
    assert "reply_to" not in row["metadata"]

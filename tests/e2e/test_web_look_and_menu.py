"""The menu, the light and dark setting and the clickable options, in a real page on a real store."""

from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from tests.e2e.test_number_pick_starts_at_once import CID, FORM, chat  # noqa: F401
from tests.e2e.test_quoted_reply_review_and_cleanup import call
from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page, _open_panel, _web_app

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="set NULLION_RUN_E2E=1")


def test_menu_opens_one_part_at_a_time_and_works_on_a_phone(tmp_path) -> None:
    from playwright.sync_api import expect

    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            panel = page.locator("#dash-panel")
            expect(panel).to_be_hidden()
            _open_panel(page, "skills")
            expect(page.locator("#skills-list")).to_be_visible()
            _open_panel(page, "scheduled")
            expect(page.locator("#skills-list")).to_be_hidden()
            expect(page.locator("#crons-tab-list")).to_be_visible()
            _open_panel(page, "scheduled")  # A second click keeps it open.
            expect(page.locator("#crons-tab-list")).to_be_visible()
            _open_panel(page, "chat")
            expect(panel).to_be_hidden()

            page.set_viewport_size({"width": 390, "height": 844})
            expect(page.locator("#sidebar")).to_be_hidden()
            page.locator("#menu-btn").click()
            _open_panel(page, "memory")
            expect(page.locator("#sidebar")).to_be_hidden()
            expect(page.locator("#memory-list")).to_be_visible()
            panel.locator(".page-back").click()
            expect(panel).to_be_hidden()
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_every_part_is_a_page_beside_the_menu_and_leads_back_to_the_chat(tmp_path) -> None:
    from playwright.sync_api import expect

    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            places = set()
            page.set_viewport_size({"width": 1280, "height": 844})
            for view in ("history", "attention", "tasks", "scheduled", "trackers", "memory", "skills", "control", "health", "settings"):
                _open_panel(page, view)
                shown = page.locator(".page:visible")
                expect(shown).to_have_count(1)
                expect(page.locator(f"#sidebar [data-view='{view}']")).to_have_attribute("aria-pressed", "true")
                expect(page.locator("#sidebar [aria-pressed='true']")).to_have_count(1)
                box = shown.bounding_box()
                places.add(tuple(round(box[side]) for side in ("x", "y", "width", "height")))
                assert not page.evaluate("document.getElementById('chat-panel').contains(document.activeElement)")
                if view in ("history", "health"):
                    page.keyboard.press("Escape")
                else:
                    shown.locator(".page-back").click()
                expect(page.locator(".page:visible")).to_have_count(0)
            assert len(places) == 1, places

            # A question on top of a page closes first, and the page stays.
            page.locator("#settings-btn").click()
            page.locator("#cfg-data-dir").fill("/tmp/ailleurs")
            _open_panel(page, "memory")
            expect(page.locator("#confirm-overlay")).to_be_visible()
            page.keyboard.press("Escape")
            expect(page.locator("#confirm-overlay")).to_be_hidden()
            expect(page.locator("#settings-overlay")).to_be_visible()
            expect(page.locator("#cfg-data-dir")).to_have_value("/tmp/ailleurs")
            _open_panel(page, "memory")
            page.locator("#confirm-ok").click()
            expect(page.locator("#memory-list")).to_be_visible()
            expect(page.locator("#settings-overlay")).to_be_hidden()

            _open_panel(page, "tasks")
            page.locator("#composer-archive-btn").click()
            page.locator("#confirm-ok").click()
            expect(page.locator(".page:visible")).to_have_count(0)
            page.locator("#user-input").fill("bonjour")
            expect(page.locator("#user-input")).to_have_value("bonjour")
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_a_job_made_elsewhere_shows_on_opening_and_typed_values_stay(tmp_path) -> None:
    from playwright.sync_api import expect

    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            make = """name => fetch('/api/crons', {method: 'POST', headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({name, schedule: '0 9 * * *', task: 'Rapport', enabled: true})}).then(r => r.json())"""
            _open_panel(page, "scheduled")
            _open_panel(page, "chat")
            assert page.evaluate(make, "L'été")["ok"]
            _open_panel(page, "scheduled")
            row = page.locator(".cron-row", has_text="L'été")
            row.locator("summary", has_text="Details").click()
            row.locator("summary", has_text="Tell me when it fails").click()
            row.locator("input[type=number]").fill("7")
            _open_panel(page, "chat")
            assert page.evaluate(make, "報告")["ok"]
            _open_panel(page, "scheduled")
            expect(page.locator(".cron-row")).to_have_count(2)
            expect(row.locator("input[type=number]")).to_be_visible()
            expect(row.locator("input[type=number]")).to_have_value("7")
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_a_saved_chat_with_quotes_in_its_title_can_be_opened_and_deleted(tmp_path) -> None:
    from playwright.sync_api import expect

    app, _runtime, _registry = _web_app(tmp_path)
    title = """What's "this" <b>');alert(1)//"""
    chat_id = f"web:{uuid4().hex}"
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.on("dialog", lambda dialog: (errors.append(dialog.message), dialog.dismiss()))
            page.evaluate("""async ([id, text]) => {
                const send = (path, body) => fetch(`/api/chat/history/${encodeURIComponent(id)}/${path}`, {
                    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
                await send('message', {role: 'user', text});
                await send('archive', {});
            }""", [chat_id, title])
            _open_panel(page, "history")
            row = page.locator(".hist-row", has_text=title)
            row.locator(".hist-info").click()
            expect(page.locator(".history-restored-sep strong")).to_have_text(title)
            expect(page.locator("#messages .msg.user")).to_contain_text(title)
            _open_panel(page, "history")
            row.get_by_role("button", name="Delete").click()
            page.locator("#confirm-ok").click()
            expect(row).to_have_count(0)
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_light_or_dark_is_kept_and_needs_no_save(tmp_path) -> None:
    from playwright.sync_api import expect

    app, _runtime, _registry = _web_app(tmp_path)
    background = "getComputedStyle(document.body).backgroundColor"
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.emulate_media(color_scheme="light")
            light = page.evaluate(background)
            page.locator("#settings-btn").click()
            page.locator("[data-theme-choice='dark']").click()
            dark = page.evaluate(background)
            assert dark != light
            assert page.evaluate("settingsHaveUnsavedChanges()") is False
            page.reload(wait_until="domcontentloaded")
            assert page.evaluate(background) == dark
            page.locator("#settings-btn").click()
            expect(page.locator("[data-theme-choice='dark']")).to_have_attribute("aria-pressed", "true")
            page.locator("[data-theme-choice='']").click()
            assert page.evaluate(background) == light
            page.emulate_media(color_scheme="dark")
            assert page.evaluate(background) == dark
            assert not errors
        finally:
            browser.close()
            playwright.stop()


@pytest.mark.parametrize("case", ["one answer", "two came while the page was closed", "two come after it opened"])
def test_saved_options_can_be_clicked_until_the_next_message(tmp_path, case) -> None:
    from playwright.sync_api import expect

    from nullion.chat_store import get_chat_store

    app, runtime, _registry = _web_app(tmp_path)
    conversation = f"web:{uuid4().hex}"  # The saved chats outlive one test.
    if case != "one answer":  # The page saved only the questions.
        for turn_id, question in (("t0", "musées"), ("t1", "hôtels")):
            get_chat_store().save_message(conversation, "user", question, metadata={"runtime_turn_id": turn_id})
        runtime.store.add_conversation_event({
            "conversation_id": conversation, "event_type": "conversation.chat_turn", "turn_id": "t0",
            "history_state": "terminal",
            "created_at": datetime.now(timezone.utc).isoformat(), "user_message": "musées",
            "assistant_reply": "Un musée.\n\n1. Billets\n2. Horaires",
            "tool_results": [], "numbered_choices": ["Billets", "Horaires"],
        })
    reply = "Deux hôtels.\n\n1. Un fait\n2. Un autre\n\nEt ensuite ?\n\n1. Réserver le premier\n2. 他のホテル"
    runtime.store.add_conversation_event({
        "conversation_id": conversation, "event_type": "conversation.chat_turn", "turn_id": "t1",
        "history_state": "terminal",
        "created_at": datetime.now(timezone.utc).isoformat(), "user_message": "hôtels", "assistant_reply": reply,
        "tool_results": [], "numbered_choices": ["Réserver le premier", "他のホテル"],
    })
    if case != "two come after it opened":  # The history takes them from the file. Otherwise the page asks for them.
        runtime.checkpoint(force=True)
    sent = []

    def configure(page):
        page.add_init_script(
            f"localStorage.setItem('nullion_chat_restore_suppressed','true');localStorage.setItem('nullion_conv_id','{conversation}')")
        page.on("websocket", lambda socket: socket.on("framesent", lambda frame: sent.append(frame)))

    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url, configure_page=configure)
        try:
            options = page.locator(".choice-list > li")
            # Once as fetched and once as saved. The older answer is there too, above it and without options.
            for _ in range(2):
                expect(options).to_have_text([re.compile("Réserver le premier$"), re.compile("他のホテル$")], timeout=10000)
                expect(page.locator(".msg.bot .bubble ol")).to_have_count(2 if case == "one answer" else 3)
                expect(page.locator(".msg.bot .bubble").last).to_contain_text("Deux hôtels")
                page.wait_for_function("() => _pendingTerminalReplyRecoveries.size === 0")
                page.wait_for_timeout(500)
                page.reload(wait_until="domcontentloaded")
            expect(options).to_have_count(2, timeout=10000)
            page.locator("#user-input").fill("mon brouillon")
            page.locator("#composer-mode").select_option("build")
            page.locator("#file-input").set_input_files(
                {"name": "notes.txt", "mimeType": "text/plain", "buffer": b"later"})
            expect(page.locator("#attachments-bar")).to_contain_text("notes.txt")
            options.nth(1).click()
            expect(page.locator(".msg.user .bubble").last).to_have_text(re.compile(r"^2"))
            expect(page.locator(".choice-list")).to_have_count(0)
            for _ in range(100):
                if sent:
                    break
                page.wait_for_timeout(50)
            message = json.loads(sent[-1])
            assert (message["text"], message["attachments"]) == ("2", [])
            expect(page.locator("#user-input")).to_have_value("mon brouillon")
            expect(page.locator("#composer-mode")).to_have_value("build")
            expect(page.locator("#attachments-bar")).to_contain_text("notes.txt")
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_a_table_with_many_columns_scrolls_on_a_phone_instead_of_growing_tall(tmp_path) -> None:
    from playwright.sync_api import expect

    app, _runtime, _registry = _web_app(tmp_path)
    names = " | ".join(f"Spalte {number}" for number in range(1, 8))
    cells = " | ".join(["12"] * 6 + ["Standard für lange Unterlagen in vielen Ländern"])
    table = f"| {names} |\n|{'---|' * 7}\n| {cells} |"
    small = "| | A | B |\n|---|---|---|\n| 早餐 | Für zwei Personen bis elf Uhr | Kostet extra, ein Café ist nebenan |"
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            expect(page.locator("#messages .msg.bot")).to_have_count(1)  # The greeting ends the start, which clears the chat.
            page.set_viewport_size({"width": 390, "height": 844})
            link, word = "https://example.com/" + "ein/langer/weg/" * 6, "Donaudampfschifffahrtsgesellschaftskapitänsmütze"
            long = [f"| Name | Link | Wort |\n|---|---|---|\n| 一 | {link} | {word} |",
                    f"| Name | A | B | Link | Wort | Ende |\n|{'---|' * 6}\n| 一 | 1 | 2 | {link} | {word} | 終 |"]
            page.evaluate("texts => texts.forEach(text => addMessage('bot', text))", [table, small, *long])
            wide, narrow, *others = page.locator(".message-table-wrap").all()
            size = "box => ({shown: box.clientWidth, whole: box.scrollWidth})"
            line = page.locator(".message-table tbody td").first.evaluate("cell => parseFloat(getComputedStyle(cell).lineHeight)")
            text = wide.locator("tbody td").last.evaluate(
                "cell => {const r = document.createRange(); r.selectNodeContents(cell); return r.getBoundingClientRect().height}")
            assert text < 3 * line
            assert wide.evaluate(size)["whole"] > wide.evaluate(size)["shown"]
            for box in others:
                assert box.evaluate("box => [...box.querySelectorAll('td')].every(cell => cell.scrollWidth <= cell.clientWidth)")
            assert narrow.evaluate(size)["whole"] == narrow.evaluate(size)["shown"]
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_all_channels_and_settings_fit_a_phone(tmp_path) -> None:
    from playwright.sync_api import expect

    from nullion.chat_store import get_chat_store

    app, _runtime, _registry = _web_app(tmp_path)
    get_chat_store().save_message(f"web:{uuid4().hex}", "user", "مرحبا")  # The calendar needs a channel with messages.
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.set_viewport_size({"width": 390, "height": 844})
            page.evaluate("openAllHistory()")
            days = page.locator("#allhist-cal-days")
            expect(days).to_contain_text("28")
            # Every week shows, and the way back stays on top.
            assert page.locator("#allhist-calendar-col").evaluate("box => box.scrollHeight <= box.clientHeight + 1")
            expect(days.locator(":scope > *").last).to_be_in_viewport()
            page.locator("#history-overlay .page-back").click()
            expect(page.locator("#history-overlay")).to_be_hidden()

            page.evaluate("openSettings()")
            text, choice = page.locator("#tab-general .feat-row:has(> #cfg-browser-backend) .feat-info"), page.locator("#cfg-browser-backend")
            expect(choice).to_be_attached()
            choice.scroll_into_view_if_needed()
            assert text.bounding_box()["y"] + text.bounding_box()["height"] <= choice.bounding_box()["y"]
            assert text.bounding_box()["width"] > 250
            # A section opens at its top, however far down the last one was.
            pane = page.locator("#settings-overlay .modal-body")
            assert pane.evaluate("box => box.scrollTop") > 0
            page.locator('.snav-btn[data-tab="security"]').click()
            assert pane.evaluate("box => [box.scrollTop, box.scrollHeight > box.clientHeight]") == [0, True]
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_the_menu_bar_address_shows_what_waits_for_a_yes(tmp_path) -> None:
    from playwright.sync_api import expect

    from nullion.approvals import create_approval_request

    app, runtime, _registry = _web_app(tmp_path)
    request = create_approval_request(
        requested_by="web:look-approvals", action="use_tool", resource="email_send",
        request_kind="capability_grant", context={"tool_name": "email_send"})
    runtime.store.add_approval_request(request)
    card = f'#attention-body .approval-panel-card[data-approval-id="{request.approval_id}"]'
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url + "/#approvals")
        try:
            expect(page.locator(card)).to_be_visible(timeout=10000)
            page.evaluate("openPanel('chat'); location.hash = ''")
            expect(page.locator("#attention-overlay")).to_be_hidden()
            page.evaluate("location.hash = '#approvals'")
            expect(page.locator(card)).to_be_visible()
            # Before the first status is here, the window doesn't claim that nothing waits.
            assert page.evaluate(
                "() => { openPanel('chat'); _lastDashboardData = {}; openAttentionItems();"
                " return document.getElementById('attention-body').textContent; }") == "Loading…"
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_the_address_from_setup_opens_settings_and_the_page_keeps_working(tmp_path) -> None:
    from playwright.sync_api import expect

    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url + "/#setup")
        try:
            expect(page.locator("#tab-setup")).to_be_visible(timeout=10000)
            _open_panel(page, "chat")
            page.locator("#user-input").fill("/help")
            page.locator("#user-input").press("Enter")
            expect(page.locator("#messages .msg.user .bubble").filter(has_text="/help")).to_be_visible()
            expect(page.locator("#messages .msg.bot .bubble").last).to_contain_text("/status", timeout=10000)
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_a_live_answer_brings_its_own_options_and_ends_the_old_ones(chat) -> None:  # noqa: F811
    from playwright.sync_api import expect

    from nullion.chat_store import get_chat_store

    before = chat.first("Teeläden", "https://tee.test/")
    for role, words in (("user", before["user_message"]), ("bot", before["assistant_reply"])):  # As a page saves them.
        get_chat_store().save_message(CID, role, words, metadata={"runtime_turn_id": before["turn_id"]})

    def script(step, _options):
        if step == 0:
            return call("request_tool_scope", {
                "capabilities": ["browser"], "tool_names": ["browser_read_pages"],
                "required_tool_names": ["browser_read_pages"], "initial_public_pages": ["https://tee.test/perle"],
                "required_outcomes": [{"id": "seats", "kind": "fact", "description": "Sitzplätze", "required": True}]})
        return call(FORM, {
            "headline": "Perle", "answer": "Perle hat zwölf Sitzplätze. [P1]",
            "outcomes": [{"id": "seats", "complete": True,
                          "evidence": [{"page": "P1", "quote": "Perle hat zwölf Sitzplätze"}]}],
            "next_steps": {"question": "Was noch?", "options": ["Preise", "道順"]}})

    def configure(page):
        page.add_init_script(
            f"localStorage.removeItem('nullion_chat_restore_suppressed');localStorage.setItem('nullion_conv_id','{CID}')")

    with _UvicornThread(chat.make_app(), _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url, configure_page=configure)
        try:
            options = page.locator(".choice-list > li")
            expect(options).to_have_text(
                [re.compile(re.escape(label) + "$") for label in before["numbered_choices"]], timeout=10000)
            chat.script, chat.start = script, len(chat.requests)
            page.locator(".choice-number").first.click()
            expect(options).to_have_text([re.compile("Preise$"), re.compile("道順$")], timeout=20000)
            expect(page.locator(".choice-list")).to_have_count(1)
            assert (chat.last()["user_message"], chat.last()["numbered_choices"]) == ("1", ["Preise", "道順"])
            assert not chat.effects and not errors
        finally:
            browser.close()
            playwright.stop()


def test_the_time_stands_beside_short_words_and_short_options_share_a_row(tmp_path) -> None:
    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.locator("#messages > .msg").wait_for()
            page.set_viewport_size({"width": 1100, "height": 800})
            page.evaluate("""() => {
                document.getElementById('messages').innerHTML = '';
                const show = (role, text) => { const bubble = _origAddMessage(role, text); ensureBubbleTimestamp(bubble); return bubble; };
                show('user', 'شكرا');
                offerChoices(show('bot', 'الأول\\n\\nالثاني\\n\\n1. نعم\\n2. لا\\n3. ' + 'ربما '.repeat(60)), ['a', 'b', 'c']);
            }""")
            box = lambda selector, at=0: page.locator("#messages " + selector).nth(at).bounding_box()
            short, time = box(".msg.user .bubble"), box(".msg.user .message-time")
            assert short["height"] < 50 and short["y"] < time["y"] < short["y"] + short["height"] - 10
            assert box(".message-gap")["height"] == 11
            rows = [box(".choice-list > li", at) for at in range(3)]
            # The edge of an option can be seen on the answer, light and dark.
            for theme in ("light", "dark"):
                page.evaluate("theme => setTheme(theme)", theme)
                page.wait_for_timeout(300)
                colors = page.locator(".choice-list > li").first.evaluate(
                    "row => [getComputedStyle(row).borderTopColor, getComputedStyle(row.closest('.bubble')).backgroundColor]")
                assert _contrast(*colors) >= 3, (theme, colors)
            assert rows[0]["y"] == rows[1]["y"] < rows[2]["y"] and rows[0]["height"] < 40
            answer, time = box(".msg.bot .bubble"), box(".msg.bot .message-time")
            for part in (*rows, time):  # Nothing sticks out, and the time is below the options.
                assert part["x"] >= answer["x"] and part["x"] + part["width"] <= answer["x"] + answer["width"]
            assert rows[2]["y"] + rows[2]["height"] <= time["y"]
            page.locator(".msg.bot .bubble").hover()
            reply = box(".msg.bot .reply-btn")
            assert reply["x"] + reply["width"] <= time["x"] + time["width"]
            # The title of a notice has a line of its own.
            title, text = page.evaluate("""() => {
                const notice = updateBubbleWithNotice(_origAddMessage('bot', ''), 'عنوان', 'نص');
                const body = document.createRange();
                body.selectNodeContents(notice.querySelector('.notice-title').nextSibling);
                return [notice.querySelector('.notice-title').getBoundingClientRect().bottom, body.getBoundingClientRect().top];
            }""")
            assert text >= title - 2
            assert errors == []
        finally:
            browser.close()
            playwright.stop()


def test_an_old_chat_keeps_the_space_between_its_paragraphs(tmp_path) -> None:
    from playwright.sync_api import expect

    from nullion.chat_store import get_chat_store

    app, _runtime, _registry = _web_app(tmp_path)
    chat = f"web:{uuid4().hex}"
    get_chat_store().save_message(chat, "bot", "الأول\n\nالثاني")
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.evaluate("openAllHistory()")
            page.evaluate("chat => _loadAhMessages(chat, null)", chat)
            gap = page.locator("#allhist-messages .message-gap")
            expect(gap).to_have_count(1)
            assert gap.evaluate("gap => gap.offsetHeight") == 11
            assert errors == []
        finally:
            browser.close()
            playwright.stop()


def _contrast(*colors: str) -> float:
    def light(color):
        parts = [int(part) / 255 for part in re.findall(r"\d+", color)[:3]]
        return sum(share * (part / 12.92 if part <= .04 else ((part + .055) / 1.055) ** 2.4)
                   for share, part in zip((.2126, .7152, .0722), parts))
    low, high = sorted(map(light, colors))
    return (high + .05) / (low + .05)


# The same forms as for the phone app: what is written, and the names that begin a further entry.
ENTRIES = {
    "Zwei Hotels:\n\n**Haus Eins**\nAb 119 $.\n\n- **Lage:** Mitte\n- **Preis:** 119 $\n\n[a.example](https://a.example/)\n\n**Haus Zwei**\n\n- **Lage:** Nord\n\n[b.example](https://b.example/)": ["Haus Eins", "Haus Zwei"],
    "### Eins\nText\n\n### Zwei\nText": ["Zwei"],
    "1. **Eins**\n   Text\n2. **Zwei**\n   Text": ["Zwei"],
    "1. **Eins** (nah)\n   - Lage\n2. **Zwei** (fern)\n   - Lage": ["Zwei"],
    "- **Eins**\n  Text\n- **Zwei**\n  Text": ["Zwei"],
    "[**Eins**](https://a.example/)\nText\n\n🏨 [**Zwei**](https://b.example/)\nText": ["Zwei"],
    "- **Lage:** Mitte\n- **Preis:** 119 $": [],
    "**Hinweis:** ein Satz.\n\n**Tipp:** noch ein Satz.": [],
    "1. Eins\n2. Zwei": [],
    "1. **Eins**\n2. **Zwei**": [],
}


def test_each_entry_of_a_list_stands_apart(tmp_path) -> None:
    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            for words, names in ENTRIES.items():
                # Every line of words with the free space above it. The usual space between lines is part of both.
                found = page.evaluate("""words => {
                    const bubble = _origAddMessage('bot', words), rows = [];
                    const walk = document.createTreeWalker(bubble, NodeFilter.SHOW_TEXT);
                    while (walk.nextNode()) {
                        if (!walk.currentNode.data.trim()) continue;
                        const range = document.createRange();
                        range.selectNodeContents(walk.currentNode);
                        const { top, bottom } = range.getBoundingClientRect();
                        if (!rows.length || top > rows.at(-1).top + 5) rows.push({ text: '', top, bottom });
                        rows.at(-1).text += walk.currentNode.data;
                    }
                    bubble.closest('.msg').remove();
                    return rows.map((row, at) => [row.text, at ? row.top - rows[at - 1].bottom : 0]);
                }""", words)
                apart = [text for text, space in found if space >= 18]
                assert len(apart) == len(names) and all(name in text for name, text in zip(names, apart)), (words, found)
                assert all(space <= 22 for _, space in found), (words, found)
            assert errors == []
        finally:
            browser.close()
            playwright.stop()


def test_the_last_words_keep_their_space_above_the_message_box(tmp_path) -> None:
    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.locator("#messages > .msg").wait_for()  # The greeting: loading the saved chat replaces what is there before.
            page.evaluate("() => { for (let n = 0; n < 40; n++) _origAddMessage('bot', 'نص ' + n); scrollMessagesToBottom({ force: true }); }")
            space = """() => Math.round(document.getElementById('input-wrap').getBoundingClientRect().top
                - document.querySelector('#messages > .msg:last-child').getBoundingClientRect().bottom)"""
            field = page.locator("#user-input")
            usual, low = page.evaluate(space), field.bounding_box()["height"]
            assert usual > 0         # Afterwards it can differ by a pixel, because the box has a height like 40.4.
            field.fill("نص\nنص\nنص\nنص")
            page.wait_for_timeout(300)
            assert field.bounding_box()["height"] > low and abs(page.evaluate(space) - usual) <= 1
            field.fill("")
            page.wait_for_timeout(300)
            assert abs(page.evaluate(space) - usual) <= 1
            # Someone who reads further up stays there.
            page.evaluate("document.getElementById('messages').scrollTop = 100")
            page.wait_for_timeout(300)
            field.fill("نص\nنص\nنص\nنص")
            page.wait_for_timeout(300)
            assert page.evaluate("document.getElementById('messages').scrollTop") == 100
            assert errors == []
        finally:
            browser.close()
            playwright.stop()

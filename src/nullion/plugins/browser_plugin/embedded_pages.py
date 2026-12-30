"""Text of pages that are embedded in another page, such as a price table, a calendar or a form.

A page's own text leaves such a box out, although a person sees it as part of the page.
"""
from __future__ import annotations

import asyncio
import logging

from nullion.evidence_alignment import same_publisher

from .browser_observation import ENTRY_NOTE
from .own_pages import find_own_page_refusal

logger = logging.getLogger(__name__)

# Everything together. A page without a box that counts takes none of it.
EMBEDDED_SECONDS = 1.0
MOST_BOXES = 3
MOST_FRAMES = 12
BOX_CHARACTERS = 4000
# The same site embeds its own content in boxes of any readable size. Another site's box is content where it fills a good
# part of the window, or where a visitor can fill in or choose something. An advertisement only offers links, and the usual
# robot check is lower than the smallest box.
_SMALLEST = (200, 80)
_PART_OF_WINDOW = 1 / 3
# How long a smaller box of another site may take to show that it can be used.
_USABLE_SECONDS = 0.3

_PLACE = """el => {
    const box = el.getBoundingClientRect();
    const shown = !el.closest('[hidden],[inert],[aria-hidden="true" i]')
        && el.checkVisibility({opacityProperty: true, visibilityProperty: true});
    return {shown, width: box.width, height: box.height, part: Math.min(box.width, innerWidth) * Math.min(box.height, innerHeight) / (innerWidth * innerHeight)};
}"""

_TEXT = """() => {
    const textOf = value => String(value || '').replace(/\\s+/g, ' ').trim();
""" + ENTRY_NOTE + """
    const squash = value => value.toLowerCase().replace(/\\s+/g, '');
    const seen = new Map();
    // The line through a text can come from any element around it.
    const crossed = el => {
        if (!el) return false;
        if (!seen.has(el)) seen.set(el, getComputedStyle(el).textDecorationLine.includes('line-through') || crossed(el.parentElement));
        return seen.get(el);
    };
    const parts = [], last = new Map();
    const walker = document.createTreeWalker(document.body || document, NodeFilter.SHOW_TEXT);
    while (walker.nextNode() && parts.length < 5000) {
        const around = walker.currentNode.parentElement, text = squash(walker.currentNode.data);
        if (!text || !around?.getClientRects().length) continue;
        const entry = around.closest(entryTag);
        if (entry) last.set(entry, parts.length);
        parts.push({text, shown: textOf(walker.currentNode.data), crossed: crossed(around),
                    closed: !!around.closest('[aria-disabled="true" i],:disabled')});
    }
    // Often only a part of a line is meant, such as the old price of an offer or some days of a week.
    const marked = (own, kind, words) => {
        const those = own.filter(part => part[kind]);
        return !those.length ? '' : ` [${words}${those.length < own.length ? ': ' + those.map(part => part.shown).join(', ') : ''}]`;
    };
    const lines = [];
    let at = 0;
    for (const line of (document.body?.innerText || '').split('\\n').map(textOf).filter(Boolean)) {
        const from = at;
        let rest = squash(line);
        // Text and rendered lines follow the same order. A line that does not match gets no mark.
        const next = parts.slice(at, at + 20).findIndex(part => rest.startsWith(part.text));
        if (next > 0) at += next;
        const first = at;
        while (rest && at < parts.length && rest.startsWith(parts[at].text)) rest = rest.slice(parts[at++].text.length);
        const own = rest ? [] : parts.slice(first, at);
        lines.push(line + marked(own, 'crossed', 'crossed out') + marked(own, 'closed', 'marked as not available'));
        for (const [entry, end] of last) {
            if (end < from || end >= at) continue;
            const note = entryNote(entry);
            if (note) lines.push('[marked on the page: ' + note + ']');
        }
    }
    const count = selector => [...document.querySelectorAll(selector)].filter(el => el.getClientRects().length).length;
    const usable = count('input:not([type="hidden" i],[type="submit" i],[type="button" i],[type="image" i]),select,textarea,'
        + '[role="combobox"],[role="spinbutton"],[role="gridcell"],[role="radio"]') > 0
        || count('button,[role="button"],input[type="submit" i],input[type="button" i]') > 2;
    return {url: location.href, usable, title: textOf(document.title).slice(0, 120), lines};
}"""


async def embedded_text(page, allowed, empty=None):
    """The text of the boxes that count, to stand after the page's own text, and how many characters of them are missing.

    Something is missing when a box is long, late or one too many. Its page then can't prove that something is not there.
    `allowed` answers for an address like for any other page. `empty` keeps the boxes that showed nothing in time,
    so a visit that reads its page again after each step waits for them only once.
    """
    from playwright.async_api import Error as PlaywrightError

    frames = page.main_frame.child_frames[:MOST_FRAMES]
    if not frames:
        return "", 0
    empty, found, counting = set() if empty is None else empty, {}, None
    try:
        async with asyncio.timeout(EMBEDDED_SECONDS):
            counting = [(frame, kind) for frame, kind in zip(frames, await asyncio.gather(
                *(_kind(page, frame, allowed) for frame in frames))) if kind]
            # Boxes that surely count come first, so that others cannot take their places.
            counting.sort(key=lambda row: row[1][0] == "if_usable")
            await asyncio.gather(*(_read(frame, *kind, empty, found) for frame, kind in counting[:MOST_BOXES]))
    except (TimeoutError, PlaywrightError):
        pass  # What was read by then stays.
    except Exception:
        # The page itself was read. A box never takes that away.
        logger.debug("Embedded pages could not be read", exc_info=True)
    # Without an answer for every box in time, one of them can have counted.
    late = 1 if counting is None else sum(frame not in found for frame, (kind, _) in counting if kind == "content")
    texts = dict(found[frame] for frame in frames if frame in found)
    return "".join("\n\n" + text for text in texts), late + sum(texts.values())


async def _kind(page, frame, allowed):
    """"content", or "if_usable" for a smaller box of another site, with the address that was checked. None: not read."""
    from playwright.async_api import Error as PlaywrightError

    url = frame.url
    if not url.startswith(("http://", "https://")):
        return None
    try:
        place = await (await frame.frame_element()).evaluate(_PLACE)
    except PlaywrightError:
        return None
    if not place["shown"] or place["width"] < _SMALLEST[0] or place["height"] < _SMALLEST[1]:
        return None
    if not await allowed(url) or await find_own_page_refusal(url):
        return None
    return "content" if place["part"] >= _PART_OF_WINDOW or same_publisher(page.url, url) else "if_usable", url


async def _read(frame, kind, url, empty, found):
    from playwright.async_api import Error as PlaywrightError

    known_empty = url in empty
    empty.add(url)
    deadline = asyncio.get_running_loop().time() + (_USABLE_SECONDS if kind == "if_usable" else EMBEDDED_SECONDS)
    while True:
        try:
            read = await frame.evaluate(_TEXT)
        except PlaywrightError:
            return
        if read["url"].split("#")[0] != url.split("#")[0]:
            return  # Another page than the one that was allowed.
        if read["lines"] and (kind == "content" or read["usable"]):
            break
        if known_empty or asyncio.get_running_loop().time() >= deadline:
            return
        await asyncio.sleep(0.1)
    empty.discard(url)
    text = "\n".join(read["lines"])
    title = f' "{read["title"]}"' if read["title"] else ""
    missing = max(0, len(text) - BOX_CHARACTERS)
    cut = "\n[the rest of this box is not shown here]" if missing else ""
    found[frame] = f"[Box inside this page{title}, from {url.split('?')[0]}]\n{text[:BOX_CHARACTERS]}{cut}", missing

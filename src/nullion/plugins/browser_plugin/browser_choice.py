"""Set a field that offers choices: type, wait, pick the one match, and check what the page kept.

The model names a field and a value. This module owns the steps between them, so
the outcome does not depend on how a model reads a half-open suggestion list.
"""
from __future__ import annotations

import asyncio
import re
import time
import unicodedata

from .browser_observation import CONTROL_DOM
from .crawl4ai_navigation import ACTION_CONTEXT, NavigationStep

MAX_TYPED_TEXTS = 5
CHOICE_SECONDS = 9
# How long a list without a match can still be the answer to the text before this one.
OLD_LIST_SECONDS = 2.5
STEADY_SECONDS = 0.6

_LIVE_CHOICES = """({target, typed, previous}) => {
""" + CONTROL_DOM + ACTION_CONTEXT + """
    const field = activeControl();
    if (!field || !field.matches('input,textarea')) return null;
    const same = currentControl(field, target);
    const owner = comboOwner(field);
    const list = owner.matches('[role="combobox"]') || field.matches('[aria-autocomplete="list"],[aria-autocomplete="both"]');
    if (!list || !actionControl(field) || !(same || (editable(field) && field.value === typed))) return null;
    const linked = controlledRoots(field, owner);
    const groups = linked.declared ? linked.roots
        : [...field.getRootNode().querySelectorAll(popupSelector)]
            .filter(root => owner.contains(root) || !previous.includes(controlId(root)));
    const options = [], seen = new Set();
    for (const root of groups.filter(visiblePopup)) for (const el of controlNodes(root, choiceSelector)) {
        const name = actionName(el);
        if (!name || seen.has(el)) continue;
        seen.add(el);
        options.push({target: markControl(el).id, name: name.slice(0, 200)});
    }
    return {target: markControl(field).id, moved: !same, options: options.slice(0, 60)};
}"""

# The page may have moved typing to a temporary input. The field the model named is the one that counts.
_FIELD_AFTER = """targets => {
""" + CONTROL_DOM + """
    const field = targets.map(controlById).find(el => el && el.getClientRects().length && el.matches('input,textarea'));
    return field ? (field.value || '').slice(0, 200) : null;
}"""


def _normal(text):
    return unicodedata.normalize("NFKC", str(text)).casefold()


def _words(text):
    return re.findall(r"\w+", _normal(text))


def _written_without_spaces(word):
    return unicodedata.name(word[0], "").split(" ")[0] in {
        "CJK", "HIRAGANA", "KATAKANA", "HANGUL", "THAI", "LAO", "KHMER", "MYANMAR"}


def _offers(option, text):
    """Whether the option carries every word of the text. Scripts without spaces match inside a word."""
    name, words = _normal(option), set(_words(option))
    wanted = _words(text)
    return bool(wanted) and all(word in words or (_written_without_spaces(word) and word in name) for word in wanted)


def matching_choice(options, texts):
    """The one option a supplied text identifies. Several matches are not a choice, even with the same name."""
    for text in texts:
        matches = [row for row in options if _offers(row["name"], text)]
        exact = [row for row in matches if _words(row["name"]) == _words(text)]
        if len(exact) == 1 or len(matches) == 1:
            return (exact or matches)[0]
    return None


def texts_to_type(supplied):
    """The supplied texts, then shorter forms of the first: its bracketed part, then fewer trailing words."""
    first = supplied[0]
    shorter = [part for part in re.findall(r"[(\[（［]([^()\[\]（）［］]+)[)\]）］]", first)]
    words = re.sub(r"[(\[（［][^()\[\]（）［］]*[)\]）］]", " ", first).split()
    shorter += [" ".join(words[:count]) for count in range(len(words), 0, -1)]
    return list(dict.fromkeys(text.strip() for text in [*supplied, *shorter] if text.strip()))[:MAX_TYPED_TEXTS]


async def _choices_for(page, target, text, supplied, previous, deadline, requesting):
    """The field's list for this text, and whether it has settled.

    A site answers after a moment. Until then it shows its earlier list, and the new one can
    arrive in parts. So a list counts once it has stayed the same for a while and no request
    is open. One that has not changed since the text was typed counts early only for a match.
    """
    async def look(target):
        return await page.evaluate(_LIVE_CHOICES, {"target": target, "typed": text, "previous": previous})

    def names(live):
        return [row["name"] for row in live["options"]]

    live = await look(target)
    if live is None or not live["options"]:
        return live, True
    first, since = names(live), time.monotonic()
    quiet = since
    end = min(deadline, since + OLD_LIST_SECONDS)
    while (now := time.monotonic()) < end:
        if requesting():
            quiet = now  # The page still has to draw an answer that has just arrived.
        if now - max(since, quiet) >= STEADY_SECONDS and live["options"] and (
                names(live) != first or matching_choice(live["options"], supplied)):
            break
        await asyncio.sleep(0.1)
        latest = await look(live["target"])
        if latest is None:
            return None, True
        if names(latest) != names(live):
            since = time.monotonic()
        live = latest
    # The list from before is no answer while the site still works on one.
    return live, time.monotonic() - since >= STEADY_SECONDS and (names(live) != first or not requesting())


async def settle_choice(page, action, previous, *, act, wait, requesting=lambda: False):
    """Finish a fill whose text is already typed. None means the field offers no list.

    ``act`` runs one checked browser action. ``wait`` waits for suggestions.
    ``requesting`` tells whether the page still waits for data.
    A shorter form is typed only while the field offers nothing at all, and only
    the supplied texts can identify a choice. Anything else goes back to the model.
    """
    supplied, texts = list(action.arguments), texts_to_type(action.arguments)
    target, tried, position, repeated = action.target, [], 0, False
    deadline = time.monotonic() + CHOICE_SECONDS
    offered = []
    while True:
        text = texts[position]
        await wait(target, text)
        live, settled = await _choices_for(page, target, text, supplied, previous, deadline, requesting)
        if live is None:
            # An ordinary field, or one that accepted the text and closed by itself.
            return {"status": "accepted_typed_text", "typed": text} if tried else None
        target = live["target"]
        if text not in tried:
            tried.append(text)
        if live["options"]:
            offered = live["options"]
            if settled and (row := matching_choice(offered, supplied)):
                return await _pick(page, row, offered, target, action.target, supplied, tried, previous, act=act, wait=wait)
        if time.monotonic() >= deadline:
            break
        if live["moved"] and not live["options"] and not repeated:
            repeated = True  # The page moved the text to another input. Its own typing starts the list.
        else:
            position += 1
            if position >= len(texts) or (live["options"] and texts[position] not in supplied):
                break
        await act(NavigationStep(target=target, method="fill", arguments=[texts[position]]))
    if not offered and tried[-1] != supplied[0]:
        # Nothing was offered for any form. Leave the text that was asked for.
        await act(NavigationStep(target=target, method="fill", arguments=[supplied[0]]))
    return {"status": "several_choices_or_no_match" if offered else "no_choices_offered", "tried": tried,
            "offered": [row["name"][:100] for row in offered[:12]],
            "next": ("Nothing is chosen yet. Click the right option, or fill this field again with its exact name or code."
                     if offered else
                     "Nothing is chosen yet, and typing alone may not set this field. Try its short name or code.")}


async def _pick(page, row, offered, target, named, supplied, tried, previous, *, act, wait):
    picked, earlier = [], {option["name"] for option in offered}
    for _ in range(2):
        picked.append(row["name"][:140])
        await act(NavigationStep(target=row["target"], method="click"))
        await wait(target, supplied[0])
        live = await page.evaluate(_LIVE_CHOICES, {"target": target, "typed": supplied[0], "previous": previous})
        remaining = [option for option in (live or {}).get("options", ()) if option["target"] != row["target"]]
        # Choosing a place can open a second list, such as the stations near it.
        # A list that only stayed open offers nothing new.
        following = matching_choice([option for option in remaining if option["name"] not in earlier], supplied)
        if following is None or following["name"][:140] in picked:
            break
        row = following
    return {"status": "chosen", "tried": tried, "picked": picked,
            "field_shows": await page.evaluate(_FIELD_AFTER, [named, target]),
            **({"still_offered": [option["name"][:100] for option in remaining[:12]]} if remaining else {})}

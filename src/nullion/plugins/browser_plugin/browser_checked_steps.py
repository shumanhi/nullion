"""Several browser steps from one decision, each with a change that code checks on the page.

The model names later controls by their ID, or in words when an earlier step has yet to show them. Nothing here
presses, types or decides what is safe: every step still goes through the worker's own checks, one at a time.
"""
from __future__ import annotations

import asyncio
from hashlib import blake2b
import os
import re
import time
import unicodedata
from typing import Literal
from urllib.parse import urlsplit

from pydantic import Field, model_validator

from .crawl4ai_navigation import MAX_FOLLOW_UPS, NavigationControls, NavigationStep, TargetUnavailable, follow_up_blocker

# How long the page can take to show the expected change or the next control.
CHECK_SECONDS = 3
# The page changed in other words than the model expected, and no planned step depends on them.
WORDS_SECONDS = 1
MAX_SURPRISES = 20
ANY_CHANGE = "something_changed"
GUIDANCE = (
    " Plan every step that is already clear, up to the one whose result you need to read. A control that an earlier step "
    "will show, such as a day in a calendar or the button that closes a panel, can go in then: give its words in control "
    "instead of a target. Say in expect what each step should change. The steps stop at the first one that turns out "
    "differently, and you see the page as it is then. Never plan past the opening of another page.")


def checked_steps_enabled():
    return os.environ.get("NULLION_BROWSER_CHECKED_STEPS", "").strip().lower() in {"1", "true", "on"}


class CheckedStep(NavigationStep):
    target: str | None = Field(default=None, description="Exact target from the current action list.")
    control: str | None = Field(default=None, min_length=1, max_length=140,
        description="Only for a control that is not in the list yet: its words as this site will show them, such as "
        "a full date. Leave out words you are not sure of.")
    within: str | None = Field(default=None, min_length=1, max_length=140,
        description="With control: words of the heading or row it belongs to, if several can have the same name.")
    expect: Literal["opens", "set", "shows"] | None = Field(default=None,
        description="opens: new controls appear. set: a control now holds or shows a new value or state. "
        "shows: new text appears on the page.")
    expect_words: str | None = Field(default=None, min_length=1, max_length=140,
        description="Words that are new in that control, value or text. For set, give the value the field will then show.")

    @model_validator(mode="after")
    def one_control(self):
        if bool(self.target) == bool(self.control):
            raise ValueError("Give either a listed target or the words of a control that is not listed yet.")
        return self


class CheckedAction(CheckedStep):
    target: str = Field(description="Exact target from the current action list. Control indexes identify evidence only.")
    then: list[CheckedStep] = Field(default_factory=list, max_length=MAX_FOLLOW_UPS,
        description="The further steps, in order. Each runs only after the step before it did what it should.")


class CheckedControls(NavigationControls):
    def __init__(self, offered):
        self.offered = offered
        self.schema = CheckedAction.model_json_schema() if offered else {}
        if offered:
            self.schema["properties"]["target"]["enum"] = list(offered)
            for name in ("control", "within"):
                self.schema["properties"].pop(name)  # The first step is always on a listed control.

    def resolve(self, value):
        if value.get("target") not in self.offered:
            raise TargetUnavailable
        steps = value.get("then")
        if isinstance(steps, list):
            known = []
            for step in steps:
                if isinstance(step, dict) and step.get("target"):
                    if step["target"] in self.offered:
                        step = {key: part for key, part in step.items() if key not in {"control", "within"}}
                        step["target"] = self.offered[step["target"]]
                    elif step.get("control"):
                        step = {key: part for key, part in step.items() if key != "target"}
                    else:
                        break  # Nothing after an unknown ID was grounded in this list.
                known.append(step)
            value = {**value, "then": known}
        first = {key: part for key, part in value.items() if key not in {"control", "within"}}
        return CheckedAction.model_validate({**first, "target": self.offered[value["target"]]})


def _words(text):
    return re.findall(r"\w+", unicodedata.normalize("NFKC", str(text or "")).casefold())


def _holds(text, wanted):
    """The wanted words, whole and next to each other. So 8 is not found in 18, nor "not selected" by "selected not"."""
    have, wanted = _words(text), _words(wanted)
    return bool(wanted) and any(have[at:at + len(wanted)] == wanted for at in range(len(have) - len(wanted) + 1))


def _same_page(before, after):
    """The same document at the same path. A form may write its choices into the rest of the address."""
    old, new = urlsplit(before["url"]), urlsplit(after["url"])
    return (old.scheme, old.netloc, old.path) == (new.scheme, new.netloc, new.path) and (
        not before["actions"] or bool({row["target"] for row in before["actions"]} & {row["target"] for row in after["actions"]}))


def _named(listed, after, step):
    """The one control that fits the words, or why there is none. Several that fit are never guessed between.

    ``listed`` is the page the model chose from. A control that was on it is used only by its exact name, because the
    words of a new one, such as Room 1, can also be part of an old one, such as Remove room 1.
    """
    wanted = _words(step.control)
    rows = [row for row in after["actions"]
            if (row["local"] or not after["scope"]) and (step.method != "fill" or row.get("editable"))
            and (not step.within or _holds(row.get("under"), step.within) or _holds((row.get("record") or (None, ""))[1], step.within))]
    shown = {row["target"] for row in listed["actions"]}
    found = [row for row in rows if _words(row["name"]) == wanted]
    dated = any(map(str.isdigit, step.control)) and any(map(str.isalpha, step.control))
    if not found and (len(wanted) > 1 or dated):
        # One word alone, such as Search, also begins the name of quite different controls. A date can be one word too.
        found = [row for row in rows if row["target"] not in shown and _holds(row["name"], step.control)]
    if len(found) > 1:
        found = [row for row in found if row["target"] not in shown] or found
    if len(found) == 1:
        return found[0]["target"], None
    return None, "several_controls_fit" if found else "control_not_found"


def _states(capture):
    """What each control says, holds and whether it is on, by its ID. None means that it has no such state."""
    controls = capture.get("controls") or []
    states = {}
    for row in capture["actions"]:
        index = row.get("control_index")
        held = controls[index] if index is not None and index < len(controls) else {}
        # Only the action list says which controls can be on. In a browser every input has a checked property, text fields too.
        marks = [mark for mark in (row.get("checked"), row.get("active")) if mark is not None]
        states[row["target"]] = {
            "name": row["name"], "value": held.get("value"),
            "on": "true" in marks if marks else None}
    return states


def _was_set(old, new, words):
    """A choice is set only if it is on afterwards. Anything else needs a new name or value, with the words new in it."""
    if old["on"] is not None or new["on"] is not None:
        return bool(new["on"]) and not old["on"] and (not words or _holds(new["name"], words) or _holds(new["value"], words))
    return any(new[key] != old[key] and (not words or _holds(new[key], words) and not _holds(old[key], words)) for key in ("name", "value"))


def _changed(before, after):
    def view(capture):
        return capture["text"], _states(capture), {row["target"]: row.get("expanded") for row in capture["actions"]}
    return view(before) != view(after)


def _without_effect(step, old, new):
    """The step's own control shows that it did not work: the field kept its value, or the choice is not on."""
    if old is None or new is None:
        return False  # A menu row or a day often goes away once it is taken.
    if step.method == "fill":
        return new["value"] is not None and new["value"] == old["value"] and new["name"] == old["name"]
    return bool(old["on"]) or new["on"] is False


def _took(step, new, choice):
    """The field took what the model asked for first, however the site then shows it."""
    asked = step.arguments[0] if step.method == "fill" and step.arguments else None
    if not _words(asked):
        return False
    if _holds(step.expect_words, asked):
        asked = step.expect_words  # It typed San Jose and expects San Jose, CA. The short text alone proves nothing.
    if choice and choice.get("status") != "accepted_typed_text":
        return choice.get("status") == "chosen" and any(_holds(text, asked) for text in choice.get("picked") or [])
    return new is not None and _words(new["value"]) == _words(asked)


def expected_change(step, before, after, choice=None):
    """What became of the change this step should make. None means that nothing was expected.

    seen is True, False, or "something_changed": the page did change, but not in the words the model expected, or it
    expected none. False needs a fact: nothing on the page changed, or the control itself shows no effect.
    """
    if step.expect is None:
        return None
    words = step.expect_words
    changed = ANY_CHANGE if _changed(before, after) else False
    old, new = _states(before), _states(after)
    mine = old.get(step.target), new.get(step.target)
    if step.expect == "set":
        shown = {"before": mine[0], "after": mine[1]} if all(mine) else {}
        if _took(step, mine[1], choice) or all(mine) and mine[1]["on"] and not mine[0]["on"]:
            return {"seen": True, **shown}
        for target in (new if words else [step.target]):
            if target in old and target in new and _was_set(old[target], new[target], words):
                return {"seen": True, "before": old[target], "after": new[target]}
        return {"seen": False if _without_effect(step, *mine) else changed, **shown}
    if step.expect == "opens":
        shown = {row["target"] for row in before["actions"]}
        texts = [row["name"] for row in after["actions"] if row["target"] not in shown]
    else:
        # Line by line, so that words of two separate texts are never read as one.
        lines = set(before["text"].splitlines())
        texts = [line for line in after["text"].splitlines() if line.strip() and line not in lines]
    if words and any(_holds(text, words) for text in texts):
        return {"seen": True}
    return {"seen": changed}


def _next_depends_on_it(step, target, before, after, result):
    """The expected words are missing, and nothing else shows that the page is where the next step needs it.

    A control that only this step brought is such a sign. One that was there before, even as a new copy, is not: the
    calendar can still show the old month. Nor is any, if the control of this step now holds something else.
    """
    if not step.expect_words or result is None or result["seen"] != ANY_CHANGE:
        return False
    if step.expect == "set" and "after" in result:
        return True
    name = next((_words(row["name"]) for row in after["actions"] if row["target"] == target), None)
    return any(row["target"] == target or _words(row["name"]) == name for row in before["actions"])


def next_step(step, following, before, after, listed, choice=None):
    """The following step on its live control, or why the steps end here. ``listed`` is the page the model chose from."""
    if not _same_page(before, after):
        return None, "page_changed"
    result = expected_change(step, before, after, choice)
    if result is not None and result["seen"] is False:
        return None, "expected_change_not_seen"
    if following.control:
        target, reason = _named(listed, after, following)
        following = following if reason else following.model_copy(update={"target": target})
    else:
        # The address of the same page can change with each choice. The control itself has to be as the model saw it,
        # and nothing that opened since may still be over it.
        reason = follow_up_blocker({**listed, "url": after["url"]}, after, following)
    if reason is None and _next_depends_on_it(step, following.target, before, after, result):
        reason = "expected_change_not_seen"
    return (None, reason) if reason else (following, None)


async def settled(step, following, before, after, capture, listed, choice=None):
    """Read the page again for a moment while it does not yet show what the step should change."""
    started = time.monotonic()
    while (waited := time.monotonic() - started) < CHECK_SECONDS and _same_page(before, after):
        if following is not None:
            if next_step(step, following, before, after, listed, choice)[1] not in {"expected_change_not_seen", "control_not_found"}:
                break
        else:
            result = expected_change(step, before, after, choice)
            if result is None or result["seen"] is True or (
                    result["seen"] and (not step.expect_words or waited >= WORDS_SECONDS)):
                break
        await asyncio.sleep(0.3)
        after = await capture(after)
    return after


def step_receipt(step, pressed, result):
    """What one step really used, for the model. Words can fit a control it did not mean."""
    return {"did": step.method, "on": pressed[1] if pressed else None,
            **({"asked_for": step.control} if step.control else {}),
            **({"expected_change": {"expected": " ".join(filter(None, (step.expect, step.expect_words))), **result}} if result else {})}


class CheckCount:
    """How the checks turned out. For the trial only.

    No words of the page or the task are kept. A short name can still be guessed from its key, so this never goes into
    the normal records."""
    def __init__(self, performance):
        self.performance, self.surprises, self._stopped = performance, [], None

    def _add(self, name):
        self.performance[name] = self.performance.get(name, 0) + 1

    def planned(self, steps):
        self._add(f"plans_of_{len(steps)}")
        if self._stopped is not None:
            # The same step again means that it had not worked. Anything else means that the check was too strict.
            first = steps[0]
            self._add("failed_check_step_repeated" if (first.target, first.method) == self._stopped else "failed_check_went_on")
            self._stopped = None

    def checked(self, seen):
        self._add({True: "checks_met", False: "checks_failed"}.get(seen, "checks_unclear"))

    def stopped(self, step, reason, following, listed, pressed):
        self._add(f"stopped_{reason}")
        # The same surprise in another run has the same key, unless the name holds a date, price or number that moved on.
        name = pressed[1] if pressed else ""
        if reason in {"control_not_found", "several_controls_fit", "control_changed", "choices_opened"}:
            name = following.control or next((row["name"] for row in listed["actions"] if row["target"] == following.target), "")
        if len(self.surprises) < MAX_SURPRISES:
            self.surprises.append({"why": reason, "did": step.method, "expected": step.expect,
                              "control": blake2b(" ".join(_words(name)).encode(), digest_size=6).hexdigest()})
        if reason == "expected_change_not_seen":
            self._stopped = (step.target, step.method)

    def record(self):
        return {"performance": self.performance, "surprises": self.surprises}

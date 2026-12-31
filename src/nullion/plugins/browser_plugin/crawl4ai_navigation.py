"""Plan from the worker's single Playwright observation of a live page."""
from __future__ import annotations

import json
from itertools import takewhile
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

# This expression is part of the evidence capture. Never rebuild control
# identity from serialized HTML, page text, titles or the order of labels.
ACTION_TARGETS = (
    "a[href],button,input:not([type=hidden]),textarea,summary,"
    "[role=button],[role=link],[role=combobox],[role=option],[role=gridcell],"
    "[role=checkbox],[role=radio],[role=tab],[role=menuitem],[contenteditable=true]"
)
# The press guard judges by the same rule what the worker is offered here, so that both see one control.
PRESSABLE_TEXT = """
    const actionSelector = """ + json.dumps(ACTION_TARGETS) + """;
    // Some lists open an item from plain text. The page itself makes that text reachable by keyboard and shows the hand on it.
    const textSelector = '[tabindex="0"]';
    const pressableText = el => el.matches(textSelector) && !el.matches(actionSelector + ',input,select,textarea,label')
        && getComputedStyle(el).cursor === 'pointer' && !composedClosest(composedParent(el), actionSelector + ',label')
        && !controlNodes(el, actionSelector + ',input,select,textarea,' + textSelector).length && (el.innerText || '').trim().length <= 200;
"""
ACTION_CONTEXT = PRESSABLE_TEXT + """
    const editable = el => (el.matches('textarea') || (el.tagName === 'INPUT' &&
        ['text','search','email','tel','url','number'].includes(el.type))) &&
        el.matches(':read-write') && el.getAttribute('aria-readonly') !== 'true';
    // Such a field takes no typing itself. Pressing it opens a field, a list or a calendar that sets it.
    const opensToSet = el => el.matches('input,textarea') && el.readOnly && !el.disabled
        && (el.matches('textarea') || ['text','search','email','tel','url','number'].includes(el.type));
    const actionName = el => {
        if (!(el.matches(actionSelector) || pressableText(el)) || !actionControl(el)) return '';
        const owner = editable(el) && comboOwner(el);
        return (controlLabel(el) || (owner && owner !== el && controlLabel(owner)) ||
                controlText(el) || el.title || el.placeholder || el.id || '').trim();
    };
"""
ACTION_VIEW = r"""
    const actions = [], sameNames = new Map();
    const rows = document.createElement('div'), groups = new Map();
    const indexes = new Map(nodes.map((el, index) => [el, index]));
    const owned = activePopupRoots(focus);
    for (const el of capturedNodes) {
        const name = actionName(el);
        if (!name) continue;
        const {id, owner} = markControl(el);
        const rect = el.getBoundingClientRect();
        const row = {
            target: id, kind: el.getAttribute('role') || el.tagName.toLowerCase(),
            name: name.slice(0,140), control_index: indexes.get(el),
            local: controlWithin(el,scopeElement) || owned.some(root => controlWithin(el, root)),
            foreground: rect.bottom > 0 && rect.top < innerHeight && rect.right > 0 && rect.left < innerWidth,
        };
        if (el === focus) row.focused = true;
        if (editable(el)) {
            row.editable = true;
            row.empty = el.value === '';
        }
        if (opensToSet(el)) row.read_only = true;
        for (const [key, field] of [['aria-checked','checked'], ['aria-expanded','expanded'],
                                    ['aria-invalid','invalid']])
            if (el.hasAttribute(key)) row[field] = el.getAttribute(key);
        const chosen = chosenMark(el);
        if (chosen) row.active = chosen;
        if (el.matches('input[type=checkbox],input[type=radio]')) row.checked = String(el.checked);
        actions.push(row);
        if (!sameNames.has(name)) sameNames.set(name, []);
        sameNames.get(name).push({el, row});
        if (navigationRecords) {
            if (!owner || !visiblePopup(owner)) continue;
            if (!groups.has(owner)) {
                // Avoid transferring the contents of nested records or controls.
                const context = controlNodes(owner, rowSelector).length ? '' : renderedText(owner,
                    privateOrHidden + ',' + actionSelector + ',select,script,style,noscript', 240, 120, 4);
                const article = context && rows.appendChild(document.createElement('article'));
                if (article) {
                    article.dataset.record = controlId(owner);
                    article.dataset.text = context;
                }
                groups.set(owner, article);
            }
            const article = groups.get(owner);
            if (article) article.appendChild(document.createElement('span')).dataset.target = row.target;
        }
    }
    // Day 16 of two open months has the same name twice, and so do the "Select" links of several formats or fares. Add the
    // first line of the largest block that holds only one of them. For a day this is the month's own heading.
    const headings = new Map();
    const headingOf = (block, brief) => {
        const key = brief ? 'short' : 'long';
        if (!headings.has(block)) headings.set(block, {});
        return headings.get(block)[key] ??= renderedText(block, privateOrHidden + (brief ? ',' + actionSelector : '')
            + ',select,script,style,noscript', 240, brief ? 60 : 90, brief ? 1 : 3).split('\n').filter(Boolean);
    };
    for (const [name, same] of sameNames) {
        if (same.length < 2 || name.length >= 5 && same.length > 40) continue;
        const found = [];
        for (const {el, row} of same) {
            const others = same.map(item => item.el).filter(other => !el.contains(other) && !other.contains(el));
            if (!others.length || !visible(el)) continue;
            let block = null;
            for (let up = el.parentElement; up && !others.some(other => up.contains(other)); up = up.parentElement) block = up;
            if (block) found.push({row, lines: headingOf(block, name.length < 5).filter(line => line !== name)});
        }
        // A badge such as "New" stands above many of them. The first line that only this one has tells it apart.
        for (const {row, lines} of found) {
            const own = lines.find(line => found.every(other => other.row === row || !other.lines.includes(line)));
            const heading = name.length < 5 ? lines[0] : own;
            if (heading) row.under = heading.slice(0, 80);
        }
    }
"""


MAX_FOLLOW_UPS = 5


class TargetUnavailable(ValueError):
    """The proposed ID is outside the offered controls. Nothing was dispatched."""


class NavigationStep(BaseModel):
    model_config = ConfigDict(extra="forbid")
    target: str = Field(description="Exact target from the current action list. Control indexes identify evidence only.")
    method: Literal["click", "fill", "press", "hover"]
    arguments: list[str] = Field(default_factory=list, max_length=3,
        description="One value for fill or press. Omit for click and hover. For a field that offers choices, such as a "
        "place or station, give the full name first, then a short name or code for the same thing, such as its airport "
        "or station code. The field is typed, matched to its list and chosen in this one step.")

    @model_validator(mode="after")
    def action_arguments(self):
        if self.method in {"click", "hover"}:
            # The dispatcher ignores these. They cannot distinguish a repeat.
            self.arguments = []
        elif not self.arguments:
            raise ValueError("This action requires one value.")
        elif self.method == "press":
            self.arguments = self.arguments[:1]
        return self


class NavigationAction(NavigationStep):
    then: list[NavigationStep] = Field(default_factory=list, max_length=MAX_FOLLOW_UPS,
        description="Further steps on other controls in this same list, in order, such as the remaining fields of a form. "
        "Each runs only while the page and its control stay as listed. Omit when the next step depends on what this one shows.")


class NavigationControls:
    """One action schema paired with exactly the aliases it offered."""
    def __init__(self, offered):
        self.offered = offered
        self.schema = NavigationAction.model_json_schema() if offered else {}
        if offered:
            for step in (self.schema, self.schema["$defs"]["NavigationStep"]):
                step["properties"]["target"]["enum"] = list(offered)

    def resolve(self, value):
        target = value.get("target")
        if not isinstance(target, str) or target not in self.offered:
            raise TargetUnavailable
        steps = value.get("then")
        if isinstance(steps, list):
            # Nothing after an unknown ID was grounded in this list. Keep the
            # steps before it and let the next capture offer the rest.
            known = list(takewhile(lambda step: not isinstance(step, dict) or step.get("target") in self.offered, steps))
            value = {**value, "then": [{**step, "target": self.offered[step["target"]]} if isinstance(step, dict) else step
                                       for step in known]}
        return NavigationAction.model_validate({**value, "target": self.offered[target]})


def follow_up_blocker(before, after, step):
    """Why the next planned step cannot run on this capture. None means its control is as offered."""
    if before["url"] != after["url"]:
        return "page_changed"
    if set(after["popupIds"]) - set(before["popupIds"]) or (after["scope"] and not before["scope"]):
        return "choices_opened"

    def offered(capture):
        # Focus, scrolling and a value typed elsewhere do not change what the
        # control is. A new name, state or record does.
        return next(({k: v for k, v in row.items() if k not in {"focused", "foreground", "local", "control_index", "empty"}}
                     for row in capture["actions"] if row["target"] == step.target), None)

    control = offered(after)
    return None if control is not None and control == offered(before) else "control_changed"


def navigation_windows(capture):
    """Keep the active surface first and all other observed IDs reachable."""
    from more_itertools import chunked, map_reduce, roundrobin

    groups = [[], []]
    for row in capture["actions"]:
        groups[0 if not capture["scope"] or row["local"] else 1].append(row)
    for group in groups:
        group.sort(key=lambda row: not row["foreground"])
        # A large grid or list must not crowd the other control roles out
        # of the first window. Keep document order within each role.
        size = 220
        if len(group) > size:
            group = roundrobin(*map_reduce(group, lambda row: row.get("kind")).values())
        yield from chunked(group, size)
    if not capture["actions"]:
        yield []


class NavigationPlanner:
    def __init__(self, controls=NavigationControls, guidance=""):
        self._controls, self._guidance = controls, guidance
        self._aliases: dict[str, str] = {}
        self._records: dict[str, str] = {}

    async def plan(self, model, objective, window, *, stalled_actions=()):
        # A stalled action is scoped to the same live node and unchanged
        # capture. Never echo arguments or map by a label or window offset.
        from collections import defaultdict

        stalled = defaultdict(set)
        for signature in stalled_actions:
            if len(signature) == 3:
                node, method, _ = signature
                stalled[node].add(method)
        # Aliases remain stable across reordering. Only the displayed
        # controls of this capture are available for dispatch.
        controls = []
        offered = {}
        displayed = set()
        for row in window:
            node = row["target"]
            target = self._aliases.setdefault(node, f"a{len(self._aliases) + 1}")
            offered[target] = node
            control = {k: v for k, v in row.items() if k not in {"local", "foreground"}}
            if record := control.pop("record", None):
                key, text = record
                if key not in displayed:
                    displayed.add(key)
                    control["record_text"] = text
                control["record_id"] = self._records.setdefault(key, f"r{len(self._records) + 1}")
            if node in stalled:
                control["stalled_methods"] = sorted(stalled[node])
            controls.append({**control, "target": target})
        model.performance["navigation_controls"] = model.performance.get("navigation_controls", 0) + len(controls)
        name, value = await model.choose(
            [{"role": "user", "content": objective},
             {"role": "user", "content": UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START + "\n"
              + json.dumps(controls, ensure_ascii=False, separators=(",", ":")) + "\n"
              + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END}],
            "Choose the next browser action or report the captured outcome. Use an exact target ID from "
            "the current list. When several listed controls are ready, such as the fields of one form and its search "
            "button, put the later steps in then. Fill an editable field directly with the supplied value. No focus click is needed. "
            "Fill a read_only field the same way: it is pressed, and the value goes into the field it opens. "
            "Stalled methods had no observed effect here. "
            "For native dropdowns use select_captured_option with the captured option value. "
            "Filling a field that offers choices also picks the matching one. The receipt's choice says what was picked, "
            "or lists what was offered when nothing was. "
            "When several controls share a name, such as a day number or a link to select, under gives the heading or line each belongs to. "
            "Finish any open picker before using the form behind it. Check the results before reporting." + self._guidance,
            actions=self._controls(offered),
        )
        return value if name == model.action_tool else None

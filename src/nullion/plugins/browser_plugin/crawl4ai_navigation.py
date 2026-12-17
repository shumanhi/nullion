"""Plan from compact Crawl4AI controls on a page already owned by Playwright."""
from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START


_ACTION_TARGETS = (
    "a[href],button,input:not([type=hidden]),textarea,select,summary,"
    "[role=button],[role=link],[role=combobox],[role=option],"
    "[role=checkbox],[role=radio],[role=tab],[role=menuitem],[contenteditable=true]"
)
# Serialize a shallow copy of eligible controls. Never send the page's raw HTML
# (including hidden state, scripts and form values) to the model.
_VISIBLE_CONTROLS = """(elements, attribute) => {
    const controls = [];
    for (const el of elements) {
        if (!el.getClientRects().length || getComputedStyle(el).visibility !== 'visible'
            || el.matches(':disabled') || el.closest('[inert],[aria-hidden=true],[aria-disabled=true]')
            || ['password', 'file'].includes(el.type)
            || /password|one-time-code|cc-/i.test(el.autocomplete || '')) continue;
        const name = el.getAttribute('aria-label')
            || (el.getAttribute('aria-labelledby') || '').split(/\\s+/)
                .map(id => el.ownerDocument.getElementById(id)?.innerText || '').join(' ').trim()
            || [...(el.labels || [])].map(label => label.innerText).join(' ').trim()
            || el.innerText || el.title || el.placeholder || '';
        if (!name.trim() && !el.id) continue;
        const id = String(controls.length + 1);
        el.setAttribute(attribute, id);
        const row = el.ownerDocument.createElement('div');
        row.setAttribute(attribute, id);
        row.setAttribute('data-kind', el.getAttribute('role') || el.tagName.toLowerCase());
        row.setAttribute('data-name', (name || el.id).trim().slice(0, 140));
        for (const key of ['aria-checked', 'aria-expanded', 'aria-selected']) {
            if (el.hasAttribute(key)) row.setAttribute(key, el.getAttribute(key));
        }
        if (el.matches('input[type=checkbox],input[type=radio]')) row.setAttribute('aria-checked', el.checked);
        if (el.matches('select')) {
            row.setAttribute('data-options', JSON.stringify([...el.options].filter(o => !o.matches(':disabled'))
                .slice(0, 60).map(o => o.text.slice(0, 100))));
            row.setAttribute('data-selected', el.selectedOptions[0]?.text.slice(0, 100) || '');
        }
        controls.push(row.outerHTML);
        if (controls.length === 220) break;
    }
    return controls.join('');
}"""


class NavigationAction(BaseModel):
    model_config = ConfigDict(extra="forbid")
    target: int = Field(ge=1)
    method: Literal["click", "selectOptionFromDropdown", "fill", "press", "hover"]
    arguments: list[str] = Field(max_length=1)


class Crawl4AINavigation:
    def __init__(self, page):
        from crawl4ai import JsonCssExtractionStrategy

        self.page = page
        self.attribute = f"data-nullion-action-{uuid4().hex}"
        fields = {
            "target": self.attribute, "kind": "data-kind", "name": "data-name",
            "options": "data-options", "selected": "data-selected",
            "expanded": "aria-expanded", "checked": "aria-checked", "active": "aria-selected",
        }
        self.extractor = JsonCssExtractionStrategy({
            "name": "Visible browser controls", "baseSelector": f"[{self.attribute}]",
            "baseFields": [{"name": name, "type": "attribute", "attribute": attribute}
                           for name, attribute in fields.items()],
            "fields": [],
        })

    async def plan(self, model, objective, scope):
        # Remove the previous observation's markers before assigning current IDs.
        await self.page.locator(f"[{self.attribute}]").evaluate_all(
            "(elements, attribute) => elements.forEach(el => el.removeAttribute(attribute))", self.attribute,
        )
        root = self.page.locator(scope["selector"]).nth(scope["index"]) if scope else self.page
        rendered = await root.locator(_ACTION_TARGETS).evaluate_all(_VISIBLE_CONTROLS, self.attribute)
        controls = await asyncio.to_thread(self.extractor.extract, self.page.url, rendered)
        for control in controls:
            control["target"] = int(control["target"])
            if "options" in control:
                control["options"] = json.loads(control["options"])
        model.performance["navigation_controls"] = model.performance.get("navigation_controls", 0) + len(controls)
        name, value = await model.choose(
            [{"role": "user", "content": objective},
             {"role": "user", "content": UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START + "\n"
              + json.dumps(controls, ensure_ascii=False, separators=(",", ":")) + "\n"
              + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END}],
            "Choose one next browser action or report the captured outcome. Use an exact target ID from "
            "the current list. For a native select, use selectOptionFromDropdown with one exact option label. "
            "Open a custom combobox with click and use its visible option on the next turn.",
            action_schema=NavigationAction.model_json_schema(),
        )
        if name != model.action_tool:
            return None
        action = NavigationAction.model_validate(value)
        if action.target not in {control["target"] for control in controls}:
            return SimpleNamespace(data=[])
        return SimpleNamespace(data=[SimpleNamespace(
            selector=f'[{self.attribute}="{action.target}"]',
            method=action.method,
            arguments=action.arguments,
        )])

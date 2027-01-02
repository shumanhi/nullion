"""Short-lived, tab-local observation of an interactive browser action."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import time
from urllib.parse import urlsplit


DOCUMENT_READY_SECONDS = 3
NEW_VIEW_SECONDS = 5
PRIVATE_CONTROL_SELECTOR = (
    'input[type="password" i], input[type="hidden" i], '
    '[autocomplete~="current-password" i], [autocomplete~="new-password" i], '
    '[autocomplete~="one-time-code" i], input[type="file" i], '
    '[autocomplete^="cc-" i], [autocomplete*=" cc-" i]'
)

# DOM controls can expose strings, numbers (e.g. list items), or complex
# objects. Keep primitive values only and preserve zero without stringifying
# private fields or traversing arbitrary page-owned objects.
CONTROL_VALUE = """node => {
    if (node.matches(""" + json.dumps(PRIVATE_CONTROL_SELECTOR) + """)) return null;
    const value = node.value;
    return ['string','number','boolean'].includes(typeof value) ? String(value) : null;
}"""


# Use the same rendered text for short snapshot excerpts and readiness checks.
# The snapshot excludes controls, but a requested landmark may be on a button.
_DOM_VISIBILITY = """
    const composedParent = node => node.assignedSlot || node.parentElement || node.getRootNode().host;
    const composedClosest = (el, selector) => {
        for (let node = el; node; node = composedParent(node)) {
            if (node.matches(selector)) return node;
        }
        return null;
    };
    const unavailable = '[hidden],[inert],[aria-hidden="true"]';
    const privateOrHidden = unavailable + ',' + """ + json.dumps(PRIVATE_CONTROL_SELECTOR) + """;
    const visiblePopup = el => el.getClientRects().length > 0 && !composedClosest(el, unavailable)
        && getComputedStyle(el).visibility === 'visible'
        && (!el.checkVisibility || el.checkVisibility({opacityProperty:true, visibilityProperty:true}));
"""
# What a read leaves out although it takes up space. An open window, such as a consent notice, makes the page behind it
# unusable: with `inert`, or with aria-hidden on the part that holds the main content. That page is still shown, and its
# text is read, so its links and headings are read as well. Only for reading. What may be pressed is decided elsewhere.
SET_ASIDE = """
  const setAside = node => {
    if (node.closest('[hidden]')) return true;
    const mark = node.closest('[aria-hidden="true" i]');
    return !!mark && !mark.matches('main,[role="main"]') && !mark.querySelector('main,[role="main"],h1');
  };
  // A limited list starts with what can be used, so a closed menu that is only `inert` takes no place from it.
  const usableFirst = nodes => {
    const behind = node => !!node.closest('[inert],[aria-hidden="true" i]');
    return [...nodes.filter(node => !behind(node)), ...nodes.filter(behind)];
  };
"""
# What an entry of a list says about itself only in its markup. Needs textOf.
ENTRY_NOTE = """  // A list can state an entry's condition only in its markup, such as a closed
  // ticket whose reason sits in a data attribute. Report it next to the text.
  const entryNote = (el) => {
    for (const {name, value} of el.attributes) {
      const note = (name === 'title' || name.startsWith('data-')) ? textOf(value) : '';
      // Prose only: separate words, or a script that is written without spaces.
      if (note && note.length <= 160 && !/[{}<>\\[\\]=\\/]/.test(note)
          && (/\\p{L}\\s+\\p{L}/u.test(note) || /[^\\u0000-\\u024F]/.test(note))
          && !textOf(el.innerText).includes(note)) return note;
    }
    return '';
  };
  const entryTag = 'li,tr,[role="listitem"],[role="row"]';
"""

RENDERED_TEXT = """
  const renderedBlock = (body, node) => {
      // Slotted siblings can render under different shadow-root blocks.
      let block = node.assignedSlot || node.parentElement;
      while (block !== body && ['inline', 'contents'].includes(getComputedStyle(block).display)) {
        const container = composedParent(block);
        if (!container) break;
        block = container;
      }
      return block;
  };
  const renderedText = (body, skip, chars=Infinity, nodes=Infinity, linesLimit=Infinity, records=null) => {
    if (!body) return '';
    const textOf = value => value.replace(/\\s+/g, ' ').trim();
    const excerpt = [], blocks = [];
    // Keep the rendered block that produced each line in this capture only.
    const walker = document.createTreeWalker(body, NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT);
    const range = document.createRange();
    const hiddenAncestor = slot => {
      for (let at = slot; at; at = composedParent(at)) {
        const style = getComputedStyle(at);
        if (style.visibility !== 'visible' || style.opacity === '0') return true;
      }
      return false;
    };
    let remaining = chars, previous = null, visited = 0, space = false;
    capture: while (remaining > 0 && ++visited <= nodes && walker.nextNode()) {
      const node = walker.currentNode;
      if (node.nodeType === Node.ELEMENT_NODE) {
        if (node.tagName === 'BR' && !composedClosest(node, skip) && visiblePopup(node)) previous = null;
        continue;
      }
      const parent = node.parentElement;
      if (!parent) continue;
      // A display:none subtree (including scripts) consumes no space between
      // inline text nodes. Never manufacture a new line at that boundary.
      range.selectNodeContents(node);
      const rects = range.getClientRects();
      if (!rects.length) continue;
      const slot = node.assignedSlot;
      const style = getComputedStyle(slot || parent);
      const boxless = getComputedStyle(parent).display === 'contents';
      // Invisible descendants must not change an observed line when their
      // content appears or disappears. A visible omitted control is a boundary.
      if ((boxless ? hiddenAncestor(parent) : !visiblePopup(parent))
          || (slot && hiddenAncestor(slot)) || composedClosest(slot || parent, privateOrHidden)) continue;
      // A raw Text node still contains the original characters of a masked field.
      if (style.webkitTextSecurity && style.webkitTextSecurity !== 'none') continue;
      if (composedClosest(slot || parent, skip)) {
        previous = null;
        continue;
      }
      const value = node.nodeValue;
      const breaks = /[\\r\\n]/.test(value)
        && ['preserve', 'preserve-breaks', 'break-spaces'].includes(style.whiteSpaceCollapse);
      if (!value.trim()) {
        if (breaks) previous = null;
        space = true;
        continue;
      }
      if (!Array.from(rects).some(rect => rect.width > 0 && rect.height > 0)) continue;
      const block = renderedBlock(body, node);
      // Use the browser's whitespace mode. A preserved break separates records
      // even inside a single Text node. Ordinary source indentation does not.
      const lines = breaks ? value.split(/[\\r\\n]+/) : [value];
      // A page's own script can replace entries() of every list, so these loops count for themselves.
      for (let i = 0; i < lines.length; i++) {
        const line = lines[i];
        if (i) previous = null;
        const text = textOf(line);
        if (!text) continue;
        const continuation = previous === block;
        if (!continuation && excerpt.length === linesLimit) break capture;
        const join = space || /^\\s/.test(line) ? ' ' : '';
        const separator = continuation ? join.length : (excerpt.length ? 1 : 0);
        if (remaining <= separator) break capture;
        const part = text.slice(0, remaining - separator);
        if (continuation) excerpt[excerpt.length - 1] += join + part;
        else {
          excerpt.push(part);
          if (records) blocks.push(block);
        }
        remaining -= part.length + separator;
        space = /\\s$/.test(line);
        previous = block;
      }
    }

    if (records) {
      // An adjacent heading and its description share an explicit DOM parent.
      // Never bridge a wrapper, another heading, a line break or a control.
      let offset = 0, serial = 0, start = 0;
      for (let i = 0; i < blocks.length; i++) {
        const block = blocks[i];
        const heading = blocks[i-1];
        const end = offset + Array.from(excerpt[i]).length;  // Python character offsets
        if (heading && block.previousElementSibling === heading
            && composedParent(block) === composedParent(heading)
            && !block.hasAttribute('role') && (!heading.hasAttribute('role') || heading.matches('[role="heading"]'))
            && blocks[i-2] !== heading && blocks[i+1] !== block
            && !heading.hasAttribute('itemscope') && !block.hasAttribute('itemscope')
            && ((heading.matches('h1,h2,h3,h4,h5,h6,[role="heading"]') && block.matches('p,time,data,address'))
                || (heading.matches('dt') && block.matches('dd')))) {
          records['group-' + ++serial] = [start, end];
        }
        start = offset;
        offset = end + 1;
      }
    }
    return excerpt.join('\\n');
  };
"""
_TEXT_LANDMARKS = _DOM_VISIBILITY + RENDERED_TEXT + """
  const rendered = new WeakMap();
  const landmarkText = root => {
    if (!rendered.has(root)) {
      rendered.set(root, renderedText(root, privateOrHidden + ',script,style,noscript,textarea'));
    }
    return rendered.get(root);
  };
  const hasLightText = (root, needle) => {
    if (!root) return false;
    const match = needle.toLowerCase().replace(/[^\\S\\r\\n]+/g, ' ').replace(/[\\r\\n]+/g, '\\n');
    const contains = block => landmarkText(block).toLowerCase().includes(match);
    // An invisible inline node can interrupt a visible label in innerText.
    // Single-line labels stay inside one rendered block. Locate candidate
    // nodes without forcing layout of the entire document on each poll.
    if (match.includes('\\n') || rendered.has(root)) return contains(root);
    // Fold the hint across contextual lowercase forms in split inline text.
    // The comparison still runs on the complete rendered label.
    const source = root.textContent.toLowerCase().toUpperCase();
    // A literal label can start with a common glyph. Use the glyph with
    // the latest first occurrence as a search hint, never as a match.
    let hint = '', latest = -1;
    for (const glyph of new Set(match.toUpperCase())) {
      if (!glyph.trim()) continue;
      const pos = source.indexOf(glyph);
      if (pos < 0) { hint = glyph; break; }
      if (pos > latest) { latest = pos; hint = glyph; }
    }
    const nodes = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
    const checked = new Set();
    while (nodes.nextNode()) {
      const node = nodes.currentNode;
      const value = node.nodeValue.toLowerCase();
      if (!value.toUpperCase().includes(hint)) continue;
      if (value.includes(match) && contains(node.parentElement)) return true;
      const block = renderedBlock(root, node);
      if (!root.contains(block) || !block.contains(node)) return contains(root);
      if (checked.has(block)) continue;
      checked.add(block);
      if (contains(block)) return true;
      if (block === root) break;
    }
    return false;
  };
  // textContent stops at a web component, so look inside the open ones too.
  const hasRenderedText = (root, needle) => hasLightText(root, needle) || !!root
    && [root, ...root.querySelectorAll('*')].some(host => host.shadowRoot
      && !composedClosest(host, privateOrHidden) && host.checkVisibility()
      && [...host.shadowRoot.children].some(child => hasRenderedText(child, needle)));
"""
VISIBLE_TEXT_PREDICATE = "needle => {" + _TEXT_LANDMARKS + "return hasRenderedText(document.body, needle);}"


# Playwright's CSS locators already see open shadow roots. CDP and evaluate()
# use the DOM directly. Keep their control discovery and ID lookup together.
CONTROL_DOM = _DOM_VISIBILITY + """
    const controlNodes = (scope, selector) => {
        const roots = [scope], matches = [];
        if (scope.shadowRoot) roots.push(scope.shadowRoot);
        for (const root of roots) {
            for (const match of root.querySelectorAll(selector)) matches.push(match);
            for (const el of root.querySelectorAll('*')) if (el.shadowRoot) roots.push(el.shadowRoot);
        }
        return matches;
    };
    const rowSelector = 'article,li,tr,fieldset,[role="row"],[role="listitem"],[role="group"]';
    const controlRecord = el => composedClosest(composedParent(el), rowSelector);
    // Reordering records preserves a control. Moving it to another record
    // creates a new binding, even when a framework reuses the same DOM node.
    const controlBinding = el => {
        const owner = controlRecord(el);
        const ids = window.__nullionBrowserIds ??= new WeakMap();
        const prior = ids.get(el);
        if (prior && prior.owner === owner) return prior;
        window.__nullionBrowserElementSeq = (window.__nullionBrowserElementSeq || 0) + 1;
        const id = 'n-' + Math.trunc(performance.timeOrigin * 1000) + window.__nullionBrowserElementSeq;
        const binding = {id, owner};
        ids.set(el, binding);
        return binding;
    };
    const controlId = el => controlBinding(el).id;
    const markControl = el => {
        const binding = controlBinding(el);
        if (el.dataset.nullionEid !== binding.id) el.dataset.nullionEid = binding.id;
        return binding;
    };
    // A clone has the attribute but no entry in the document's WeakMap.
    const currentControl = (el, id) => el.isConnected && window.__nullionBrowserIds?.has(el) && controlId(el) === id;
    const focusControl = (el, id) => {
        if (typeof el.focus === 'function') el.focus({preventScroll: true});
        // Focus handlers can synchronously replace or reparent the input.
        return currentControl(el, id);
    };
    // Each event can run page code. Stop the sequence if the next event
    // would be addressed to a different record. Never repeat the first.
    const dispatchControlEvents = (el, id, events) => {
        for (const event of events) {
            el.dispatchEvent(event);
            if (!currentControl(el, id)) return false;
        }
        return true;
    };
    const pressControl = (el, id, composed) => dispatchControlEvents(el, id,
        ['pointerdown','mousedown','pointerup','mouseup'].map(type =>
            new MouseEvent(type, {bubbles:true, composed, cancelable:true, view:window})));
    const interruptedControl = (id, receipt) => ({
        ok:false, executed:true, reason:'control_changed', element_id:id, ...receipt
    });
    const selectControlValue = (el, id, value) => {
        Object.getOwnPropertyDescriptor(HTMLSelectElement.prototype, 'value').set.call(el, value);
        return dispatchControlEvents(el, id, [
            new Event('input', {bubbles: true}), new Event('change', {bubbles: true})
        ]);
    };
    const controlById = id => {
        const matches = controlNodes(document, '[data-nullion-eid="' + CSS.escape(id) + '"]')
            .filter(el => currentControl(el, id));
        return matches.length === 1 ? matches[0] : null;
    };
    const dialogSelector = 'dialog[open],[role="dialog"],[role="alertdialog"],[aria-modal="true"]';
    const activeControl = () => {
        let el = document.activeElement;
        while (el?.shadowRoot?.activeElement) el = el.shadowRoot.activeElement;
        return el;
    };
    const controlWithin = (el, parent) => {
        if (!parent) return false;
        for (let node = el; node; node = composedParent(node))
            if (node === parent) return true;
        return false;
    };
    // What the page says about a choice. A calendar marks today with aria-current="date", which selects nothing.
    const chosenMark = el => {
        const mark = ['aria-selected', 'aria-pressed', 'aria-current'].map(name => el.getAttribute(name))
            .find(value => value && !['date', 'time'].includes(value));
        return mark ? String(mark !== 'false') : null;
    };
    const controlLabel = el => {
        const labelText = node => node && !composedClosest(node,privateOrHidden) && visiblePopup(node)
            ? (node.innerText || '').trim() : '';
        const ids = (el.getAttribute('aria-labelledby') || '').split(/\\s+/).filter(Boolean);
        return ids.map(id => labelText(el.getRootNode().getElementById(id))).filter(Boolean).join(' ')
            || el.getAttribute('aria-label')
            || [...(el.labels || [])].map(labelText).filter(Boolean).join(' ')
            || (el.id && labelText(el.getRootNode().querySelector('label[for="' + CSS.escape(el.id) + '"]')))
            || labelText(el.closest('label'));
    };
    const controlledRoots = (...fields) => {
      fields = fields.filter(Boolean);
      const fieldIds = new Set(fields.map(field => field.id).filter(Boolean));
      const ids = fields.flatMap(field => [field.getAttribute('aria-controls'), field.getAttribute('aria-owns')])
        .filter(Boolean).flatMap(value => value.split(/\\s+/)).filter(id => id && !fieldIds.has(id));
      return {declared: ids.length > 0, roots: [...new Set(ids)].map(id => fields[0].getRootNode().getElementById(id)).filter(Boolean)};
    };
    const popupSelector = '[role="listbox"],[role="grid"],[role="tree"]';
    const choiceSelector = '[role="option"],[role="treeitem"],[role="row"]';
    const popupActions = 'button,[role="button"],li,[tabindex]';
    const comboOwner = field => composedClosest(field, '[role="combobox"]') || field;
    const activePopupRoots = field => {
        const owner = comboOwner(field);
        return (owner?.getAttribute('aria-expanded') ?? field?.getAttribute('aria-expanded')) === 'false'
            ? [] : controlledRoots(field, owner).roots.filter(visiblePopup);
    };
    const disabledControl = el => el.matches(':disabled') ||
        !!composedClosest(el, '[aria-disabled="true"],[inert]');
    // Selects have their own captured-value protocol. Keep the offer and
    // the final check on the same predicate when a live field changes.
    const actionControl = el => el.getClientRects().length && getComputedStyle(el).visibility === 'visible'
        && !el.matches('select') && !disabledControl(el) && !composedClosest(el, privateOrHidden)
        && !['password', 'file'].includes(el.type)
        && !/password|one-time-code|cc-/i.test(el.autocomplete || '');
    const controlText = el => {
        const text = el.innerText || '';
        if (!el.getRootNode().host) return text || (el.innerText == null ? el.textContent || '' : '');
        // innerText inside a component can omit every projected label.
        const labels = [text];
        for (const slot of el.querySelectorAll('slot')) {
            if (!slot.assignedNodes().length || composedClosest(slot, unavailable) || getComputedStyle(slot).visibility !== 'visible') continue;
            for (const node of slot.assignedNodes({flatten:true})) {
                if (node.nodeType === Node.TEXT_NODE) {
                    const range = document.createRange();
                    range.selectNodeContents(node);
                    if (range.getClientRects().length) labels.push(node.nodeValue);
                } else if (node.nodeType === Node.ELEMENT_NODE && !node.matches('input,textarea,select,script,style')
                    && !composedClosest(node, unavailable) && node.getClientRects().length
                    && (!node.checkVisibility || node.checkVisibility({visibilityProperty:true,opacityProperty:true}))) {
                    labels.push(node.innerText || '');
                }
            }
        }
        return labels.join(' ').trim();
    };
    const selectedState = el => {
        const value = el.getAttribute('aria-selected');
        return value === 'true' || value === 'false' ? value === 'true' : undefined;
    };
"""


# Playwright polls the document itself. Navigation completion alone says
# nothing about the data in a client-rendered main region. An empty named
# section is a weaker signal, so cap only that wait relative to the page load.
_DOCUMENT_READY = """controls => {
    // The next document of a page that reloads itself starts empty.
    if (document.readyState === 'loading') return false;
    const visible = node => !node.closest('[hidden], [inert], [aria-hidden="true"]')
        && node.getClientRects().length > 0
        && (!node.checkVisibility || node.checkVisibility({visibilityProperty: true, opacityProperty: true}));
    const empty = node => !node.childElementCount && !node.textContent.trim() && visible(node);
    const any = (selector, predicate) => Array.from(document.querySelectorAll(selector)).some(predicate);
    if (any(':is(body, main, [role="main"], main [role="feed"])[aria-busy="true"]', visible))
        return false;
    if (!document.title.trim() && any('body :is(h1, main, [role="main"])', empty))
        return false;
    // A forwarding page can keep a hidden main region with an error message,
    // and innerText of an unrendered node returns that hidden text. Only a
    // rendered region shows whether the page has content.
    const regions = Array.from(document.querySelectorAll('main,[role="main"]'));
    const content = regions.find(visible) || document.body;
    // A menu or a consent notice is no content while the region is still unfilled.
    if (content === document.body && regions.length && regions.every(node => !node.textContent.trim()))
        return false;
    // A hidden interstitial can have innerText before its client-side
    // navigation. Wait for a renderable document, as text capture does.
    if (!content || !document.body || (!visible(document.body) &&
        getComputedStyle(document.body).display !== 'contents')) return false;
    const usable = node => visible(node) && !node.matches(':disabled,[aria-disabled="true"]')
        && !node.closest('nav,header,footer,[role="navigation"]');
    const hasControl = () => Array.from(content.querySelectorAll(
        'button,input,select,textarea,summary,[role="button"],[role="option"],[role="combobox"],' +
        '[role="radio"],[role="checkbox"],[contenteditable="true"],a[href]')).some(usable);
    if (!content.innerText.trim() && !hasControl()) return false;
    const loaded = performance.getEntriesByType('navigation')[0]?.loadEventEnd;
    if (loaded && performance.now() - loaded >= 1250) return true;
    // The first paint can contain only navigation and a summary. Never
    // interpret a missed readiness hint as an empty result or a failed read.
    if (controls && document.scripts.length) return hasControl();
    if (!loaded) return true;
    if (document.querySelector('script[src], script[type="module"]') &&
        !Array.from(content.querySelectorAll('h1,h2,h3,[role="heading"],article,p,a[href],table'))
            .some(node => visible(node) && node.innerText.trim())) return false;
    return !any(':is(main, [role="main"]) section[id]', empty);
}"""


async def _wait_for_condition(page, predicate, timeout):
    if (wait := getattr(page, 'wait_for_function', None)) is not None:
        handle = await wait(predicate, timeout=max(1, round(timeout * 1000)))
        if handle is not None:
            await handle.dispose()
        return
    # Raw CDP does not provide Playwright's polling controller.
    async with asyncio.timeout(timeout):
        while not await page.evaluate(predicate):
            await asyncio.sleep(0.1)


async def wait_for_visible_text(page, text, timeout):
    await _wait_for_condition(page, f"() => ({VISIBLE_TEXT_PREDICATE})({json.dumps(text)})", timeout)


async def wait_for_document(page, timeout, *, controls=False):
    """Wait within the existing capture allowance. Always keep a late or partial document.

    Returns whether the document showed content in time."""
    from playwright.async_api import TimeoutError as PlaywrightTimeout

    if timeout <= 0:
        return False
    try:
        await _wait_for_condition(page, f"() => ({_DOCUMENT_READY})({json.dumps(controls)})", timeout)
    except (PlaywrightTimeout, TimeoutError):
        return False  # This is an observation hint, never a required user landmark.
    return True


DEFAULT_ACTION_OBSERVATION_SECONDS = 18
MAX_ACTION_OBSERVATION_SECONDS = 25
# Empty plans can observe a request, but have no page condition to wait for.
REQUEST_START_GRACE_SECONDS = 0.75
# How soon a page asks for its next part after an answer.
NEXT_REQUEST_SECONDS = 0.4
# All the parts after the first answer together. Some pages keep a request open or ask again all the time.
MORE_PARTS_SECONDS = 3
_RESOURCE_TYPES = {"document", "fetch", "xhr"}
ACTION_LANDMARK_KEYS = ("ready_selector", "ready_text", "ready_contains", "ready_value", "ready_url")
_PAGE_LANDMARK_STATE = """conditions => {
    """ + _TEXT_LANDMARKS + """
    return conditions.map(({ready_selector, ready_text, ready_contains, ready_value, ready_url}) => {
        if (ready_url) {
            try {
                const current = new URL(location.href);
                const expected = new URL(ready_url, current.origin);
                if (!['http:', 'https:'].includes(expected.protocol)
                    || (ready_url.startsWith('/') && expected.origin !== current.origin)) return null;
                return current.href === expected.href ? [performance.timeOrigin, current.href] : null;
            } catch { return null; }
        }
        if (ready_text) {
            return hasRenderedText(document.body, ready_text) ? [performance.timeOrigin] : null;
        }
        try {
            const matches = [];
            for (const element of document.querySelectorAll(ready_selector)) {
                const box = element.getBoundingClientRect();
                if (!box.width || !box.height || composedClosest(element, privateOrHidden)
                    || getComputedStyle(element).visibility !== 'visible'
                    || (element.checkVisibility && !element.checkVisibility({
                        opacityProperty: true, visibilityProperty: true, contentVisibilityAuto: true,
                    }))) continue;
                if (ready_contains && !hasRenderedText(element, ready_contains)) continue;
                if (ready_value !== undefined && (!('value' in element) || String(element.value) !== ready_value)) continue;
                matches.push(ready_value === undefined ? landmarkText(element).slice(0, 600) : ready_value);
                if (matches.length === 8) break;
            }
            return matches.length ? [performance.timeOrigin, ...matches] : null;
        } catch {
            return null;
        }
    });
}"""
_FRESH_LANDMARK = """(current, before) => current.some((value, index) =>
    value && JSON.stringify(value) !== JSON.stringify(before[index]))"""


def _origin(url):
    try:
        parts = urlsplit(url)
    except ValueError:
        return None
    return parts.scheme.lower(), parts.netloc.lower()


# Temporary observation metadata only. Never persist source text or treat
# route changes as confirmation of a requested landmark.
_VIEW = """() => {
""" + CONTROL_DOM + RENDERED_TEXT + """
    const root = document.querySelector('main,[role="main"]') || document.body;
    // Compare visible form controls by live node identity, without field values or labels.
    const states = root ? controlNodes(root, 'button,input,select,[aria-expanded],[aria-selected],[aria-checked]')
        .filter(el => visiblePopup(el) && !composedClosest(el, privateOrHidden))
        .map(el => [controlId(el), disabledControl(el), el.checked, el.selectedIndex,
                    el.getAttribute('aria-selected'), el.getAttribute('aria-checked'), el.getAttribute('aria-expanded')]) : [];
    // Portalled widgets can change in place outside main, reusing all controls.
    const widget = dialogSelector + ',[role="listbox"],[role="grid"]';
    const panels = Array.from(document.querySelectorAll(widget))
        .filter(el => visiblePopup(el) && !composedClosest(el, privateOrHidden) &&
            !composedClosest(composedParent(el), widget))
        .map(el => [controlId(el), renderedText(el, privateOrHidden + ',script,style,noscript,textarea,[contenteditable]', 1800, 4096)]);
    // Results often replace text on the same route. Keep a digest, never the text.
    const text = root?.innerText.trim() || '';
    let digest = 0;
    for (let i = 0; i < text.length; i++) digest = (digest * 31 + text.charCodeAt(i)) | 0;
    return [performance.timeOrigin, location.pathname, text.length, states, panels, digest];
}"""


class ActionNetworkObservation:
    """Report candidate traffic without retaining URLs, payloads or headers."""

    def __init__(self, page, url):
        self.evaluate = page.evaluate
        self.page = page
        self._origin = _origin(url)
        self._pending = {}
        self._started = asyncio.Event()
        self._settled = asyncio.Event()
        self._count = 0
        self._last_status = None
        self._last_failed = False
        self._detach = None
        self._network_available = False
        self._external_pending = set()
        self._last_finish = None
        self._armed = False
        self._baseline = None
        self._view = None
        self._start_url = url

    def attach(self, detach):
        self._detach = detach
        self._network_available = True

    async def close(self):
        if self._detach is not None:
            detach = self._detach
            self._detach = None
            await detach()

    async def read_baseline(self, conditions):
        state = await self.evaluate(f"""() => [
            ({_PAGE_LANDMARK_STATE})({json.dumps(conditions)}), ({_VIEW})()
        ]""")
        self._baseline, self._view = state

    def arm(self):
        self._armed = True

    def request(self, identity, url, resource_type):
        if not self._armed or not isinstance(resource_type, str) or resource_type.lower() not in _RESOURCE_TYPES:
            return
        # External traffic can drive the UI. Track only in-flight identities,
        # never URLs or response data in the same-origin receipt.
        if not isinstance(url, str) or _origin(url) != self._origin:
            self._external_pending.add(identity)
            return
        if identity not in self._pending and len(self._pending) < 32:
            self._pending[identity] = None
            self._count += 1
            self._started.set()
            self._settled.clear()

    def response(self, identity, status):
        if identity in self._pending and type(status) is int:
            self._pending[identity] = status

    def finished(self, identity, *, failed=False):
        if identity in self._pending or identity in self._external_pending:
            self._last_finish = time.monotonic()
            self._external_pending.discard(identity)
        if identity in self._pending:
            self._last_status = self._pending.pop(identity)
            self._last_failed = failed
            if not self._pending:
                self._settled.set()

    def requests_open(self):
        """Whether the page waits for an answer now, also from another host."""
        return bool(self._pending or self._external_pending)

    async def wait(self, timeout):
        if not self._network_available:
            return
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        try:
            await asyncio.wait_for(self._started.wait(), min(timeout, REQUEST_START_GRACE_SECONDS))
            seen, first = None, True
            while seen != self._count:
                # A page often asks for the next part only once it has the first, such as a list and then its prices.
                seen = self._count
                await asyncio.wait_for(self._settled.wait(), max(0, deadline - loop.time()))
                if first:
                    first, deadline = False, min(deadline, loop.time() + MORE_PARTS_SECONDS)
                await asyncio.sleep(max(0, min(NEXT_REQUEST_SECONDS, deadline - loop.time())))
        except TimeoutError:
            pass

    def receipt(self):
        if not self._network_available:
            return {"status": "unavailable"}
        if not self._count:
            return {"status": "no_request_observed"}
        pending = tuple(self._pending.values())
        if pending:
            status = next((status for status in reversed(pending) if status is not None), None)
            if status is not None:
                return {"status": "response_received", "request_count": self._count, "http_status": status}
            return {"status": "request_pending", "request_count": self._count}
        status = "request_failed" if self._last_failed else "response_completed"
        receipt = {"status": status, "request_count": self._count}
        if self._last_status is not None:
            receipt["http_status"] = self._last_status
        return receipt

    def loading(self):
        """Whether data was requested, from this site or another, that may still change the page."""
        return bool(self._count or self._external_pending)

    async def wait_for_snapshot(self, timeout):
        """Give an unknown result view time to render within the action's own budget."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        await self.wait(timeout)
        await wait_for_document(self.page, min(DOCUMENT_READY_SECONDS, deadline - loop.time()))
        await self._wait_for_new_view(min(deadline, loop.time() + NEW_VIEW_SECONDS))

    async def _wait_for_new_view(self, deadline):
        """An app can change its address first and draw the new view, such as a form, a moment later."""
        loop = asyncio.get_running_loop()
        if self.page.url.split("#")[0] == self._start_url.split("#")[0]:
            return
        script = f"() => {{ {CONTROL_DOM} return controlNodes(document, 'a[href],button,input,select,textarea')" \
                 ".filter(visiblePopup).length; }"
        previous, quiet = None, 0
        while quiet < 3 and loop.time() + 0.25 < deadline:
            await asyncio.sleep(0.25)
            shown = await self.evaluate(script)
            quiet = quiet + 1 if shown == previous and not self._pending and not self._external_pending else 0
            previous = shown

    def _preview_idle(self):
        return (not self._pending and not self._external_pending and not self._last_failed
                and (self._last_finish is None or time.monotonic() - self._last_finish >= REQUEST_START_GRACE_SECONDS))

    async def wait_for_landmark(self, conditions, timeout, *, allow_preview=False):
        if self._baseline is None:
            return
        predicate = f"""() => ({_FRESH_LANDMARK})(
            ({_PAGE_LANDMARK_STATE})({json.dumps(conditions)}), {json.dumps(self._baseline)}
        )"""
        if (allow_preview and self._network_available and timeout > DOCUMENT_READY_SECONDS
                and not any("ready_url" in c or "ready_value" in c for c in conditions)):
            from playwright.async_api import TimeoutError as PlaywrightTimeout

            loop = asyncio.get_running_loop()
            deadline = loop.time() + timeout
            # A hidden spinner stays in many documents after loading ends.
            view_script = f"""() => {{
                {CONTROL_DOM}
                const busy = Array.from(document.querySelectorAll('[aria-busy="true"], [role="progressbar"]')).some(visiblePopup);
                return ({_DOCUMENT_READY})(false) && !busy && ({_VIEW})();
            }}"""
            # An unmatched landmark can be a wrong guess about a page that has
            # already changed. Return that page as an unverified preview once it
            # is quiet. Keep looking while a request, spinner or edit is active.
            previous = None
            interval = DOCUMENT_READY_SECONDS
            remaining = timeout
            while (remaining := min(remaining, deadline - loop.time())) > DOCUMENT_READY_SECONDS:
                try:
                    await _wait_for_condition(self.page, predicate, interval)
                    return
                except (PlaywrightTimeout, TimeoutError):
                    pass
                remaining -= interval
                current = await self.evaluate(view_script) if self._preview_idle() else None
                if not current or not self._preview_idle() or not current[2]:
                    previous, interval = None, DOCUMENT_READY_SECONDS
                    continue
                moved = current[:2] != self._view[:2]
                if current[2:] == self._view[2:] or (moved and current[2] == self._view[2]):
                    previous = None
                    continue
                # A changed form can stay on the same route. Require two quiet
                # observations before returning it as an unverified preview.
                if moved and len(conditions) == 1:
                    return
                if not moved and current[4:] != self._view[4:]:
                    interval = REQUEST_START_GRACE_SECONDS
                observation = (current, self._last_finish)
                if previous == observation:
                    return
                previous = observation
            timeout = deadline - loop.time()
        if timeout > 0:
            await _wait_for_condition(self.page, predicate, timeout)

    async def evaluate_snapshot(self, script, conditions):
        result = await self.evaluate(f"""() => ({{
            ...({script}), _action_landmarks: ({_PAGE_LANDMARK_STATE})({json.dumps(conditions)})
        }})""")
        landmarks = result.pop("_action_landmarks", None) if isinstance(result, dict) else None
        matched = None
        if self._baseline is not None and isinstance(landmarks, list):
            matched = next((condition for condition, before, after in zip(conditions, self._baseline, landmarks)
                            if after and after != before), None)
        return result, matched


@asynccontextmanager
async def observed_control(page, element_id):
    """Keep this node through dispatch. A live locator can retarget a replacement."""
    handle = await page.evaluate_handle("id => {" + CONTROL_DOM + "return controlById(id)}", element_id)
    try:
        yield handle.as_element()
    finally:
        await handle.dispose()


def observe_playwright_network(page):
    observation = ActionNetworkObservation(page, page.url)

    def request_started(request):
        try:
            is_main_frame = request.frame == page.main_frame
        except Exception:  # Navigation before frame creation or service worker.
            is_main_frame = request.is_navigation_request()
        if is_main_frame:
            observation.request(id(request), request.url, request.resource_type)

    listeners = {
        "request": request_started,
        "response": lambda response: observation.response(id(response.request), response.status),
        "requestfinished": lambda request: observation.finished(id(request)),
        "requestfailed": lambda request: observation.finished(id(request), failed=True),
    }
    for event, listener in listeners.items():
        page.on(event, listener)

    async def detach():
        for event, listener in listeners.items():
            page.remove_listener(event, listener)

    observation.attach(detach)
    return observation


# HTML says which fields hold contact or payment details, in every language.
_DETAIL_TYPES = ("email", "tel", "password")
_DETAIL_TOKENS = ("name", "given-name", "family-name", "email", "tel", "tel-national", "street-address",
                  "address-line1", "cc-number", "cc-csc", "cc-exp", "cc-name")


CHOICE_ROLES = ("checkbox", "radio", "switch", "option", "tab", "combobox", "gridcell",
                "menuitem", "menuitemcheckbox", "menuitemradio")
_CHOICE_ROLES = ",".join(f'[role="{role}"]' for role in CHOICE_ROLES)


def details_to_send_script(element_id=None):
    """Which filled contact or payment fields a press of this button could send. Values never leave the page."""
    return f"""(() => {{
      {CONTROL_DOM}
      const id = {json.dumps(element_id)}, target = id ? controlById(id) : null;
      const button = target && composedClosest(target,
          'button,[role="button"],input[type="submit" i],input[type="button" i],input[type="image" i]');
      const sends = button && button.form && ['submit', 'image'].includes((button.type || '').toLowerCase());
      // Choices, menus and links to another page do not send a form. Anything unknown might.
      if (target && !sends) {{
        if (composedClosest(target, {json.dumps(_CHOICE_ROLES)})
            || !button && composedClosest(target, 'input,select,textarea,option,label')) return {{fields: [], choice: true}};
        if ((button || target).matches('[aria-expanded],[aria-haspopup]')) return {{fields: []}};
        const link = !button && composedClosest(target, 'a[href]');
        if (link && ['http:', 'https:'].includes(link.protocol)
            && link.href.split('#')[0] !== location.href.split('#')[0]) return {{fields: []}};
      }}
      const types = {json.dumps(_DETAIL_TYPES)}, tokens = {json.dumps(_DETAIL_TOKENS)};
      const fields = controlNodes(document, 'input,textarea,select').filter(el => el.value && el.getClientRects().length
          && (types.includes((el.type || '').toLowerCase())
              || (el.getAttribute('autocomplete') || '').toLowerCase().split(/\\s+/).some(part => tokens.includes(part))));
      return {{url: location.href, fields: fields.slice(0, 12).map(el =>
          (controlLabel(el) || el.getAttribute('placeholder') || el.type || '').trim().slice(0, 80))}};
    }})()"""

# Browser sessions and visual tasks

Low-level tools such as `browser_navigate`, `browser_snapshot`, and
`browser_extract_items` operate on retained sessions/pages. They share the
configured backend and preserve trusted session identity across related reads.
Temporary [live trackers](../../../../docs/live-tracking.md) use these narrow
read tools when suitable; they do not invoke Stagehand on every poll.

## Batched rendered-page reads

Use `browser_read_pages` for known URLs and readable source comparisons. It
combines navigation, an optional observed readiness condition, and structured
item/detail or text extraction without an inner model loop. A single read can
omit its URL to inspect the current task tab. For multiple URLs, the primary
agent must explicitly declare `independent_pages=true`; up to two read-only tabs
run concurrently in the configured browser context. Dependent forms, shared
settings changes and account actions must remain sequential.

The source records retain actual page URLs and coverage. Text reads, including
ordinary `browser_extract_text`, also retain visible link labels and exact hrefs
with explicit coverage so the primary can provide actionable links. A loaded shell does
not prove that filters were applied or no matches exist. Missing regions and
failed pages remain explicit, while successfully read pages are retained. Batch
tabs close after reading; the user's tab and browser profile remain intact.
The batch accepts up to six URLs per invocation and a bounded read window;
these are resource bounds, not a limit on the user's overall research request.
The primary can continue remaining work or request adaptive browser interaction
when the observed page requires it. Live trackers continue using their prepared
narrow read contracts rather than starting multi-page research on each poll.

## Observing interactive results

Use `observe_after` with a native click or combobox selection to capture the
next state in the action tab. Supply `ready_any` with visible landmarks for
results, an explicit empty state, or an error. Each alternative accepts a
`ready_selector` or `ready_text`. The action returns as soon as a landmark
appears. A single `ready_selector` or `ready_text` still works.

Listeners attach before the action. Their receipt describes same-origin
document, fetch, or XHR traffic in the main page. The page snapshot and
`observation_readiness` show which landmark was found. An empty observation
plan captures the tab after candidate traffic settles, when it is observed.
If a landmark does not appear in time, inspect the captured tab and the
network receipt before deciding whether any further action is needed.

## Optional Stagehand worker

The optional `browser_run_task` tool uses Stagehand 4.5.0 with Nullion's
configured model. Its adapter marks it `explicit_scope_only`: a structured plan
or `request_tool_scope` call must select it by exact registered name. Broad web
scopes and reader continuation metadata do not implicitly add this heavier
worker. Existing low-level readers remain available, and an interactive workflow
can request the worker when it needs visual navigation. This uses registry
metadata without adding a classifier call to ordinary chat; idle chat never
imports Stagehand or starts a browser.

Select the worker in both `tool_names` and `required_tool_names`. Calls default
to `execution_kind="read"`, which returns lightweight native page evidence and
reuses a current-request read when available. The first adaptive call to an
unobserved URL also returns native evidence before opening the worker. If the
page establishes a missing input, set `execution_kind="clarify"` and supply the
exact prerequisite quote, question, and numbered choices. Native snapshots
also expose a bounded excerpt of visible instructions for this check. For known inputs,
use the scoped native control tools and wait for the observed results or error
landmark. If that does not resolve the remaining interaction, use
`execution_kind="adaptive_interaction"` with an evidence-grounded
`interaction_reason`. A typed source-PNG capture request can use the visual
worker directly. After two consecutive page capture failures the worker keeps
its findings, reports the limitation and leaves native or alternate sources
available. The same request cannot restart that worker on the stalled URL.
Cached reads are invalidated by native browser operations and cleared with
request cleanup.

New installations prepare the isolated worker and pinned extension. Existing
installations can run the setup with their application Python.

```sh
python -m nullion.plugins.browser_plugin.stagehand_setup --home ~/.nullion
```

Nullion discovers `stagehand-venv` in the active lane. Set
`NULLION_STAGEHAND_PYTHON` to override the worker interpreter. The worker uses
an authenticated loopback bridge to the configured model. Provider credentials
stay in the parent process.

In Auto/CDP mode, Stagehand uses the configured managed browser and its existing
profile. The browser starts with loopback DevTools and the pinned extension's
single origin. A browser already running with older launch settings stays open.
Native controls can continue there until the next normal managed-browser launch.
Explicit Playwright mode uses an independent persistent workspace profile.

`NULLION_BROWSER_CDP_URL` selects the shared endpoint. Installations with the
legacy CDP setting can continue to use it when no managed endpoint is configured.
Adaptive work is serialized per browser, observes only a task-owned tab, and
closes only recorded task targets. Jobs run for up to 600 seconds and 30 steps.

Stagehand proposes one action at a time. Nullion checks the DOM target, applies
browser policy, and captures the resulting page and network receipt. The model
receives a compact, untrusted source capture and can report exact visible facts
or a grounded missing prerequisite. For exact metadata, the worker can read
bounded public DOM attributes from visible elements and cite the corresponding
native observation. Custom forms backed by hidden native dropdowns can select an
enabled option only while the captured control and options still match the current
page. A changed capture prompts a fresh inspection.

The tool captures screenshots automatically and retains only evidence used by
the report plus the last page/blocker capture. Exact quote/value matching grounds
observations against captured DOM and rendered page text. Unknown requirements and partial findings
remain visible; the library's success boolean is not proof of task completion.
The outer chat model summarizes the observations. PNG evidence is delivered
only when the typed request asks for image attachments; otherwise screenshots
remain internal evidence. Intermediate profiles, logs and model transcripts are not delivered.

## Repeated checks and service restarts

Missing or truncated item scopes expose bounded `available_scopes` with CSS
selectors observed in the rendered DOM, visible link counts and sample text.
The agent chooses and tests the relevant scope; these hints certify neither
editorial meaning nor complete coverage. Complete scoped reads avoid rebuilding
this discovery inventory. Duplicate image/title links retain the image-rich
record while preferring a semantic heading or text-link companion over its image
credit for the title. This behavior uses DOM structure and opaque URL identity,
without provider-specific paths, class names or English headline rules.

A browser-backed tracker carries an adapter-verified page setup into repeated
reads. Complete text and item reads can restore their source in a worker-owned
tab after a restart. Existing page state can update without reopening the browser;
full-text monitoring reads require `ready_selector` or `ready_text` from an
observed stable results landmark. The worker waits for that criterion after
navigation, rather than reading a client-rendered page shell. Ordinary text
reads remain available without this polling readiness contract.
New trackers default to `source_refresh: "navigate"`, refreshing the saved URL
in that same worker tab on each check. Explicit `source_refresh: "reuse"` is for
a verified self-updating page; it retains the loaded DOM. Locator discovery returns clipped labels with explicit truncation
metadata and cannot substitute for a complete semantic monitoring source. Source tools
remain subject to policy, bounded timeouts and workspace ownership. Stagehand
is delegated multi-step work and cannot be a live probe.

A running session can survive multiple checks, but an in-memory page is not
guaranteed to survive an app or browser restart. Persistent tracker metadata
does not manufacture a valid login or page after the browser disappears.
A source-access problem pauses the tracker rather than reporting no match.
Semantic `snapshot` history retains the last successful source read across
checks and restarts; failures do not advance it. Collection identity history
remains available for newly appearing records.

### Source meaning and answer composition

Captured observations carry an optional `semantic_role`: `entity`, `attribute`,
`interface_control`, or `context`. New browser observations should supply it from
page structure. A page action or section must not become a separate real-world
subject merely because its text is quoted exactly. Roles remain bound to their
source capture through compaction and answer selection; older observations stay
readable.

Source answers declare the roles requested by the user and the role of each
standalone point. Supporting fields stay attached to their subject. Controls may
be standalone findings when the request is about controls. Explicit summary
coverage prevents repeating an item already answered in the introduction. The
existing outcome review checks relevance, roles, duplicates, and material
limitations. A rejected presentation gets one correction using the same source
capture; it is never restored as a fallback or used to restart browser work.
An answer without an introduction may omit `intro_evidence_ids` or provide an
empty list. Nonempty introductory citations must reference known evidence.
Rejected selections record a durable validation reason for runtime diagnosis.

When an independently reviewed summary is useful but another requirement remains
unavailable, recovery retains that summary and its selected limitations. It does
not reconstruct the answer from raw fields or repeat summarized points.

The native CDP fallback evaluates JavaScript functions with their arguments,
including async functions, instead of returning a function object as an empty
result. It preserves ordinary expression/program results, propagates JavaScript
exceptions, and releases remote handles after serialization. This also keeps
independent page-URL reads usable for source bindings on extracted text. The
fallback is covered against real Chromium and the shared chat/artifact boundary.

The full visual worker declares `required_scope_only` as well as `explicit_scope_only`. A scope listing it as an optional alternative does not expose it alongside mandatory lightweight readers. When the structured workflow actually delegates to it, select its exact name in both `tool_names` and `required_tool_names`; later exact scoping remains available. This avoids starting a several-minute worker before the ordinary reads selected for the same request.

The registered adaptive tool also enforces a native read before starting its inner agent. On the first call it returns actual page text and exact visible links as tool-step evidence; the primary can answer directly or delegate interaction after inspecting that evidence. This uses the configured browser and login, not a separate HTTP scraper or headless fallback. Observations belong to the current request and objective, expire, and are cleared during scope cleanup. Old history cannot unlock delegation. Explicit typed PNG capture requirements can proceed directly to visual work. Native failures can lead to adaptive recovery after the primary sees them; pending user consent and cancellation never authorize it. The same registered handler applies to every client, with no client-name routing or additional classifier.

Native item collections declare their record path and title/URL identity fields in `source_record_collections`. History compaction can then retain identities across a large collection without treating a clipped JSON preview as complete source evidence. Direct prices and other mutable values still require actual captured records; identity paths alone do not prove them.

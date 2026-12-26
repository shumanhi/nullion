# Browser sessions and visual tasks

Low-level tools such as `browser_navigate`, `browser_snapshot`, and
`browser_extract_items` operate on retained sessions/pages. They share the
configured backend and preserve trusted session identity across related reads.
Temporary [live trackers](../../../../docs/live-tracking.md) use these narrow
read tools when suitable, without a model for each poll.

## Batched rendered-page reads

Use `browser_read_pages` for known URLs and readable source comparisons. It
combines navigation, an optional observed readiness condition, and structured
item/detail or text extraction without an inner model loop. A single read can
omit its URL to inspect the current task tab. For multiple URLs, the primary
agent must explicitly declare `independent_pages=true`. Two read-only tabs run
concurrently in the configured browser context. Text reads of three or more
public pages can use up to five, with at most two pages of one site at once. Dependent forms, shared
settings changes and account actions must remain sequential.
An explicitly scoped public-web batch with URLs uses Playwright in the
configured browser profile. Ordinary reads use no extraction model. For a
shortlist without structured listing records, the first eligible batch can ask
the configured model to choose item IDs and verbatim excerpts from the already
captured links. The original read remains available when selection fails.
Playwright captures rendered text, visibility, and live control identities.
Crawl4AI parses the captured headings, links, table rows and controls grouped
by row. A listing selection refers to the link index in that capture. Two
records may share a destination and keep different details. The same index
has no meaning on a later page load. A tracker can use a destination for
change detection only when it uniquely identifies each returned item.

Text reads capture the page URL alongside the text. Missing optional
metadata leaves the native text available. If a detail read has no matching
record and no specific heading was required, the same tab can supply a text
read with the detail failure attached.
Browser policy applies before navigation and across redirects on the owned tab.
Current-tab requests continue using their existing browser session.

The source records retain actual page URLs and coverage. Text reads, including
ordinary `browser_extract_text`, also retain visible link labels and exact hrefs
with explicit coverage so the primary can provide actionable links. A loaded shell does
not prove that filters were applied or no matches exist. Missing regions and
failed pages remain explicit, while successfully read pages are retained. Batch
tabs close after reading; the user's tab and browser profile remain intact.
The batch accepts up to ten URLs per invocation and uses a bounded read
window. The agent can split larger independent text reads of known URLs into
native batches in the same turn, within the remaining research allowance.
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
If no landmark matches but the page has changed and stays quiet, the action
returns that page early with `observation_readiness` unverified. A running
request, visible spinner or changing text keeps the full wait.
If a landmark does not appear in time, inspect the captured tab and the
network receipt before deciding whether any further action is needed.

## Adaptive browser worker

The optional `browser_run_task` tool captures controls and evidence together on
the task's Playwright page. An active dialog and its associated options come
first. The model can inspect further groups from the same capture. Playwright
checks click readiness before dispatch, and Nullion checks browser policy and
the resulting page state. Crawl4AI handles extraction of rendered records. The worker reuses the configured browser profile and
checks the exact task-owned tab even when the user has other tabs open.

The adapter marks the worker `explicit_scope_only`: a structured plan
or `request_tool_scope` call must select it by exact registered name. Broad web
scopes and reader continuation metadata do not implicitly add this heavier
worker. Existing low-level readers remain available, and an interactive workflow
can request the worker when it needs visual navigation. This uses registry
metadata without adding a classifier call to ordinary chat; idle chat never
imports the navigation library or starts a browser.

Select the worker in both `tool_names` and `required_tool_names`. Calls default
to `execution_kind="read"`, which returns lightweight native page evidence and
reuses a current-request read when available. The first adaptive call to an
unobserved URL also returns native evidence before opening the worker. If the
page establishes a missing input, set `execution_kind="clarify"` and supply the
exact prerequisite quote, question, and numbered choices. Native snapshots
also expose a bounded excerpt of visible instructions for this check. For one known
click or selection, use `execution_kind="native_controls"`. When the answer needs
several actions, such as setting a date and a quantity and reading the results, use
`execution_kind="adaptive_interaction"` with the whole task, `max_steps` and an
`interaction_reason`. The shared runtime reads `max_steps` above 1 as a plan for
several actions and settles the route once, before the tool runs. For an address the
user or a completed read supplied, the tool makes its page read and continues to the
worker in the same call. A failed read, a pending choice or a cancellation returns
first. One exception: when an address the user or a completed read supplied opens without
readable text, the worker still opens it. For any other empty page the result asks for the
official site instead. Reads, single clicks and unobserved addresses never start the worker. A typed source-PNG capture request can use the visual
worker directly. After two consecutive page capture failures the worker keeps
its findings, reports the limitation and leaves native or alternate sources
available. The same request cannot restart that worker on the stalled URL.
Cached reads are invalidated by native browser operations and cleared with
request cleanup.

The installer prepares Playwright Chromium. Browser workers use the app's
Python environment in a separate process. Use `NULLION_BROWSER_WORKER_PYTHON`
to override that interpreter. An authenticated loopback bridge keeps provider
credentials in the parent process.

In Auto/CDP mode, Playwright attaches to the configured managed browser and
opens a task-owned tab in its existing profile. Explicit Playwright mode uses
the workspace’s persistent profile by default.

### Before the last step on a website

Nullion holds back a click or key press that could buy, book, pay, cancel or send
something, and asks you first. You confirm on the card or with its number. One
confirmation covers one step, and a later change to the form ends it. If Nullion
can't tell what a button does, it asks too.

A scheduled job can't ask, so it leaves that step to you and says so in its
message. It can still prepare a form or fill a cart.

The check doesn't recognize every case. It doesn't catch:

- a button with harmless words on a page that shows no sign of a checkout
- a list or date field that books or sends as soon as something is chosen
- an address that acts when a script opens it
- a payment form that a new page adds after the press began
- a price without a currency
- some languages in Latin letters, if the page doesn't name its language

Commands in the terminal and connected accounts don't go through this check. They
use their own approvals. Nullion can also ask once too often. Follow along when a
task involves money or a binding booking.

### Optional Stagehand navigation

Install the `stagehand` extra in the worker environment, for example with
`python -m pip install '.[stagehand]'` from the checkout. Set
`NULLION_BROWSER_NAVIGATION_ENGINE=stagehand` for an isolated adaptive worker.
Use the Playwright backend or headless browser mode without a shared CDP
endpoint. The optional engine starts a temporary Chromium profile. It has no
saved login and needs no separate model credentials. A shared browser always
keeps the existing controller. To restore the default, unset the variable.

The worker binds Stagehand to the task tab by Chromium target ID. Stagehand
opens the initial URL and observes actions. The configured model receives
eligible controls, with visible row context from Crawl4AI. The same dispatcher
performs actions on the original live nodes in both modes. The SDK never
submits a form on its own. The worker can continue on the same disposable
tab if optional observation is unavailable. A navigation or action with a
missing receipt is never retried by switching controllers.

`NULLION_BROWSER_CDP_URL` selects the shared endpoint. Installations with the
legacy CDP setting can continue to use it when no managed endpoint is configured.
Adaptive work is serialized per browser, observes only a task-owned tab, and
closes only recorded task targets. Jobs run for up to 600 seconds and 30 steps.

The configured model proposes an action and can add up to five later steps on controls in the
same list, such as the rest of a form. Each step runs only if the page address is the same, no new
choices or dialog opened, and its control still matches the list. Otherwise the worker returns to
the model with the reason. Worker decisions use the structured-check reasoning effort, which is low
by default. For every step Nullion checks the DOM target, applies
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

After inspecting a listing, pass `item_schema` to `browser_extract_items` with
the observed row selector and selectors for fields inside each row. Crawl4AI
extracts those fields without a model call. Paste the same arguments into a
tracker probe to repeat the read. Missing optional fields are omitted, and
link query parameters are preserved for item identity.

To batch known listings, supply the same `item_schema` on each
`browser_read_pages` entry with `read_kind: "items"`. Event and article
schemas can include `date_time` and `venue`; use only selectors observed in
each layout. These reads extract rows without model-based listing selection.
After a complete batch page read with a title and link in each visible row,
Nullion can reuse its CSS selectors for later items reads for the same user,
site, URL pattern, and scope. A whole calendar date in the path or a query
value can change between reads. Each read gets fresh page content. If the
layout no longer produces titles and links, the tool reads the open page
normally. Missing optional fields such as venue do not invalidate a row.
Crawl4AI also reads ordered listing headings, page links and headings, and
table cells from the browser snapshot. The browser supplies visibility and
exact URLs, including query strings. Table extraction preserves blank cells
and never infers a header from a data row.

For a detail page, use `browser_extract_detail` with `detail_schema`. Give it
the selector for one visible record, a title selector, and any observed
selectors for price, availability, date or time, venue, description, or a
ticket link. Send the same detail schema with a `browser_read_pages` detail
read to extract known records in a batch. A tracker can reuse that schema
and match a value such as
`/record/availability`. Set an observed readiness landmark so each poll waits
for the content it needs.

On a first visit, `browser_read_pages` can also use visible Schema.org
`ItemList` rows and a single visible `Offer`. The offer reader keeps price
and availability together, so missing fields in different offers cannot
be combined into one answer. These reads require no additional model call.
Pages without a usable schema continue through the ordinary browser reader.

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
remain subject to policy, bounded timeouts and workspace ownership. The adaptive worker
is delegated multi-step work and cannot be a live probe.

A running session can survive multiple checks, but an in-memory page is not
guaranteed to survive an app or browser restart. Persistent tracker metadata
does not manufacture a valid login or page after the browser disappears.
A source-access problem pauses the tracker rather than reporting no match.
Semantic `snapshot` history retains the last successful source read across
checks and restarts; failures do not advance it. Collection identity history
remains available for newly appearing records.

Direct reads already capture their own page and ignore a redundant
boolean `retain_link_source`. When following a link, omit this option or
supply the source selectors and context to retain verified overview rows.
A boolean cannot stand in for those selectors.

### Source meaning and answer composition

Captured observations carry an optional `semantic_role`: `entity`, `attribute`,
`interface_control`, or `context`. New browser observations should supply it from
page structure. A page action or section must not become a separate real-world
subject merely because its text is quoted exactly. Roles remain bound to their
source capture through compaction and answer selection; older observations stay
readable. A report can associate a shared result condition with specific entities
by supplying their report positions in `entity_indices`. Capture resolves those
positions to native observation IDs. The evidence graph links only those
entities in the same capture. A visible result label or text can supply context.
Control settings and unassigned context remain separate. A multiline selection
can retain a short exact name in `value` while keeping the whole row in `quote`.
Distinct values from one passage keep separate observation IDs and bindings,
including when a later report repeats that passage.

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

The registered adaptive tool also enforces a native read before starting its inner agent. Unless the runtime confirmed a plan for several actions, the first call returns actual page text and exact visible links as tool-step evidence; the primary can answer directly or delegate interaction after inspecting that evidence. This uses the configured browser and login, not a separate HTTP scraper or headless fallback. Observations belong to the current request and objective, expire, and are cleared during scope cleanup. Old history cannot unlock delegation. Explicit typed PNG capture requirements can proceed directly to visual work. A supplied-URL-only scope must navigate to that URL first and can capture only the resulting scoped browser session. It cannot launch the unrestricted controller. Native failures can lead to adaptive recovery after the primary sees them; pending user consent and cancellation never authorize it. The same registered handler applies to every client, with no client-name routing or additional classifier.

Native item collections declare their record path and title/URL identity fields in `source_record_collections`. History compaction can then retain identities across a large collection without treating a clipped JSON preview as complete source evidence. Direct prices and other mutable values still require actual captured records; identity paths alone do not prove them.

### Public research discovery

Use `browser_discover_urls` with a known public origin or an exact XML sitemap
URL. An optional path glob and query narrow the results. The tool reports
candidate links and which sitemap listed them. It does not open candidate
pages. Use `browser_read_pages` to verify their current contents.

For a text read, `research_query` prioritizes captured link indices and passage
offsets. Original URLs, publisher order, and captured text remain available.
A lower-ranked passage can still carry a required fact.

For unfamiliar public pages, `layout_goal` on items or detail entries allows
one structured model choice of CSS selectors per batch. Every page is read
using its ordinary extraction. Crawl4AI applies learned selectors on the
original tab when the layout model returns a usable selection. Complete
listing schemas can be reused on subsequent reads. Learned detail schemas are
reused only for the same URL and scope.


`browser_preview_links` returns bounded anonymous title and description
previews for exact public candidates. It preserves the requested URLs and
returns ranking indices. A preview is a navigation clue. Verify claims by
reading the relevant page in the browser.

Independent public page batches use Crawl4AI's semaphore dispatcher on the
same managed browser tabs. Nullion keeps per-page progress and can return
completed reads if another page times out.

For a virtual list that reuses DOM rows, set `virtual_scroll.container_selector`
with an observed container and use an `item_schema` with a title and link.
Distinct URLs remain distinct when labels match. Coverage shows when the
sampled windows did not reach the end of the list.

Public image collection extracts native images, lazy attributes, responsive
`srcset` variants and publisher metadata from existing HTML. The existing
download and artifact checks still govern selected image bytes.

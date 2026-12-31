# Code map

Part of [Runtime architecture](architecture.md), which holds the core rules.

| Area | Source |
| --- | --- |
| Chat and context | `src/nullion/chat_operator.py`, `turn_context_policy.py` |
| Going on after an approval | `src/nullion/approval_continuation.py`, claims and jobs in `approval_resume.py` |
| Dispatch and amendments | `turn_dispatch_graph.py`, `messaging_turn_graph.py` |
| Tool execution | `agent_orchestrator.py`, `tools.py`, `runtime.py` |
| Presentation and files | `response_sanitizer.py`, `artifact_lifecycle.py`, `picture_files.py` (opening pictures), `static_html.py` (pages without scripts) |
| Messaging delivery | `messaging_adapters.py` and each platform's `*_app.py`, recorded voice messages in `voice_messages.py` |
| Final answer of a request | `agent_turn/completion.py`, an answer that was handed in earlier in `agent_turn/held_answer.py` |
| Saved connections and MCP | `connection_setup.py` (add, change, check, remove), `connector_mcp.py` (the protocol), `mcp_input.py` (what a card shows of a tool's input) |
| Phone app | `phone_app.py` (who may do what), `phone_chat.py`, `phone_history.py`, `phone_store.py`, `phone_link.py` (the connection), `phone_envelopes.py` (keys and sealed messages), `phone_libraries.py`, `phone_service.py` (keeps it running), `phone_push.py` (alerts), `phone_settings.py`, `phone_own_server.py` (the person's own Cloudflare account), page and server in `phone_server/` |
| The person's other chats as context | `other_chats.py` |
| Recurring work | `crons.py`, `cron_delivery.py`, `app_deliveries.py`, `doctor_crons.py` |
| Live observations | `live_tracking.py`, `live_tracking_tools.py`, `tracker_cart_step.py`, `tracker_order.py` |
| Own trackers, jobs and reminders named in a message | `known_items.py` |
| Browser | `plugins/browser_plugin/` |
| Limits for terminal commands | `command_sandbox.py` |
| IDs that no person sees | `internal_ids.py` |
| Web controls and API | `web_app.py` |

For contributor workflows and verification boundaries, use [Testing](e2e-testing.md)
and the repository's `AGENTS.md`. Runbook commands should derive runtime paths
from the active instance, not a contributor's personal checkout.

Completion evidence accepts both textual and structured location fields. A valid
place object from a source adapter must not invalidate the accompanying current
data merely because it is not a display string. Empty, failed, and control-only
place objects remain invalid. This validation uses output schema fields and adds
no classifier or extra source lookup.

A mixed delivery selection can retain completed documents, workbooks, and data
exports while returning only linked HTML members for portable packaging. The
producer receives separate linked and retained path lists and must reuse the
finished outputs. The selector still verifies candidate file signatures and
rejects unknown or changed paths. Native spreadsheet CSV and TSV variants remain
plain data exports; they cannot satisfy or inherit a workbook's embedded-media
requirement.

Current validated output exclusions supersede an older task frame's matching
attachment requirements during fulfillment. Optional tool continuation metadata
may advertise further reads, but cannot reopen a resolved file-identity scope or
a final action receipt after all explicit requirements are complete. Inspected
text and delivered image previews remain answer evidence, while filename-only
searches render compact inventories without attaching their inputs.

Normal chat scope identifies recurring scheduling separately from live tracking.
An executing cron blocks both scheduling and live-tracker control capabilities;
that execution deny policy must not classify live-tracker tools as recurring
scheduler actions in an ordinary chat.


Failed CDP connections disconnect their own Playwright driver with a bounded
cleanup deadline before using the existing raw-CDP fallback. Cancellation clears
the same owned transport reference. Cleanup never closes the borrowed browser;
a stalled disconnect must not block every later browser operation.


Filename-only discovery preserves a composed answer that names a verified file.
An internal `MEDIA:` pointer is not a composed filename answer. When source
attachment delivery was not requested, that pointer cannot invent a new artifact
requirement or leave an attachment-success receipt after the file is suppressed.
Runtime-generated evidence previews fall back to the verified filename inventory;
inspected source answers and explicitly requested existing-file delivery keep
their separate contracts. These checks use tool schemas and protocol metadata,
not user-language phrase matching.


Connector scope metadata distinguishes source resolution from source selection.
A verified source with `source_resolution_required=true` and
`source_selection_required=false` still needs an exact read-tool scope; it is not
permission to invent account choices from a supported-service catalogue. A
terminal answer in that state triggers at most two LangGraph resolution nudges.
Failure to resolve then returns a typed terminal failure and prevents another
outer recovery loop. Genuine source-choice states retain their numbered options.
No new classifier, provider probe, or inventory call enters ordinary chat.

An existing workspace edit that needs a managed delivery copy retains its
basename inside a unique private export directory. The original edited file is
source state; only the named export is deliverable. Delegated external bundles
share one export namespace and retain relative paths among selected files,
without copying unselected parent contents. Exact native filename literals take
precedence over partial filename tokens during alias selection. The common
attachment protocol reads the complete path on its line, including spaces,
Unicode and quoted paths; normal root and delivery-role checks still apply.
Transport directive lines are excluded from filename preferences: an internal
attachment path cannot select an output or displace another selected artifact.

Web archive resets persist only the owned conversation's reset event and active
frame change through bounded SQLite persistence, without waiting for a full
runtime snapshot. The archive operation runs outside the Web event loop. Scoped
checkpoint rows use their real collection tables, task frames use frame identity
rather than branch identity, and late reset/frame writers respect reset times so
they cannot remove a newer frame or reactivate an older one. History-retaining
archives continue to expose saved chat evidence for a later fresh conversation.

Weather and market reads return their full structured receipts to the primary
producer. `direct_read_complete_request=true` is a read-scope hint, not proof
that a current-value template answers a date, period, units, field or comparison
question. The producer selects the relevant observations and applies the shared
presentation policy; no independent reviewer or extra intent classifier is added.
When no model is available, the native weather fallback preserves every dated
daily forecast rather than silently selecting the first row as “today”. Weather
geocoding uses structured locality/region fields for a compact place label while
preserving the exact resolved coordinates and source provenance.

Live notification delivery persists the exact notification audit event with a bounded
SQLite upsert. Durable chat history and the live notice ledger own delivery receipts;
a full runtime snapshot must not block `finish_notice`. If the secondary audit write
is temporarily busy, the event remains in memory for the normal later checkpoint
without turning an already delivered notification into a failed send.

A typed artifact delivery contract uses the configured artifact model deadline,
including the research-to-production handoff before a producer is visible.
Keeping source access during generation must not silently revert to the shorter plain-chat deadline.
Plain turns keep their existing deadline and do not gain a classifier or extra model
call. Model timeout diagnostics record the deadline used at the failed invocation.

Declared output formats supported by selected registered producers remain output
requirements even when a research tool also emits that format as incidental
source evidence. Optional producers stay optional; the runtime does not invent
another mandatory action. Native model interruptions without a final file retain
their cause in the shared artifact manifest, so Web and messaging delivery report
the interruption rather than replacing it with a generic attachment failure.

The existing search-plan model may declare `source_discovery_required=false`
for a comparison of finite requested subjects or properties. Every required
subject and fact still needs its own grounded completion coverage. This flag
does not waive discovery for a comprehensive search or a broad negative
conclusion, and older plans retain their conservative discovery requirement.

`spreadsheet_create.rows_source` reads a complete local JSON table through the same
workspace/approval boundary as other local file reads. It accepts a JSON array or
explicit top-level rows/columns keys, rejects mixed inline/source tables, limits input
to 16 MiB and 100,000 rows, and retains explicit row-count validation. Archive inventory
references advertise this generic table input so a compact preview does not become
an empty workbook or a partial reconstruction. Source JSON remains internal.

Multi-sheet row counts have explicit scopes. Top-level `expected_rows` remains
the total across every worksheet. Each `sheets[i].expected_rows` validates only
that sheet's data rows, excluding headers and other sheets. A four-entity table
can therefore coexist with summary and assumption rows. Mismatches report the
scope, JSON pointer and actual worksheet counts before writing a file.

Archive extraction reserves an empty destination atomically. An existing destination
is preserved and a fresh permitted sibling is used, with its actual path returned
in the tool receipt. If the permission boundary allows only the existing destination,
the tool requests a new permitted destination instead of merging or overwriting.
Follow-up transformations must use that extraction's inventory or actual directory;
files from earlier requests cannot silently join its data set.

Session stop persists only the cancelled conversation through a bounded scoped
checkpoint and runs that persistence off the async event loop. A busy secondary
write cannot reverse an effective cancellation. A stopped-session timestamp clears
its persisted active frame without clearing a newer frame written by another turn.
A SQLite checkpoint writes only the events, audit records and conversation events
added since the last committed one, plus the newest 256 that may have received a
late detail. `SavedHistory` holds that position. Under the write lock, the row
count, last row ID and last row prove that nobody changed the saved rows. New rows
of other processes are kept and read into memory. Any difference, a replaced list
or a failed merge falls back to one full merge and comparison. Positions move only
after the commit, so a failed save is written again. Unknown history rows are
never deleted.

Full SQLite checkpoints encode payloads and compare existing rows before dirtying
pages, limiting the time rollback-journal readers are excluded from the database.
Restarted runtimes initialize their checkpoint fingerprint with the same canonical
hash used by later saves. An unchanged local snapshot skips a full save even if
another process has written to the database. This does not acknowledge that other
snapshot: the next real local change must still merge it, and Telegram must still
refresh before treating it as loaded. A forced save or missing checkpoint still
writes. The smaller state collections are still built and merged in full; scoped event
saves remain the preferred hot-path operation.

Web and Telegram background checkpoint requests use the same coordinator and
coalesce per runtime. Current-turn conversation/head/ingress receipts are written
incrementally, including commands without a chat head. Telegram completion no
longer waits for a full snapshot; action and approval commits remain synchronous
at their existing native boundaries. A runtime's own completed snapshot signature
avoids an unnecessary full reload; another writer's unseen signature still needs
refresh. Full snapshots remain proportional to retained state and are not a
replacement for scoped foreground writes. A forced request arriving
during a normal save forces the next pass; it does not force every later pass.
Worker cleanup is bound to that worker's ownership token so a retiring worker
cannot clear a newer worker's pending requests. Failure to start a worker clears
its queue ownership so a later request can try again.

Unset streaming and thinking-display settings are authoritative indexed values;
they never fall back to copying full history. Recent artifact receipts are read
from the bounded current conversation index. Initial context uses compact
capability awareness for discovery/native read scopes, retaining profile, memory,
consent rules and exact tool discovery contracts. Connected-source, scheduler and
artifact scopes keep their richer context, loaded after structured selection.
Registered read-only tools use their metadata for this decision, including the
initial uncached scope; an installed native read does not force a full contract.

Composite adapters may attest that an invocation executed only declared native
reads. The registry binds that receipt to the invocation and accepts only its
registered read operations. Generic action-receipt enrichment preserves native
metadata and does not describe an attested read-only invocation as an action.
Selected-parent observations retain those facts and their timestamps across
successive follow-ups, while action contracts and permission grants are excluded.
A substantive answer is not replaced merely because it does not repeat search
snippets: the primary agent owns its response to the current question.

Source-result compaction branches on adapter-owned collection declarations,
including collections returned by composite tools. Large model views retain row
order, record counts, declared identity/context columns and original JSON
pointers. Clipped values and omitted columns are explicit; exact records remain
in the request-owned receipts and are accessible through retained inspection.
Provider call-id ambiguity prevents replacing history blocks, but does not deny
inspection of exact request-owned invocation ids. Extraction, artwork, report
content and source-verification logic continue using the original receipts.
The model view also preserves native-read strategy and its declared adaptive
continuation. A native preflight does not imply that the interactive controller
ran; the primary can select that continuation when page evidence leaves an
interactive requirement unresolved.

Research recovery and comparisons remain primary-agent reasoning. Existing
inference receives focused guidance after observed discovery or an external
source failure, without a reviewer, extra classifier or execution cap. A failed
provider is distinct from absent availability; alternative routes must respect
the user's source restrictions and consent. A shared comparison instruction
normalizes quantities, calls for explicit arithmetic and distinguishes identical
specifications from functional alternatives. No calculation tool is required.

`ToolSpec.independent_batch` declares the array argument and explicit independence
flag for a read tool. The shared tool graph validates each adjacent model call
against its schema and adapter preflight before combining matching arguments
within the declared array limit. The effective model transcript retains the
actual merged invocation/result; a runtime audit records the original call IDs.
Current-tab reads, different sessions, dependent plans, approvals, writes and
invalid/blocked read plans remain separate. Browser reads retain their native
two-tab concurrency limit; search batches use the same generic contract.

Text previews use the shared `LatestTextUpdateQueue` on Telegram, Slack and
Discord. Model token callbacks never wait for transport edits: at most one edit
is in flight and the newest draft replaces older queued drafts. Finalization
discards obsolete queued previews, retains ownership of the in-flight send,
and applies final formatting to the same message. Completed answers are sent
immediately on Web and Telegram rather than replayed as artificial streaming.
An unsuccessful final edit withdraws the draft before fallback
delivery; a draft is also withdrawn when a decision or attachment owns the final
response. Paragraphs of a research answer that were shown early (`answer_preview` events) stay until the final message
is there, and become it whenever it is one plain message. Typed already-delivered metadata survives response unwrapping.

Interactive actions attach observation listeners before sending the action in
the selected tab. Network events record same-origin request and response facts.
A visible readiness landmark establishes result, empty, or error state. The
current capture and typed observation are returned together so a slow result
can be inspected without replaying an action. The browser worker carries observations
through the same tool and progress contracts.

Native browser tools try one bounded reconnect to the configured browser after a
verified connection failure. Observation/navigation operations may replay; clicks,
submissions and other uncertain actions do not. Reconnect restores uniquely
identified task pages and never guesses between duplicate URLs. If reconnection
fails, typed `user_choice_required` state pauses the run instead of triggering
completion retries. The common `UserMessage` contract presents numbered recovery
choices. A user-selected headless session applies only to that task, preserves
the configured browser and other tasks, and is passed to the isolated SDK worker.
Public-page work need not be signed in; account-only work may still need the
original session. This recovery adds no model decision to ordinary requests.

Auto/CDP controllers select one managed endpoint: the normal CDP setting wins
over the older SDK-only override. A controller attach/capacity failure returns a
typed `alternate_tool` handoff to ordinary browser tools on that existing session.
It cannot silently launch an independent browser, discard the login, or claim the
request is complete. Native browser opening/reading resolves the control handoff;
the primary producer still completes the user's goal. Shared-browser shutdown
detaches the controller rather than killing the user's browser. The explicitly
non-interactive Playwright mode can use workspace-owned independent SDK state,
with a storage-state lease and the configured visibility, without borrowing another
browser's login. The SDK restores cookies and origin storage from a private workspace
snapshot across worker restarts. A fresh snapshot before shutdown preserves sign-out
without merging deleted cookies back from older state. Browser scratch profiles and
files remain temporary; managed Auto/CDP profiles remain owned by the existing browser.

Scheduled execution leases include process ownership. On POSIX, a verified dead
owner can be reclaimed before expiry; live owners remain protected. Legacy tokens
and platforms without a safe liveness probe retain their bounded expiry grace.
Startup reconciliation must preserve runs owned by another live process. An
interrupted owned run from the past 24 hours produces one durable, retryable notice at its configured
delivery destination, without waiting for the repeated-failure threshold. The
notice explains the missing result and how to request another run. It honors
notification opt-outs and does not replay actions automatically: effects completed
before interruption may already exist. No new model call is needed for recovery.

Connector metadata resolution verifies only that a quoted source reference occurs
in the current or structurally linked user request. That quote alone does not
establish selection of a specific account or permission to read it. Resolution
receipts and bounded recovery instructions preserve the original request's
source-choice and consent requirements. The agent can resolve an explicitly
selected source from metadata, or return to typed connector discovery with
`source_user_requested=false` to request the numbered source choice. This uses
existing scope turns rather than a classifier on ordinary chat requests.

Oversized scope results retain their typed source-selection, permission,
scheduler and artifact contracts in chat history, Web history and startup
maintenance. Optional connector catalogues are omitted from the compact
receipt rather than replacing the whole scope with a JSON text preview.
Source-choice options retain only compact provider labels and read-tool
metadata. A truncated source quote cannot retain a verified-evidence claim.

Tools tagged `required_scope_only` remain unavailable when merely listed as optional alternatives. An exact validated requirement activates them without a new classifier call. Plain chat retains its existing fast path. Presentation cleanup preserves multiline answer bodies and facts identified by declared source-record identities; mentioning a tool in a data table does not make that table a disposable status paragraph.

Scheduled-delivery audit records and chat turns use exact bounded SQLite writes across Web and messaging. Busy writers retry captured receipts off the delivery path; they do not delay terminal job status behind a whole-runtime snapshot. Attribute evidence may serve as non-entity background context; interface controls still cannot be promoted to entities or background facts.

Material fact requirements keep stable identities while accepting later completed source adapters with registered read/source-evidence metadata. This changes admissible proof, never invocation permissions or action requirements. Large source histories retain bounded declared identity paths without misrepresenting truncated content as complete source records.

PDF text positions are measured at text-drawing operators. Extractor text buffers may flush after the graphics transform changes; using that later transform can falsely place valid text outside later pages and trigger needless regeneration. Font metadata still comes from native extraction; neither method claims pixel inspection.


Raw CDP navigation correlates document-ready lifecycle events with the returned
frame and loader identifiers. Queued events from older documents cannot finish
a new navigation. Same-document navigation uses its own event, and provenance
comes from the observed document URL, including redirects, rather than the
requested argument. Protocol reference: [Chrome DevTools Page domain](https://chromedevtools.github.io/devtools-protocol/tot/Page/).

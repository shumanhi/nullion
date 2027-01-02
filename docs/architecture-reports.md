# Report details

Part of [Runtime architecture](architecture.md), which holds the core rules.

## Conditional scheduled reports

Cron expressions use the job's stored `schedule_timezone`; a New York schedule
therefore keeps its local time across daylight-saving changes. A structured
`execution_window` with `mode: daily`, `timezone`, `start_time`, `end_time`, and
`weekdays` can additionally prevent early manual or delayed runs from performing
work outside a permitted local interval. Weekdays are Monday=0 through Sunday=6;
intervals include the start and exclude the end and do not wrap midnight. The
scheduler remains enabled outside that interval, and no provider is called.

Report recovery uses the existing composition call to evaluate explicit saved
no-delivery conditions. A withheld result must quote the saved condition and cite
current runtime or successful source evidence in a request-bound schema. It
produces no placeholder artifact, no automatic research continuation, and no
scheduled notification. Failed sources and uncertain conditions do not establish
a no-delivery outcome: useful partial reports remain deliverable. Manual runs
receive a brief explanation when a condition prevents a report. An interrupted
job can attach retained findings in its missing HTML, PDF, Markdown, or text
formats. Valid files already selected for delivery retain their original producer
receipts. A failed render leaves that format outstanding, and the scheduler can
still send the files it has or publish the findings in chat. The report receipt
binds the delivered bytes to the request and records the result as partial.
Recovery metadata stays internal.

## Compact scheduled report presentation

The same contract passes through delegated scheduled tasks and grouped report
summaries. Transport adapters only render, escape, split and deliver the resulting
message. Attachment cleanup preserves paragraph and list boundaries. Invalid
presentation metadata falls back to usable public content without another model
call or a new publication gate. Plain chat and legacy plain-text reports retain
their existing paths. Artifact contents and completion decisions remain separate
from presentation.

Source-answer grouping retains explicit title and field selections across a
cosmetic repair for the exact same evidence set. A grouped point's advertised
schema requires title identities. Repair diagnostics list compatible captured
roles and same-capture entity anchors; they never reclassify source records or
join different snapshots. Partial recovery first keeps an independently valid
quoted field group together before separating incompatible records. Specific
selected source limitations remain visible without an additional generic assembly
failure note; completion stays false when answer preparation failed.

This is a presentation repair path, not independent factual verification or a
guarantee that a model judgment is correct. Missing actions, source observations
and files still require execution or a concrete limitation. Ordinary requests
gain no extra classifier or model call.

The browser adapter can report pending controls by captured source/control
identity. A current enabled prerequisite keeps a partial browser step resumable,
even if its report requested termination. Disabled, stale or unknown control
references do not cause continuation. This signal permits neither purchases nor
automatic UI mutations; the normal browser executor and permissions still apply.

A browser step may instead return `next_action=user_input` with a typed missing,
ambiguous or conflicting prerequisite. Its source id and exact quotation must
match the current captured document/control, including the final page capture.
The first such question of a task goes back to the browser model once (`_check_the_question`),
beside the person's request: what a page shows before anything is set is only its default, and an
answer that the request already gives is set on the page. The same question again is asked.
It is also asked if the model does not answer that second look, and at once if something may already have been sent.
The adapter then ends the SDK step and returns the existing shared numbered
user-choice contract, preserving partial findings without starting another source
search. Primary and browser agents share input-resolution guidance: use saved
profile values first, verify the meaning of selected values and repair conflicting
selections before interpreting results. This is not a vendor-specific address
resolver or an additional classifier/reviewer, and a typed clarification does not
grant permission to act.


Native-tool report corrections do not require a browser source-selection
verdict. The completion parser receives whether a source-answer selection
actually exists; a null verdict is valid when it does not, while an explicit
false verdict or an unverified actual selection still rejects the correction.
Required outcome coverage, positive receipts, consent and artifact verification
remain independent. Diagnostics distinguish that source-selection mismatch
from other correction coverage errors.

The shared report contract also carries optional root `extra_details` for report-wide
explanations and methodology. The common renderer includes that expansion only in
detailed mode, including the saved detailed preference for a `default` report.
Required outcomes, amounts, dates, action exceptions and material uncertainty stay
in the visible item fields. Common action totals appear once; the footer is not a
second summary or verification narrative. Original generation, recovery, delegated
reports and grouped summaries share this contract without another model call,
prose classification, output truncation or changes to artifact contents.
Synthesis-only scheduled helpers receive the same contract when their producer
has typed report metadata. They may replace that report with a valid shared
`report_message`; an unstructured or malformed editorial rewrite preserves the
producer's existing answer. Group summaries retain report ownership after a
cosmetic `content_fallback`, so a later summary does not discard the policy.

`TurnResult.prepared_answer` retains the composed public answer across delivery
boundaries. Its request, text, source and selected-file binding must still match
before a transport preserves it. It is not a fulfillment or upload certificate.
Fallback delivery cannot replace that answer with generic grading prose.

`completion_pipeline.CompletionCheckpoint` binds a producer terminal decision to
the original request, final answer, execution/approval state, tool receipts and
selected file bytes. Common chat recovery, structured continuations and history
fallback consume that same checkpoint. They cannot restart a published partial
answer with a fresh budget. Changed requests, drafts, receipts, approval state or
selected files invalidate it; transport annotations do not. Registered unfinished
actions remain unfinished. The checkpoint controls ownership only: it grants
neither fulfillment, permissions nor delivery acknowledgement. Scheduled report
execution publishes its checkpoint after report composition, not at the earlier
research-to-report handoff.

Producer inspection calls in one model response share the existing 24,000
character view budget. Unshown windows return `budget_exhausted` descriptors and
remain available on subsequent responses. Fresh exact windows are preserved;
the retained index does not repeat those same windows. Archived previews and
rebuilt inspection windows share the model history budget. These limits affect
the model view only, never original receipts, exact facts or tool-call counts.

Scheduled report prompts delegate presentation policy and the report schema to
the common `chat_text` contract. Only scheduled title ownership and execution
context remain in the scheduler wrapper. Compact reports place provenance once
in sources, routine shared outcomes once in shared details, and process/audit
narration in optional expansion. Required decision facts, discrepancies and real
coverage gaps remain visible; detailed reports keep optional expansion.

Runtime persistence and scheduler sidecars share one OS file lock per canonical
database path. Nested calls on the same thread reuse the outer ownership rather
than opening another handle and waiting on themselves. Only the outer context
releases that lock, including on exceptions. Separate threads and processes still
acquire the OS lock; forked children cannot inherit the parent's reentrant
ownership. This applies to full checkpoints, scoped writes and scheduler leases
without changing their SQLite transaction or scheduling policies.
Secondary chat and scheduled-delivery receipts share bounded foreground writes
and a coalesced retry worker per database path. SQLite busy/locked errors defer
these exact rows without replacing an already prepared response or replaying
tools. The worker retains the originating store and rows across runtime reloads;
primary actions, permissions and approvals keep their existing durable-commit
requirements. Corruption and other permanent foreground storage errors still
surface rather than being misclassified as contention.

Loading or validating persisted conversation events builds the history indexes
with execution observers suspended. Restoring a snapshot must never publish old
diagnostics as new tool/model work, write them back through the current cron's
sink, or replace their run identity. Live observation resumes after hydration,
including when invalid history raises an exception. Scheduled sinks also reject
events already owned by another job or run.

A lease-based interruption is provisional health evidence. A later terminal
receipt for that same execution replaces it, including an approval pause; it
cannot overwrite a newer attempt's status. A task waiting for budget approval
must not remain classified as interrupted after its pause is durably recorded.

Activity rows use the shared run-activity renderer on every surface. Only
allowlisted structured summaries, such as message/event counts and a deferred
run receipt, supplement the tool name and status. Arbitrary tool output, raw
errors, URLs, filenames, and internal repair instructions remain in execution
evidence rather than being copied into activity cards or final reply traces.

Native extracted inventories carry complete extension totals from the actual extracted
entries, excluding skipped metadata and unsafe paths. The JSON source and compact
source handle retain the same totals. Historical tool lookup preserves bounded
source handles, record counts, and valid totals without expanding their private rows.
These remain references to the selected past observation, not fresh action authority.
A workspace search count must not substitute for an owned inventory
when preparing a later export.
Source handles take priority over expendable recent tool previews inside the
existing bounded history budget, so later reads or writes cannot erase them.
This work runs only for an explicit history lookup and adds no model call or
filesystem scan to an ordinary chat turn.

Scheduler inventory identity guidance survives both primary model projection and
repair projection. Full names retain distinguishing suffixes; detailed row
sampling must not shorten names or stand in for the complete typed page index.

Web active and archived history share one restore renderer. Stored
`runtime_turn_id` metadata restores the visible bubble's identity and completed
turn registration. Reconnect and terminal delivery can therefore recognize the
existing reply rather than creating a second bubble after reload.

Browser execution, source observations and output delivery have separate
outcomes. Failure or timeout can retain exact captured observations. Those
observations can support a partial answer, while mandatory unobserved results
remain pending. Browser cleanup tracks the target and its owner even when an
action or connection fails. The public page worker publishes its captured
batch atomically before waiting for tab cleanup. The caller gets those pages
at once, while the worker closes its tabs and exits in the background under its
own browser lease. Each batch has its own worker process. While one batch is
read, the worker for the next one loads its code and Playwright and then waits
up to two minutes for that single job. It attaches to the browser only with the
job. An unused one ends by itself, and one that fails before it begins is
replaced by a new worker. The worker applies a browser-enforced
popup restriction to the documents in task-owned tabs. The shared reply boundary
uses capture scope and page ownership to preserve verified excerpts and handle
verbatim copies of whole pages.

A first model step that takes longer than three seconds may be planning to read
pages, so the page-read worker loads meanwhile. Only the clock and the offered
tools decide this, so it is the same for every model provider. No page opens
before the plan is complete, and an unused worker ends on its own. Scheduled jobs
do not load one early.

Read-handler timeouts and empty search result sets declare invocation-scoped
failures. Recovery preserves the reader for other sources or queries, including
its visible scope receipt. Tool-wide outages retain their retirement behavior;
identical failed calls remain subject to existing bounded recovery.

The shared final presentation boundary applies the same sensitive-value redaction
before adapter delivery and durable chat storage. Redaction preserves Markdown
link boundaries, following URL parameters, and quoted secret delimiters, and is
idempotent across repeated delivery/history passes. No classifier or formatting
model call is added to ordinary turns.

Media settings changes refresh the registered media adapters as well as configuration metadata. Web settings saves and the shared Telegram/Slack/Discord service reload use the same refresh helper. Enabling generation exposes its tool without restarting; disabling removes it. The messaging service fingerprints media configuration and rebinds only when that configuration changes, preserving ordinary-turn and unrelated-setting fast paths. Existing file, consent and transport checks still apply.

Missing-file failure content is shared by fulfillment, artifact finalization and platform delivery. When a producer returns a typed HTTP rejection, each boundary delegates to the same actionable explanation instead of replacing it with a generic attachment notice. The latest failed producer receipt takes precedence over an earlier corrected-plan rejection. This changes failure content only; attachment requirements, valid-byte selection and completion status remain enforced.

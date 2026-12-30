# Recovery details

Part of [Runtime architecture](architecture.md), which holds the core rules.

A bare "Done." after finished work is not raw tool text. `agent_turn/finalize.py` asks the model
once for the result. It then keeps the short answer only if every step completed and the last one
was not a page or mail read (`_short_answer_stands` in `agent_turn/receipts.py`).

## Shared workflow recovery state

Report-recovery evidence budgets reserve space for later source families and
retain account record identities, check scopes, date bounds and result counts.
Repeated identical hydrated reads do not crowd out later checks or receipts.
Truncated content remains marked as truncated. The connector email adapter
exposes page completeness and continuation tokens; only adapters with actual
pagination support advertise that input in their tool schema.
When a group of messages is larger than the reads left, `email_read` opens as many as
fit, in the listed order, and reports the rest as `not_opened` (`reads_part_of_batch`).
The receipt stays failed, so a partly read group never counts as complete.

A message lists its links once each (`_gmail_message_links`), those with a label first and addresses from the plain text
last. The label is what a reader sees, for an image button its alternative text. Links that share one label, such as the
same button under several offers, also carry the text around them as `context`. That works only when each offer and its
button share a part of the message. Offers in one table row with their buttons in the next stay without context. A read
message keeps all its links with their whole addresses. Only a limit that protects memory can leave one out, and
`links_omitted` counts it. The model sees the first few (`short_email_links`) and how many others there are. An address is
never shortened, because a cut one opens nothing.

When the ChatGPT plan behind a Codex sign-in is used up, the model client raises
`ModelUsageLimitError` with the reset time. The turn doesn't try again.
`model_failure_notice` writes the one sentence that every surface shows, with the reset
time in the saved time zone. A short rate limit keeps its normal retry. A question asked
after the reset checks the model at once.

Saved-task execution carries a typed `execute_saved_task` phase and the saved
job identifier. Recurring enabled/disabled state does not determine whether an
already-dispatched one-off run may execute. Local working files and checkpoint
writes are distinct from registering or changing background work; every normal
permission and approval boundary still applies.

When an approval in Web needs the model to continue, the approve route readies the
default model before it saves the decision. If its provider cannot start, the
route returns the reason and leaves the approval waiting, with no claim taken and
nothing run. The startup provider never answers in its place. An approved call that
needs no model still runs.

Reusable-tool catalog receipts distinguish the current operation from the saved
definition's execution history. Save and read metadata use `execution_verified`;
only the actual run receipt uses `verified` for its validated execution result.
A successful save therefore proves persistence without claiming the code works.
Catalog searches include a typed `tools` collection, a returned-row `count`, and
`has_more`, including an explicit zero-result search. These receipts remain
citable independently for requested search, save, and run requirements; a save
or read cannot substitute for a required execution.

An execution-only internal file prerequisite (`constraint` with
`delivery_required=false`) can cite its current runtime-bound working-file
record when the producer is eligible and the record is explicitly internal.
An explicit file creation action can use its current file record only when the
matching positive producer receipt is also present and eligible, whether the
file is selected for delivery or remains internal.
This verifies the intermediate file without attaching or narrating it. It does
not allow a generated artifact to establish external facts or user-facing
constraints, and a superseded execution receipt alone cannot prove current
working-file contents. An unbound artifact-record claim is rejected.

When source discovery only prepares accepted background work, the foreground
material contract can be setup-only. That phase requires a real accepted
execution receipt and action rows eligible only for the accepted setup tools
and registered read-only preparation tools, with an accepted setup action required;
configuration constraints and internal preparation remain independently checked.
It does not demand search coverage of future matches. The request-bound cache
retains this applicability decision, while any immediate source fact,
comparison, researched file, or other action retains ordinary source coverage.

Scheduled report recovery reserves a bounded identity/status inventory before
allocating source excerpts. Large email bodies cannot consume the space needed
to represent later calendar checks or action receipts. When compact details are
insufficient, the report composer can use the shared typed evidence inspector
once against retained outputs from that run; it cannot invoke tools, read
files, gain permission, or access another request. One rejected inspection may
be corrected, and repeated invalid requests fail explicitly. Source-data
omissions are unknown rather than proof that a check did not run.

Scheduler inventories expose an offset, stable inventory version, completeness
flag and continuation offset. Model-context compaction keeps identities before
long task instructions and preserves structured pagination. A sampled history
page is marked as a sample and cannot advance its cursor past unseen jobs. A
changed inventory invalidates an old continuation version instead of silently
skipping or duplicating jobs.

The cron create/update API accepts an explicit `schedule_timezone`. Valid IANA
timezones are retained with the job and its next-run calculation; invalid names
are rejected without changing the saved job. Omitting the field retains the
existing local-default behavior. Disabled manual replay clones can therefore
preserve the original schedule and timezone without activating recurrence.

Cancellation stops scheduled report repair and continuation. Completed receipts
remain available for diagnostics, while cancellation is recorded separately from
an incomplete report or source failure.

Tool workflows use `workflow_recovery.py` inside the existing agent graph. The
controller records terminal tool facts, invocation signatures, unresolved
failures, successful repair receipts, and a request-scoped recovery budget. Its
identity includes the principal, conversation, and goal. Same-request recovery
and approval continuation retain this state; an unrelated request cannot inherit
its authority or evidence. Amendments still use the existing task/frame context.

A failed call with a validated repair contract contributes a compact checkpoint
to the next existing model round. It does not start a new classifier or require
a second provider. At most two distinct recovery checkpoints are injected per
request; repeated unchanged failures add none. The existing tool-failure,
iteration, timeout, cancellation, and approval limits still apply. Discovery
remains bounded by `RequestRecoveryContract`, including account consent and the
original allowed actions. Completed action receipts remain the authority for
avoiding duplicate writes.

Goals and their proof stay in memory while a request runs. A paused request keeps
them in its own saved record. The `workflow_checkpoints` SQLite rows only say which
requests are at work, with phase, revision and time, so that nobody restarts Nullion
in the middle of one. They hold no goal, proof or page, and nothing is resumed from
them. `end_progress` removes the row on every way a request can end, also after an
error. Doctor's hourly `clean_up_requests` removes rows older than a day, which a
crash or an earlier version left behind. How the goals of a request ended, by kind, status
and number of proofs and without any text, is one `conversation.goals` event. SQLite contention does not abort or repeat a
completed action. Ordinary text turns allocate no checkpoint and perform no
checkpoint database access.

Adapters can declare `ToolSpec.observation_setup_tools` and return structured
`observation_setup` prerequisites. `observation_replay.py` validates those calls
against the current registered schemas and permits only bounded, dedicated READ
tools. Live workers replay them at worker startup, in a job-owned session, without
changing matcher indices or baseline history. Browser item extraction records
the actual rendered source URL so a different process or restarted worker can
load a fresh page instead of borrowing a process-local creator tab. All steps
share the job session; an identical navigation already completed in the same
check is reused. New portable observations default to `source_refresh: navigate`:
later checks reload the saved source in the same worker tab. Explicit
`source_refresh: reuse` retains the loaded DOM for a verified self-updating source;
existing saved choices are preserved. A verified missing page
invalidates only the worker startup receipt and permits one reconstruction.
Worker session namespaces derive from adapter-owned source recipes, with
context-bound creator aliases excluded from recipe identity. Distinct recipes
retain distinct pages; equivalent reads and explicit prerequisites share a
source namespace. Prerequisite completion receipts include their actual target
context, so a past navigation on another page cannot satisfy the current read.
Terminal and paused jobs release only their own resources.

Stored schedules optionally carry `execution_window` with an explicit `fixed`
or `rolling` policy (`workflow_validity.py`). No dates are extracted from task
prose. Fixed windows stop after their authorized end; rolling windows produce a
fresh date range in the configured timezone on every run. Legacy schedules have
no policy inferred for them. Ambiguous choices require normal numbered user
clarification. The policy does not assert that a source published data or that
an action was completed.

A failed portable observation may use `observation_recovery.py` when its adapter
explicitly declares editable `observation_repair_parameters`. It inspects only
tool-declared, bounded READ prerequisites, asks the configured model for one
schema-validated argument update, and executes one fresh read. Fields outside
the adapter's repair contract, source projection, session binding, matcher,
permissions, and condition remain unchanged. Browser item reads permit selector
repair while retaining the original section heading, collection limit, and projection.
Browser snapshots include bounded, observed region locators, headings, and link
counts so repair decisions can refer to the actual rendered structure.
Successful condition evaluation and the current job lease are both required
before the replacement probe commits. Unknown results, denied access, invalid
proposals, cancellation, and expiry never save the proposal. Ordinary polls do
not invoke this repair model; unresolved checks retain the existing pause and
notification policy.

## Progress during completion recovery

A partial producer may select exact `retry_tool_names` from its supplied tool
catalog. The runtime validates that structured selection, focuses the resumed
registry and retains completed reads/actions, page-chain evidence and the exact
report identity. The partial file remains a fallback while execution continues.
Its request/file digest prevents unchanged incomplete bytes from activating the
file-exists completion shortcut after a later source read. A changed report gets
the delegated content verdict before it can become complete. Failed recovery
retains an unchanged valid partial file; it does not generate replacement copies.

Consumed source results larger than 8,000 characters are eligible for archival
previews before the aggregate 64,000-character tool-history target is reached.
This is a model-context optimization, not a source, output, or execution limit.
The newest source/inspection batch, media blocks, request amendments, action
inputs, and original receipts remain intact. Repeated presentations of one
cached receipt and repeated nonexecuted argument failures use typed references
to the newest equivalent contract, retaining one complete visible copy.
Ambiguous or repeated protocol ids keep their original evidence in full rather
than guessing ownership or generating self-references. Different schema constraints, executed
failures, approvals, and distinct action receipts are not merged. Exact original
outputs remain inspectable; an omitted preview field never means source absence.
Runtime recovery checkpoints replace only the previous runtime-owned checkpoint,
validated by its position and digest; user messages are never matched by prose.
No summarizing model call, connector read, or new tool-call quota is introduced.

Interactive fast profiles retain their original configured workflow client.
Tool receipts and typed artifact/presentation state promote the current request
to that client. A structured `max_output_tokens` incomplete response can also
promote and replay before any partial tool call executes. Promotion persists for
the rest of the request, honors the original client budget, and never mutates a
shared client. Ordinary completed chat stays on one fast-profile call. Model
timing events record the selected profile and output cap. LangChain inherits the
client budget unless a caller explicitly supplies an adapter override.

Adapter-declared `ToolSpec.same_request_read_cache` permits reuse of an exact
successful read snapshot in the same request. Any non-read attempt invalidates
the cache. Native message-body reads opt in; browsers and live observations do
not. Failures, changed arguments and separate requests cannot reuse snapshots.
The existing calendar/search deduplication is also invalidated by writes and
binds receipts to their own invocation arguments, preserving older evidence
without mistaking it for a refreshed result.
Tool timing records include an argument fingerprint without raw arguments.

Evidence binding distinguishes workflow roles from independent subjects: an
observed source may support its fact and the report describing it. Independent
entities/comparison sides, separate actions, and separate requested files still
require their own eligible evidence or validated record bindings.

## Tool argument protocol recovery

Model timing records retain completion status/reason and malformed-call counts;
tool timing records retain decode category, offset, length and digest without
logging raw argument bodies. Scoped tool visibility alone does not establish
that an image provider is unconfigured, and setup hints cannot replace useful
source findings or local-renderer results.

The LangChain adapter preserves rejected calls in `AIMessage.invalid_tool_calls`
instead of turning them into executable empty/default calls. Native tool nodes
therefore cannot execute those fragments. A subsequent existing model round
retains an explicit protocol-correction notice in its assistant history.

Runtime coverage overrides preserve independently grounded findings instead of
reconstructing an empty decision. After the existing protocol correction, an
invalid completion matrix may retain a valid partial-findings certificate. It
cannot certify completion, a conditional alert, a write or file delivery. Unknown,
failed/denied citations support only explicit limitation rows; inspection-only or
unknown citations cannot support publication. A limitation certificate never
satisfies a material requirement or grants file delivery.
Clarification and approval retain certified findings followed by numbered
choices. Existing artifact selection, validation and delivery guards remain in
force. A scheduled request with one required standalone HTML report can reuse
one current output when the producer receipts and bytes establish equivalent
copies. The delivery manifest binds the chosen file before transport and normal
content validation still applies.

## SQLite connection ownership and source failure facts

Short-lived database operations use `sqlite_connections.sqlite_connection` (or
an explicit equivalent owner). Its transaction context retains SQLite's commit
and rollback behavior and closes the connection in `finally`, including early
returns, setup failures and commit failures. A native SQLite transaction context
alone does not close its handle. Approval claims, scheduler settings, memory,
credential persistence, caches and workflow checkpoints must not depend on
Python's garbage collector to release database descriptors. Persistent owners
remain responsible for their own lifetime. Read-only URI connections construct
the filename with `Path.resolve().as_uri()` before adding mode parameters, so
literal `#`, `?`, `%` and Unicode path components retain their filesystem meaning.

Conversation-analysis failures return a controlled HTTP 500 with the normal
`ok`/`error` envelope. The endpoint logs the exception type and does not expose
private storage or provider error text, or raise another exception while handling
that failure.

## Requirement-bound operational failure attribution

Without an explicit causal binding, a useful eligible source read prevents an
earlier failed attempt from being inferred as the reason for an unfinished
comparison or missing state verification. Entirely failed source paths retain
their typed failure explanation. Derived operational codes are recomputed from
current receipts on continuation; intrinsic deadline/contract outcomes retain
their owner. This changes neither fulfillment nor recovery budgets.

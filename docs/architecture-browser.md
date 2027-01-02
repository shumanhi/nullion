# Browser details

Part of [Runtime architecture](architecture.md), which holds the core rules.

## Browser state

Shared CDP recovery matches native target identities, never URLs, and preserves
task ownership across transport replacement. A missing original target requires
explicit recovery instead of adopting another user's tab. Resolved local-browser
connections cannot fall back to an unrelated environment CDP endpoint.
Native controls and the adaptive browser worker retain target ownership across browser
operations. A worker attached to the managed browser borrows the session and
its sign-in state. Cleanup releases task-owned targets and leaves unrelated
tabs and the browser profile in place.

`page_size.py` alone decides the page size of Nullion's own tabs. In a window narrower than `NARROW`, many sites show
their phone page. A tab of the browser worker or of a page read then gets the size `PAGE`. The setting belongs to the
connection of that tab and ends with it. The window and the person's tabs keep their size. Limit: the tab of the
single-step browser tools keeps the window's size, because the person looks at it.

Browser tools never open Nullion's own pages, for any user. The page of the phone app
is one of them, at the usual server and at the person's own. Settings and approvals there
belong to a person. `own_pages.py` alone decides this. It asks the server at a local address
whether it is Nullion, so the port and the way the address is written don't matter. Other
local pages stay available to the admin. `BrowserPolicy` applies it to every address a tool
opens. Each tab also refuses such a page when a link, a redirect, a frame or a script leads
there, and every step looks at the tab's address first. That check runs outside the
lock that all tabs share, so a slow local page holds up only its own tab. The user's own tab with Nullion is
never taken over. The web app accepts requests only from its own page, not from another local
port. To change Nullion itself, the model uses `settings_update` or tells the user where the
setting is.

`embedded_pages.py` alone reads boxes: pages embedded in another page, such as a price
table, a calendar or a form. A page read and a website visit both put that text after the page's own text and name
the box. What has a line through it or is marked as not available says so, also as a part of a line. A box
of the same site counts from a readable size on, a box of another site only if it fills a
third of the window or has something to fill in or choose, so advertisements stay out. Its address follows the same rules as any
page, and Nullion's own pages stay closed. All boxes of a page together get
`EMBEDDED_SECONDS`. Boxes inside a box are not read, and their controls can't be pressed.
A page whose box was cut or came too late counts as shortened, so it can't prove that
something is not there. A change in a box is no progress of a step.
Limit: only the separate reader for research and a website visit read boxes. A page read in
the user's own tab leaves them out and does not say so, so it is no proof about the whole page.
Trackers open such a box by its own address and share only `ENTRY_NOTE` with this.

`person_tab.py` alone opens a page for the person to go on with, such as a filled cart. Other
parts call `open_for_person` of the browser tools. The page opens in a new tab of the visible
browser that tasks use, so sign-ins and carts are the same. Nullion knows that tab only so
that no later task of this process takes it. It never closes it, except when a full restart
of Nullion clears its whole browser. A
hidden browser or one on another computer gives `no_visible_browser`, and nothing opens. The
tab that a task worked in is never handed over, because tasks close all of their tabs.

A booking or another required action on a site keeps one tab from the first
page to the last. `agent_turn/resources.py` holds that tab for ten minutes
while the user answers, and the reply goes on in it. If the tab has closed, the
model is told so and opens the page again. Missing details are asked for with
`browser_details_question` in `request_tool_scope`.

`waits_with_open_page` in `turn_dispatch_choices.py` reads from the saved turn
whether the newest request waits like this. Its answer is then linked without
the "Which request" menu, however short it is. No separate tool decision runs for
it: the main model selects the browser tools again and names the action. Pages
that were read before can add to that, but never replace the browser tools. The
link gives no permission. The last press still needs its own confirmation.

The number on a card is different: it is the whole answer. `_return_to_browser_page` goes back to that tab with the yes before the
model says anything, so the yes does not depend on how the model describes its goal. An answer in words gives no yes, and
it takes the tab only if the model names a required action.

A press that can send filled contact or payment details needs a confirmation
first. `browser_tools.py` holds the press back until the user confirms it on a
card with its numbered choice, not in words. One confirmation covers one press,
and any later edit or choice ends it. It counts only for the press that was
held: the same tab, site and button words, and no price that was not there. If
several buttons have these words, the row of the button has to have the same text. If
rows have no text of their own, its place and the number of these buttons have to be the same. A
row that counts something, such as "2 left", asks again when that changes. So
the model tries the final press first, and the card follows. If the model presses again instead of asking, code
makes the card for this one press from what the guard saw (`press_card.py`), without another model call. Once a press went out under a yes in this request, or
may have, there is no such card, because another yes could order twice. The person is told to check the page first.
A card that the model itself asks for then says so too, if the button has the same words.

One yes can also cover a whole booking or purchase (`booking_yes.py`). The model then points at the terms, and code finds
each on the page and puts the page's own text on the card, with everything that is filled in, ticked or chosen, every other amount and the other texts beside
the last button. They stand there without formatting, each place with all its words, because cutting parts out could change an amount. If others can read the chat, one yes covers one press and the card names no details. A text
that the page does not show gives no card. The model also names the days of the order (`days`). If none of the texts of the card names one,
the card says that the day could not be checked, and whether only the page's address names it. Then that address has to go on naming it. Dates in digits count only with a year. The yes belongs to one button at its place on the page, in one tab on one site. Before each press code reads
the page again. The yes ends if an amount, a text of the card, a choice, a box or the button is different, if the page asks for
a new detail, or if the form or window of the last button shows a text that was not there or lacks one, a clock excepted. On
the way only buttons pass that `press_guard.py` holds for no other reason than the checkout page or the filled details, such
as "Continue as guest": none that agrees, names a price, sits in a frame, sends the form of the last button or is pressed by key, and at most `MOST_BETWEEN`. The
first try of each press never lets the last button pass, so code knows which kind it was. The page stays watched afterwards. If it presses a held button by itself, or is replaced
unwatched, the yes ends. The last press ends the yes in
any case, and so do an edit, `YES_SECONDS` and a stop. It never opens the address of a held link, in no tab. If the last button or its page is not clear, one yes covers one press.
A button that only says "send" or "submit" still asks. `only_sends` in `press_guard.py` marks it if nothing on the whole page names an order, a
booking, a cancellation or an account: no word of the lists in its title, texts, labels, fields or address, no currency sign and no date field. If
the model names no day or term of an order either, one line on the card says that no date was named and no price or cancellation rule was found, in place of three.
A place is no such term (`names_order_terms`), because the model names the heading of any page as one.
All texts beside the button stay on it, because one of them can be a condition. Limits: an amount in words, what a frame shows, and an order in words that the lists do not know. So the card never says that nothing is ordered.
For the answers of a quiz or a game such a card can offer a second choice: press the same button whenever it is needed until the request is done (`repeat_yes.py`).
`repeats` in `press_guard.py` allows the offer: the button says "submit" and not "send", and the page has no field for a message, a review or contact details.
It is not offered in a saved job, in a chat that others can read, or once the button was pressed. The guard judges every press first as if there were no yes. Only the same button,
in the same tab and site, held for the same reason, goes through. Anything else gives a card and ends this yes. So do `MOST_PRESSES`, `IDLE_SECONDS` without a press, and the end of the request.
Limits: in languages with one word for both, such as "enviar", there is no offer, and neither with a field whose name means an answer as well as a reply, such as "respuesta". A new question to the person ends the yes too. What is typed in between is not compared, and the card says so.
Limits: a day also counts if another text of the card names it, such as the last day to cancel. A new condition outside that form or window and without an amount is not noticed. A step that orders although its
button does not say so is seen only if its form or a click of the page says it. Texts are compared by their place, so a page
that inserts a line asks again. After a button on the way, a press of the person in that same tab is held too, for `YES_SECONDS`.

The check
reads field types and autocomplete hints, never labels or values. A page
without such a filled field is covered by the next check.

`press_guard.py` alone decides whether a press could buy, book, pay, cancel or
send something, also when the site already has the person's details. It is a
safety check on the page, not a reading of the request. It runs in the page and
judges the control that really gets the click or Enter: its words in the
languages of `COVERED`, its technical names, its form, its dialog and whether
the page is a checkout. Another language, a button without words, a component
that hides its content and a frame count as doubt, and doubt holds the press.
The watch is also placed in any page that replaces the watched one before the
press. Scripts are watched for clicks and form submissions, and a request that
sends data is stopped if the script itself started it, not the page. Scripts
cannot run on a checkout or on a page with a held press.
A link that says "book" is not clicked: its address is opened instead. A link
that says "confirm" or "cancel" is held, and so is opening its address in
another way. Search forms, choices, cookie notices and other links go through.
A dialog whose title or first heading asks to commit holds all its buttons. In a
long panel, one section with such a name and switches of its own, like the
booking options among search filters, holds only its own buttons. A section
named after a last step, like "Cancel booking", or a button that sends a form
keeps the whole dialog held.
That also holds a button that only closes the dialog. The guard has no exception
for it: the browser worker is told to press Escape instead, which agrees to nothing.
A press can also do something that its button does not say, such as a place to pick an item up that puts it in the cart.
So `sent_requests.py` alone judges what a press of the browser worker sends. `browser_tabs.py` holds every request that is
no plain read until it is judged. The model gets its method, its address, the names of its fields and the pressed control,
never a value, and picks one entry of a fixed form: it looks something up, changes a cart, commits the person, or cannot be
told. Only a look-up leaves. A change of a cart leaves too if the main model set `fills_cart` on the task because the user
asked for it. The answer is kept for the visit, so a search with many filters is judged once. If only the control shows what the request is
for, it is kept for that control. If the model does not answer, nothing leaves and the press may be tried once more. One
press can bring up to `MOST_QUESTIONS` questions. Requests that GraphQL itself
calls a query, and the ones that only report to the site while a page closes, are not judged. What a new page sends while it
loads is no press. A step whose page stayed the same is told as not done. If the page changed, the step counts and the worker
is told that a request did not leave. `press_guard.py` still judges every control before the press, and nothing here lets a
press through that it holds. An address that itself says buy or order is never a cart. `cart_press.py` alone decides
about the one exception: a "Buy tickets" button that on most shops only leads to the cart. It exists for one press of a
visit, if the person said yes to it beforehand, and only the runtime can ask for it (`_one_cart_press`), for an admin.
The button must stand on the item's own page and say nothing else that can commit, such as "Pay" or "Place order". A
checkout page, payment fields, a stored card, an order with one click, a live connection to the site or its background worker rule it out. The
first try is held, so that a plain cart button is used if there is one. The press counts as used before it is made. After
it, a request that changes something leaves only if code sees a cart in it: its address or operation names a cart, only
known harmless words follow that name, it goes to the same site, and no field or short value names an order, a payment or
personal details. Values are looked at here and never sent to the model. The model must also say from the request itself
that it is a cart. Page loads and reads by a script are asked about too. For the rest of the visit, in every tab, nothing
but a plain read leaves if it names an order.
`cart_press` in the result says what became of it. Limit: a shop that
orders with a stored card through a request that looks like a cart cannot be told from a cart, and what a new tab or a new
connection sends right after the press is not held. A redirect by the site after a request that left is not seen. An
ordering word that the code does not know passes in a value, and the model never sees values. Later in the
visit, a field that names an order but holds data, such as `{"placeOrder": {"id": 7}}`, is not seen by its name. Not covered: the native browser tools, a site's background worker, a socket, a plain address
that changes something when it is opened, and a form that sends its data to a new tab.
`order_page.py` alone presses the last button of an order that a tracker prepared, after the person's number on the card.
Only the runtime calls it, for an admin: `prepare_order` opens the page in its own tab, presses nothing and says what
stands where. Without a button's name it takes the only one that says it orders, and none or several give no card.
`place_order` needs the runtime's mark for that very tab (`_order_press`), and `close_order` ends it. The
tab waits ten minutes and works for one call. That call loads the page again, compares every place that the card showed,
all boxes and the button, ticks at most the one box the card named, compares again, and clicks once. `press_guard.py`
compares the places once more at the click itself and holds every later press for ten seconds, also one the page makes.
What was held once stays held. Nothing is tried again, also after a timeout. "Not pressed" is said only if no part of the
press reached the page and no form was sent, everything else is "pressed, not certain". Certain means that the click
arrived, never that the shop took the order. The box is ticked under the same guard without a yes. A question the shop
asks in a browser dialog is dismissed and handed over, and so is the fact that the page went on to another site. All
choices of the page, such as the address, must be the same as before, also if the card does not name them. Nullion types
nothing there. Limits: a choice that shows only by its looks is not seen, and neither is what a listener of the page
does that runs before the guard's. A place is a position, so a shop that inserts a line stops the order, and so does a clock in the
same text as the total. A page that sends without a press, such as by its own script, is not held. What a payment frame
shows is not compared.
A menu entry and a button inside a choice are judged by their words. The native tools and the
browser worker use the same check. A chat then asks with the card. A saved job
and the worker cannot ask, so the press is not made. `presses_left_note` puts
that into the job's message, also when the job had nothing else to say, then at
most once a day while it stays the same. A form
that the operator saved with a job (`scheduled_browser_action.py`) is judged by
the same words, names and page. It can still fill a cart, but not buy, book or cancel.

This check has limits. It does not catch a button with harmless words on a page
without any sign of a checkout, a date or list entry that books as soon as it is
chosen, an address that acts when a script opens it, a payment frame that a new
page adds after the press began, a price without a currency, or a language in Latin letters that
`COVERED` lacks on a page that does not name its language. The terminal and the
connector tools do not go through it. They keep their own approvals.

A transparent native dropdown is actionable by its captured element ID when
a visible sibling confirms its selected label. Selection and post-action record
verification use the same rendered label and keep hidden backing values private.

The final model step says "Writing your answer" from its start, whichever
connection is used, and a long wait does not change that.

An answer in text can be read before it is complete, in the web chat and in Telegram. The model connection reports
the form of the last writing step as it grows (`follow_tool_arguments` in `model_clients.py`). The ChatGPT sign-in always
gets its answers in pieces. For an OpenAI key, Claude and every provider with the OpenAI format, `answer_stream.py` asks
for pieces in this one step only. If a model or provider refuses them or sends something unusable, the same step sends the
normal request. After a clear refusal, or two failures in a row, it doesn't ask that model for pieces again until a restart. Every other request stays as it is. `agent_turn/early_answer.py`
reads the answer out of it and shows each finished paragraph. `may_show_early` (`agent_turn/writer.py`) decides whether a
request qualifies: the text is the whole result, and no file, action, open question or stop belongs to it. The form
decides about each paragraph with the check of the whole answer (`_AnswerChecks` in `page_answer.py`), and a reply that
the final cleaning would change is not shown. So a table, a web address, a file, an amount that no page gives or a number
that only a search has ends the early display, and the rest comes with the finished answer. Links come at the end too.

The shown text is a preview with the status "Writing your answer" beside it. Every later step works as before, and the
finished answer replaces the preview and is the only text that is saved. A later step can still change words that were
already on the screen. Each request shows a preview once, also when a call is sent again. `/streaming off` turns it off.
Slack, Discord and scheduled jobs get no preview, and with other connections the answer appears in one piece.
The terminal preparation phase says "Preparing your response" for text and file
results alike. A phase name inherited from artifact preparation does not prove
that this request produced a file. Actual producer operations may still show
file-specific progress from their registered metadata.

Foreground progress uses one request-local fact collector in the shared chat
pipeline. Only typed phase transitions, registered tool receipts and validated
native batch counts update it. It never parses prompts/source prose, generates
percentages, or claims that a completed read means the whole request is done.
The collector builds the existing `UserMessage` contract and uses its shared
presentation preferences. Web replaces its status area; messaging adapters edit
one delayed, coalesced notice. Stop updates when the result is ready and remove
the notice when delivery completes, keeping existing progress visible during uploads.
Web's HTTP transport polls only the current request's in-memory snapshot; it
does not resubmit work, load the dashboard or repeat execution. WebSocket
progress and these snapshots receive the same shared content. Verbose
tool logs remain optional. Fast replies need no extra notice, progress delivery
cannot block final delivery, and cancellation/supersession closes the publisher.
The initial working notice says: "Working on your request. Feel free to send
other tasks — I can handle multiple at once." Later updates replace it with
the current progress facts.
The executing tool registry supplies lifecycle metadata before optional verbose
activity suppression. Dynamically scoped history and runtime-owned inspection
tools therefore update the same notice without exposing private results or
depending on a client's base registry. This adds no inference calls.
Native approval identifiers and approval-required state take precedence over a
generic denied status when presenting a tool's waiting state. Planner cards obey
their own saved setting; verbose controls activity details independently.
Coalesced activity edits publish the latest state under the per-group delivery
lock, retain a trailing update, and retire pending updates when the group ends.
Long planner cards retain their complete canonical content and split only at the
transport boundary. A request-local multipart ledger edits confirmed message
handles, appends missing parts, and removes only confirmed task-owned surplus
parts. An uncertain append is retained without automatic resend. Every operation
checks that its publishing group remains open; terminal delivery is independent
of status delivery and prevents further parts from being appended.
Web transport failures and approval transitions retire only their owning turn,
preserving progress and watchdogs for other concurrent requests.
History lookup selects chat/reset event types before copying runtime payloads,
preserving workspace and reset rules while excluding unrelated timing receipts.
Retained inspection descriptors union overlapping ranges of the same unchanged
owned source; fresh visible ranges are subtracted from carryover. Shorter
subsequent reads cannot erase earlier coverage, and duplicate excerpts do not
consume the budget needed for unique facts. Gaps and changed sources remain
unverified and require their own reads.
Retired-review cleanup discards verdicts but preserves validated source-window
descriptors. Their content is always rebuilt from the current request-owned
receipt and fingerprint; no old quality decision or copied fact is restored.
Adaptive browser counters update the same notice with observed pages/findings
without inventing a total or exposing captured source prose.
The shared notice publisher checks request publication ownership before queued
sends or edits, so revoked requests cannot publish stale updates. Approval waits
remain distinct from denials in the lifecycle projection.
Its delay starts when shared execution accepts the request, before memory and
context preparation, so cold preparation does not postpone feedback. Telegram
mirrors secondary chat history outside its event loop and bounds terminal-reply
lookups to recent indexed turns. History mirroring cannot block typing refreshes
or the completed answer; final network acknowledgements precede typing shutdown.
Telegram typing refreshes retry transient failures; background refreshes reuse
one connection pool for their active lifetime. Confirmed delivery stops typing
before post-delivery persistence cleanup.
The first Telegram typing signal starts before attachment processing and
admission, while the separate progress notice retains its fast-turn delay.
Publishing the terminal result releases active-turn ownership and dependency
waiters before history cleanup finishes. Cancellation of one waiting successor
cannot cancel its predecessor. Admission uses only genuinely active requests
plus the current conversation family; older conversations remain recallable
without becoming an indiscriminate clarification menu. The existing semantic
decision receives bounded result/tool context and can filter plausible targets.
Numbered replies to one current option group bind that group without another
concurrent relationship inference.
Explicit delivery of an existing source artifact uses its native descriptor
format when the validated scope omits an extension. Only selected, completed
source producers qualify; excluded formats and incidental research captures
remain excluded. The same contract feeds Web downloads and messaging uploads.

Public research uses one stopping rule across API search, browser-only reads,
Code Mode and delegated tasks: resolve material requirements of the current
request, then deliver. A positive shortlist does not require exhaustive source
discovery. Optional background and media do not block delivery unless required
by the current request or an applicable durable preference. An explicit complete
inventory, comparison or broad negative conclusion retains its required coverage.
This uses the existing primary model and typed source receipts, without another
classifier call or a fixed page quota.

That stopping guidance is backed by a request-owned research allowance shared
across the primary LangGraph loop, Code Mode's native calls, common recovery,
approval continuation, scheduled reports and Deep Agents. The primary's existing
validated scope selects `research_effort` (`standard`, `extended`, `exhaustive`)
and optional material `research_questions`; no prompt keyword classifier or
additional ordinary-chat model call selects a policy. Standard defaults are 48
native read units and 16 research model attempts. Extended and exhaustive
allow twice and four times that work. Independently batched reads count their
items before admission. A scheduled job that only reports verified matches gets at
least the reads of Extended research, because one unread message leaves its check
open. Its model attempts stay those of the chosen effort. Once its reading has
closed at a limit, three more steps may work on what was read, unless a file or an
action is still owed. Then the answer follows. If its proof is refused, the job may
submit once more from the same evidence. Scope widening and retrying programs
preserve spent work. Individual source and model attempts use their registered timeouts.
After the final research answer pass, an unresolved required source tool that
is closed by the research allowance stays incomplete. Delivery preserves the
primary's authored findings and native limitation without retrying that tool.

At exhaustion, both model visibility and the native boundary close external
research. The primary retains exact source receipts, local inspection and
requested production/actions, and composes findings with explicit unresolved
facts. Writing has a separate 60-second/eight-call allowance; native local or
action waits do not spend composition time, and completed productive writes
renew only composition, never research. Artifact-capable model calls retain their
registered generation timeout. A structured non-source tool selection keeps
generation time out of the composition window.
Artifact focusing alone never certifies that required source work is complete.
Fixed-tool scheduled/delegated workflows expose the same scope control for
declaring effort, while retaining exactly their existing tool permissions.
Actual provider attempts and native calls are bounded, including a
provider that ignores its timeout argument. Spent counters survive continuation
without counting time waiting for the user's consent. `conversation.research_budget`
records the phase, effort, reason, usage and limits without raw source payloads.
Its `stages` record time and tokens for planning, reading, review, writing, other
tools and the time between them, each against `STAGE_LIMITS` in
`research_budget.py`. Extended and Exhaustive scale those limits. A stage that
goes over is listed there and logged. It never stops work or shortens an answer.
Failed model attempts count as time between stages.

Adapter-declared same-request snapshots reuse exact observations with origin
invocation metadata. Writes, declared observation-changing navigation, and an
explicit `research_refresh` invalidate snapshots; failures are never cached.
Principal, adapter identity and declared context bindings isolate reuse. Code
Mode supports `output_fields` JSON pointers into a final value and a bounded
research projection (16,000 characters per typed source bundle, capped at
48,000; other programs retain an 8,000-character ceiling), while exact native
records and inspector-only windows stay
available. The corresponding `NULLION_RESEARCH_*` environment settings tune the
allowances without changing ordinary chat behavior.

A public text read keeps up to 50,000 characters of each page, alone or in a batch
(`_page_read_batch_for_invocation`). A scheduled job, a signed-in session, a selector or an
explicit limit keeps its own size. The writer's view of a page stays bounded either way.

Native page batches enter the same discovery/observation ledger as individual
reads. Successful page outcomes observe their containing pages; outbound links
remain candidates, and failed reads prove no observation. The model checkpoint
shares repeated invocation-id sets losslessly, keeping exact URLs and receipt
identities while avoiding repeated large indexes. Code Mode model projections
are bounded separately from artifact payloads; archival compaction retains the
typed projection rather than reintroducing entire raw source collections.
Original outputs and VM values remain intact and inspectable. Invalid local
inspection pointers return request-owned keys and correction metadata, so a
projection pointer error can be repaired without repeating external research.
Scheduled report-writer errors record their typed cause and phase without
source bodies or credentials. Writer timeouts retain the shared deadline and
have a distinct user-facing cause. A delivered failure notice cannot become a
retained partial report or a successful scheduled-run outcome; previously
grounded partial findings and verified artifacts retain their existing receipts.
Account-summary recovery uses all current-request sources and preserves their
dated facts. It distinguishes reporting what a source says from certifying live
account status, without imposing a new account-status audit on every summary.
Presentation never selects a preferred source family from substring overlap
with subjects, senders or event titles. A combined, paraphrased account answer
remains authored content; raw-payload and copied-body protection apply separately.

Release availability is shared by the Web update button and messaging notices.
Active Telegram, Slack and Discord adapters check in the background, beginning
30 seconds after startup. A SQLite cache and cross-process lease share one
release lookup per hour; an installed HEAD change invalidates that cache. The
target is the same released tag used by `/update`, never unreleased `main`
commits or a downgrade from a development candidate. No chat turn waits for a
release fetch or invokes a model to decide whether to show a notice.

Each configured operator destination receives one notice per available release,
with its native update command (`/nullion update` on Slack). Content uses the
shared `UserMessage` contract. SQLite claims are committed before transport and
survive checkpoints and restarts. Confirmed or uncertain deliveries are never
replayed; only failures known to precede acceptance can retry. The adapters own
escaping and native transport, while shared code owns availability and dedupe.
Notices never install an update automatically.

Ordinary turns expose registered public search and page-batch READ tools beside
the existing cheap read defaults, including later turns with saved history.
Their presence does not execute them, load connector inventories, or add a scope
classifier. Account, outbound-network and approval boundaries still apply at
invocation. Explicit independent search batches run at most two queries at once;
dependent work waits for prerequisite evidence. Cancellation and deadlines stop
new submissions while preserving completed findings and per-query failures.
Model-context projections retain all returned source identities, exact URLs and
prices while removing exact duplicate links and redundant fields. Full receipts
remain in runtime storage. Completed reads use the existing shared progress
contract; client adapters only render and transport it.

Low-level browser tools keep session/page state and serialize operations on the
same physical session. A tracker must carry trusted setup context and the
verified physical session handle into repeated reads. Raw model aliases and a
new task scope must not silently choose a different page. A browser restart can
invalidate in-memory handles; source failure is distinct from a negative match.

`browser_read_pages` executes a model-selected read plan in retained browser
state. Independent URLs use at most two concurrent task-owned tabs, with
navigation, observed readiness and structured extraction in one invocation.
Explicitly related Playwright read tabs share their task's browser context,
including cookies and storage, through Auto and recovery adapters. Unrelated
tasks retain isolated contexts. Closing a read tab releases only that tab;
the context closes after its last task/session lease is released, even when
the parent has no open page or closes before its children.
Text reads retain a bounded visible-link index with coverage alongside the text.
The same index is used by ordinary `browser_extract_text`; links are source
references rather than inferred real-world entities.
A link captured from an index retains its exact destination and is labeled
"not opened" until a browser receipt proves the destination was opened. For
shortlists, the configured model can select captured link indices and optional
verbatim excerpts in one call. Tantivy token boundaries align excerpts against the
captured item and retains the original text. Parsel can supplement missing
details from the same capture for unambiguous cards, without another navigation
or model call. Crawl4AI extracts rows from rendered table snapshots using an
XPath schema. Publisher event metadata continues to use Extruct. A captured section carries the
link indices that supplied its excerpt. The writer can cite the section or its
link and both resolve to the same item record. Direct navigation receipts bind
the listed destination to its captured page even after a redirect changes the
URL or title. A companion fact can cite a link from that item page and the
browser receipt of following it. LlamaIndex and local BM25 ranking preserve
the original text spans needed to support each pick. Pydantic supplies the writer's structured field schema. The publication
step uses the same accepted field values for new and retained items, and keeps
a request-backed eligibility condition distinct from a missing detail. The
common renderer puts supported facts about unconfirmed items under a leads
heading and lists missing eligibility once. A directory of bare links does
not satisfy a request for supported picks.

Anonymous HTTP reads use Trafilatura for the article body and Parsel for the
document title and full page text. The same receipt retains the downloaded
body for file delivery and the full text for facts outside the article.
Actual constituent reads receive registry-validated native receipts, so the
runtime does not demand redundant navigation/extraction calls. A scope that
selects the batch reader alone uses its observation as the required browser
entry point. Explicitly selected navigation remains available for interactive
work. These receipts
cannot attest writes, come from adapter metadata rather than page payloads,
and survive normal continuation and request-delivery metadata updates.

The registered adaptive browser tool enforces a request-local native page read
before starting its nested agent, even when the primary initially selects the
adaptive tool. It returns that read as tool-step evidence so the primary can
answer or decide which interaction remains. Current native observations of the
same URL allow delegation; old conversation history cannot unlock it. Opaque
request identity and objective digests prevent reuse across unrelated requests
or amendments. An explicit typed source-capture delivery requirement can go
directly to visual capture. A generated-image output requirement alone cannot
promote research screenshots to the requested final image. Pending recovery consent and cancellation never unlock adaptive
execution. This rule is shared tool execution policy for every client and adds
no classifier or ordinary-chat model call.

Adaptive action IDs are short references to the live nodes identified during capture.
Only the current offer is actionable. Playwright keeps that node through dispatch,
so a replacement cannot inherit the action. A report uses capture-local observation
indices to associate attributes with the subject selected in that report. These
relationships survive compaction, retries and history. Publication resolves the
record once and preserves each field's original evidence ID.

The main model sets how many steps a visit may take, before anyone has seen the site. If they are used up while the
page still changed with one of the last three, the worker is asked once for its report or for what is missing. A visit that has its
answer ends there. One that names something missing, or whose report
is only a part with more to look at, may take as many steps again, up to `MOST_TURNS` in all, and never
after something may have been sent. A last report names what no page showed.

Several steps on a live page belong to code, so they work the same with any configured model.

- **Reported facts** (`browser_citations.py`). The cited place has to exist and the value has
  to be in the cited lines. Only spaces and line breaks may differ. A field that fails is
  left out and named as not confirmed, and its item stays. Code never puts the page's value
  in place of the reported one. The name of an item is the only exception and may show the
  page's text. An item is dropped when its own citation points to nothing.
- **Pages that did not load fully.** When the site refuses one of the current page's own
  scripts (401, 403, 429 or a server error), from the page's own host, the model is told in each decision. An answer that lacks
  something then says so too, because such a page can show an empty list. A finished answer
  gets no note. Scripts from other hosts and scripts that never answer are not counted.
- **Pages that never got filled** (`filled_capture` in `browser_reads.py`, for page reads). A page with scripts, little text
  and nothing but links to its own place is looked at again for up to `DOCUMENT_READY_SECONDS`. If only such a link stays,
  as "skip to content" does, the read fails with `source_empty`. A sentence that stays is kept, so the answer can say what
  the site reported about itself. A note to wait that never goes away can't be told from that, so it is kept too.
- **A window in front of the page** (`SET_ASIDE` in `browser_observation.py`, for page reads). A consent notice and other
  windows make the page behind them unusable, with `inert` or with aria-hidden on the part that has the main content. Its
  text is still read, so its links and headings are read too, after the ones that can be used. Nothing is agreed to or
  closed for that, and nothing behind the window becomes pressable. Limits: if the window sits inside the main content, the parts beside it that have aria-hidden stay out. Reads by a layout of rows and fields leave
  that part out, and the page read then gives its text and links.
- **Which item a value belongs to** (`captured_rows.py`, the only owner of this decision).
  It uses only what the live page marks: table and list rows, cards, the columns of a table
  with one header row, the one main heading, and links to other pages of the site. The text alone never decides, because in a plain list the next item's price looks the same. The same marked row
  links the value to the item. Another row of the same list rejects it when that row names
  another reported item, and the model can correct it. Everything else is unclear: the value
  stays, without a link, and is named as not confirmed for that item (`not_confirmed_for`).
  A value that two reports give to two items is named as not confirmed for both, and stays so.
  Every reported row says the outcome in one field, `item_state` (`item_state.py`, the only place that decides it from the
  links): `item`, `confirmed`, `doubted`, or `no_item` for controls, headings, addresses and notices of failed pages.
  Which item it is, only `observation_relationships` says. A value without an item there counts as not confirmed.
  Unclear cases include an item over several table rows, a citation over two items, a name
  that several rows show, several names in one element, and lines that only line breaks
  separate. Blocks inside a card, such as its times and its prices, are parts of its item when they are
  made of different parts, or are plain texts of different classes. Blocks that also share one class list count as parts only inside a row that
  the page marks itself. A block stays an item of its own when a neighbour has a text that looks like
  the item's name, with the same tag, role and class. A card or list row that holds a second such text is
  unclear too, because it can hold two items. A text without a class has the nearest class around it.
  A value that names none of several reported items is also open. A shared detail,
  such as the date above a list, needs no row, but it never links from a row beside the item's own.
  A line right above the item's list, such as the title of one of two lists, is about every row of that list (`heads_list`),
  if no other list and no other title like it stands in between.
  Two limits: where the page marks no part around two lists, or where the upper list is empty and its title looks
  different from the next one, a wrong title that the worker names is not refused. Stricter rules would also drop right
  details, such as a date and a number of guests side by side above a list.
  A shared detail that stays open is shown to the writer as belonging to nothing yet. Naming only the items that it
  is not confirmed for would read as if it held for all the others.
  The label of a button counts only when the button is in the item's own row.
  A page can show one item in two lists, such as beside a map. A value from the other row counts when that row has the
  item's name and the item's own row shows the same words. A name that is quoted without its place, on a page whose main
  heading is that name, means the heading.
  When the item is the whole main heading of the page, what stands further down is its own too, such as the price, the
  stock or the times of a detail page. Not linked are places in a link to another page of the site, and places after
  another reported item. A card or row with others of its kind beside it is another item as soon as it has a link to any
  other address, also one below this page, with another query or on another site. Neighbours of one class but with
  different parts count as such cards when each has a link to an address of its own. Only a card that shows the item's own
  name again may have such links, for example its address with a map. In any other part of the page, the closest links
  decide: with fewer than three, or one before the value, it is about something else. What stands above a whole list,
  such as the number of results, belongs to the page. Without any link to another page below the heading, nothing is linked.
  Limits, where a wrong value can still count: two items in one card or row whose names look
  different, when only one of them is reported, two cards wrapped differently whose names have
  no class of their own, a related product inside the item's own card, or under the main heading
  without a heading of its own. A shared detail can also come from another item where the page
  marks no rows, such as `dl` lists or a list with the name and price as separate rows, or from
  the date heading of another section or a column that holds several headings. A date in the
  first row of the list or in a merged cell stays unconfirmed, and so does a detail in a row
  where another text looks like the name, such as a stopover code beside an airline, or a price
  with the same tag and classes as the name. Page numbers of a list without marked rows are not
  seen. A similar product with neither a link nor a row counts as the page's item.
  Links decide where another item starts, but not those in a list of details, such as the day, the promoter and the
  price of an event. A list counts as one when its labels look alike and have no link, two or more rows but at most half
  of them have links, and each of these leads to another kind of address (another site or another number of parts).
  Other items, also when some are sold out, lead to one kind. With a single linked row the list stays strict.
- **Selected choices** (`_is_only_offered`). A date or option that a page offers is no proof
  that the results are for it. It counts when the page marks it as selected, or when this
  run pressed it on the same site and the page then changed. A later press of the same kind
  replaces it. When a page shows the strip twice, both places are judged. Otherwise the model
  is told to press it. If that fails too, the answer names it. Two choices without a mark,
  such as a strip of only two dates, are not told apart.

- **Fields that offer choices** (`browser_choice.py`). The model names the field and up to
  three texts for one value. Code types, waits, picks the only option that carries all the
  words of a supplied text, and returns what was picked. Shorter forms are typed only while
  the field offers nothing, and they never identify a choice. Several matches or none go
  back to the model with the options offered.
  A site shows the list for the text before until it has answered, and a new list can arrive
  in parts. So a list counts once it has stayed the same for 0.6 seconds, with no request to
  the site open in that time, or after 2.5 seconds. A match is not picked then if the list
  still changes, or if it is the list from before and the site has not answered. Two limits:
  a request that starts later than 0.6 seconds, or goes to another site, is not waited for.
  Near the 9 second limit a later text can have too little time, and goes back to the model.
  A field can be read-only and only open what sets it, as many narrow layouts do (`read_only` in the list of actions).
  `field_to_type_in` presses it, compared with the list and judged like a click the model chose, and types into the
  field that the page then puts the cursor in. Without a cursor it takes a new field that stayed the only one for
  0.6 seconds. If nothing to type in opens within 3 seconds, such as for a calendar, nothing is typed and the model sets
  the value in what opened. The cursor can stand in the wrong field, so the receipt and the trail name the field that
  got the text (`typed_into`), and planned steps stop there until the model has looked. They go on only
  after a pick that the field the model chose then shows.
  Other fields show suggestions as plain buttons and do not say that they have a list. Code cannot tell those from
  the page's other buttons, so it picks none. `suggestions_in_view` waits until the controls have stopped changing, at most 3
  seconds and 0.7 when nothing happens, so that the model sees the suggestions for this text and not the ones before.
  A request to another host counts too. While such suggestions show, the field is not left with Tab, which could close them.
  One limit: a plan that goes on after an ordinary field, such as with Enter, does not wait for suggestions.
- **Lists** (`browser_listing.py`). Each decision sees one view, so a row counts as checked
  only when it was in view while the model wrote a report. The first view of a page has about
  4,800 characters. When rows of one list stand on both sides of that cut, it has up to 14,000,
  like a look the model asks for, so a list of short rows is read at once. Code compares the reported rows
  with every similar row of the same list, and with other captured pages of that list. Rows
  belong to one list while each is at most 40 lines from the next, whether read or not. It shows
  what was not checked, at most four times, and reported facts are kept. The rest of a list comes
  as plain numbered lines, up to 24,000 characters, so most lists need one more look. Rows are compared
  by shape, with numbers masked. That cannot tell which rows match the request, so no count
  reaches the user. A list that still has unchecked rows is partial.
  Further pages count when the page marks them, in a navigation element with page
  numbers or by `rel="next"`. Only a page without such an element is searched for a box that holds nothing but numbers from
  1 up, with dots where some are left out (`numberRows`). All but one can be pressed, and that one is plain text or marked
  as the current page. The box must stand behind the last row of the main list, in no form, and with no other such numbers
  beside it (`page_navigation`). So guest counts above a list, sizes in its rows and an own rating are no pages. A press
  there starts a new list, unless the next capture shows another number and mostly other items (`turned_the_page`). One
  limit: rooms or booking steps as plain text below a list look like page numbers. Navigation on a page whose result is not in
  a list never counts. A "load more" button is not seen. Code offers each next page
  once, for at most three pages, and never after personal details were typed or the page itself
  was submitted, also when the task's own click sends its form into a frame or a new tab. A
  form that another frame sends, such as an advertising pixel, does not end the offers, and
  neither does one that a page script sends inside a frame after a click. Both do count for
  failed pages below. The model decides whether the next rows matter. When only a
  class sets the current page number apart from the others, that finds the next page to offer,
  but never proves that a page is the last. The controls around the numbers can prove it (`atOneEnd`): all before
  them on and all after them off is the last page, the other way round the first. The class has to agree, because such
  controls can also turn a group of numbers. Without a class the numbers have to run from 1. While
  the page shows a later page that was not read, the list is partial. The result then names the
  pages read and the first row after the reported ones (`listing_coverage`). The reader can tell
  from it whether a sorted list has passed the asked range. Code does not decide that.
  A numbered page that was read is not offered again. What was read or reported is remembered
  only while the task does nothing but use the page navigation of that list, or scroll. Any
  other action starts anew, and so does a change in the text, the fields or the marked choices
  above the rows, other rows on a page that was read, or a second page navigation (`same_list`).
  Forgetting costs a repeated look. Remembering too much would hide results. Two cases go
  unnoticed: a strip of days that is the only navigation element and shows plain numbers, such
  as 25, 26 and 27, looks like page numbers, and counts as the last page if its last day is the
  marked one and nothing later can be opened. Two days with the numbers 1 and 2 count as two pages. And a site can change a choice while it turns the
  page without any other sign of it.
  Captures count as pages of one list only if nothing was chosen or typed between them (`choices_made`). A sort order or
  a filter makes a new list, also at the same address. Known limits: a site that
  turns its pages with a choice, or a checkbox pressed between two pages, loses the reminder about the page before. A sort
  order chosen with a plain link or button isn't seen, so the list from before can still be offered.
- **A refused detail** (`browser_use_adapter.py`). When a detail does not stand in its cited
  lines, the next decision learns which detail of which item it was, and may name that item again.
  When the task asks for one choice and a later part of the list has a better one, both stay in
  the result, each with its own details. Nothing that was found is taken out again.
- **A name shown twice**: a row can show its item's name once more, right beside it, for screen
  readers. The first one then counts as the name, if its text starts with it. When the name stands
  in several other places of a citation, and that citation also holds a different text that looks
  like the name (`names_another`), it can cover two items, and the owner stays unproven. That also
  holds back a right price when a card lists other versions of its product.
- **Finding words in pages already read** (`page_search.py`, the only search in captures). The page that
  is asked for comes with its lines and controls. Other pages of the visit add the lines that this page
  doesn't show, newest first, a few lines in all together with the closest lines, so a fact isn't looked up on each page in turn. Words
  that stand nowhere as written get the closest lines, ranked by the same index that ranks sources
  (`PassageIndex`). They are leads: a report still cites the page's own line. The search builds nothing
  ahead and reads the captures as they are, so it can't be older than the page. A line from before a later
  choice, such as another date, says so, and every page that has a word but found no room is named. Pressing a control still
  looks at the live page.
- **Each item once** (`browser_repeats.py`). The model sees one page at a time, so each decision
  shows the names of the items already kept for this list, up to 60, and the numbers of the
  list pages read.
  They also come back with an earlier capture that the model opens again, but never with a new view
  of the site after another step, where the same names can stand under another date. The list of
  steps (`browser_trail.py`) has each report in its place, with what it left open.
  When an item is reported again anyway, the result lists it once with the details of all
  reports. Two reports name one item only when they cite the same marked row. On two captures,
  the text from the top of the page to the end of that row and the fields and chosen options in
  that part must be the same too, and so must the address, unless the task only turned pages in
  between. The page number has to be the same as well, because two pages of a list can start
  with rows that read the same. Where no page number is known, the whole text of the
  two captures has to be the same: an item listed twice is better than a lost one. Any other difference keeps both. A page that
  marks a chosen date only by a class can show the same rows for two dates. The rows then
  become one item, and each date that was reported stays linked to it. Within one report, two
  items always stay two. An item moves with all of its facts or not at all.
- **Too few results** (`_more_results`). When a task asks for a number of results, the model says in its report how many
  are still missing (`results_missing`). A candidate that turned out unavailable does not count. The worker then goes on
  to the next candidate, up to four times and only while each report adds a fact. It starts from the page that led to the
  last candidate, which is opened again by its address, never after a form was submitted. If a reported item
  stands in a list on the open page (`reported_from_a_list`), the worker stays there, since going back could lose its
  filters. An item's own page is no such list, even if its path or its free times form one. A task that ends short is
  `partial` and says how many results are missing. A task that names its subject counts no missing results.
- **Filters that count for the results.** A kept filter gets `applies_to_results: true` only when the page proves it.
  It is on in every view that the items came from, stands above their list with no other list between, and waits for no
  other press. If this run switched it on, the rows changed with it and nothing else did, except other boxes ticked in the
  same panel. Without the field, nothing is said either way.
  Known limits, both while a ticked box still waits for its button: a row goes away by itself, such as an advert, or this
  run moves a slider that applies at once. Sliders aren't compared, because their ends also follow the results.
- **Reading again.** After two lookups in a row that show nothing new, the model gets
  everything it read of this page in one view (`read_again`), then the rest as far as it fits, and has to report from it.
  Each decision shows only the latest look, so facts from earlier looks could not be reported without this.
  When those looks went to an earlier page and nothing was reported from the page that is open now, that one comes
  first (`_open_page_first`), and the earlier page after it if something is still missing.
- **Reports with a broken part** (`BrowserReport.read`). Only the broken optional part is
  dropped, never a fact. A later report cannot remove facts or open questions from an
  earlier one.
- **New tabs.** A page can show the result of a step in a tab that its script opens. `_opened_result` alone decides
  whether the task goes on there. A tab of another site counts only if nothing happened on the page itself, so an
  advertisement beside a result is not followed, and the model is told that such a tab opened. If a followed tab of
  another site has nothing for the task, the worker returns to the first page once. Requests that a page only sends in
  the background do not prevent that, so the model is told not to repeat a step that may have sent or booked something. A followed tab whose page was sent
  by another method than GET, or in an unknown way, counts as a submission. Every new tab gets the same request
  rules, which attach just after it opens, and is closed with the task. A tab that opens while the model decides is
  looked at after the next step.
- **Panels that open by themselves.** The model first sees only an open panel, because that is usually what a step has
  opened. When it asks for more, `_in_view` remembers the panel and shows the whole page from then on. That costs no step,
  for up to `MAX_PANELS_PASSED` panels. If something lies over a control, `_covering` names it and nothing is clicked.
  Text and keys go to whatever has the focus, so `_open_the_way_for_keys` first moves it to the control and sends nothing
  if a panel that was already open keeps it.
- **A link that takes no pointer.** Some lists lay a named link over each card and let the pointer fall through to the text
  below (`pointer-events: none`). Such a link is meant for the keyboard, so the worker focuses it and presses Enter
  (`_under_a_keyboard_link`). The check of a press judges the link, then what a click would really hit there, and then
  the key itself. A link that the page blocks as a whole, that an open panel covers, or that has another control in its middle, stays
  covered.
- **An item's own link.** The capture keeps the text and address of each visible link. A reported item gets `own_url`
  (`_own_address`), so the answer can link each hotel or flight itself and not the list. It is the one address that goes
  by the item's name on that page. If several do, the one in the cited lines counts. If no link shows the name, the
  address counts to which every link of its card leads. That can be an advert if it is the card's only link. The item gets none if another item has the same address, or if the address is private or can do something.
  An address that the worker reads and reports itself is confirmed if its link shows the item's name, or if it is this
  same address (`_is_link_of`), so the report never doubts a link that the item already has.
- **A site that leads to another one.** The worker compares the page's publisher with the one where the task
  began (`another_site`), unless it began on a page of search results. On a different one it is told to go on and report
  there instead of calling that a blocker, without signing in, entering personal details or booking. The result then has
  `read_on_another_site` with both names, and the page the writer sees names the first site, so the answer names the real source.
  A later task that starts on the second site directly no longer knows about the first.
- **Failed pages.** The model names a failure with `source_failed`, and the current page has
  to show the text it quotes. The worker opens a page with a site error once more, by GET,
  and does not repeat the control that led there. It never does so after personal details
  were typed, after anything was submitted by another method, also in the background or in a frame, when the
  address itself can do something (`acting_address`), or when access was refused. `_open_failed_again` holds all of
  these conditions. If the page then works, `PageEvidence` remembers the quoted lines that no other page shows. When the
  site shows them again after another control, the page is opened again without asking the model, each address
  once and at most `MAX_FAILED_PAGES_OPENED` in one task. The
  handoff then names the failed address, the kind of failure, and asks for a different site.
  The main model keeps the site and page tools directly on its menu for that next visit
  (`_only_public_reads` in `agent_turn/prepare.py`). `_next_site_step` there is the only place that
  decides whether another site follows. After three failed visits (`MAX_FAILED_VISITS`) the
  site tool is withdrawn, and if nothing else was asked, the model has to answer. If something
  may already have been submitted when the site failed, no other site is offered and the user
  is asked to check first. `_TurnCompletion` in `agent_turn/completion.py` adds that request to every
  final reply, so it does not depend on what the model writes. That holds for every kind of request, also when the visit brought facts
  or a later one succeeded. It costs something: a plain search on a site that sends its form by POST
  looks the same as a booking, so it also ends after one failure. If its answer does not get through, code names the
  sites that were tried and what happened, and so it does for any answer that stays incomplete (`_name_failed_sites`). The fields of a failed page are never an answer.
  If the page itself was refused (HTTP 403, 429 and similar) and the model gives no usable
  report, code makes the same handoff.
- **Typing** is not an uncertain action. A control that takes no text is refused before
  anything is typed, and a failed fill returns to the model with a fresh capture. When
  a click or key press loses its receipt, the watch of `press_guard.py` says whether the page got
  it. The watch stays on, because a busy page can get the press late. A click that never arrived can
  be tried again, once for each control. For a key press that is not enough, since a page can hide it. One that arrived in full counts as done, and
  the next capture shows what followed. If only a part of it arrived, or the page cannot say, the
  task ends. The result then names the kind of error and where it happened (`stopped_by`), without
  its text. Only for a page that could not be read does it hold the browser's first line, without addresses or quoted parts.
- **Pages that build themselves up.** A new page often shows an empty frame first and replaces it once its scripts
  run. After a step that leads to another address, the capture waits up to 3 seconds for the page to go quiet. If the
  chosen text field has been replaced since the capture, `_same_field` takes the only one with the same kind, name,
  heading and row at the same address. A press is never carried over: a new button with the same name can belong to
  another item or to the next step, so it goes back to the model.
- **What a step offers the model** (`BrowserDecisionModel.choose`). The choices come in a fixed order: the ones that every
  step has first, those that depend on the page last. Their descriptions hold no control IDs, which stand only in the
  page's action list. So the start of each request stays the same and a provider can reuse it. The task also names
  its owner to the provider (`model_prompt_context`), because some look for an earlier request only under that name. Code checks each ID
  (`NavigationControls.resolve`) and runs nothing for one that was not offered.
- **Lists that load after a press** (`_page_answered`, `ActionNetworkObservation.wait`). A page often asks for the next
  part only once it has the first, and keeps the old rows under a new heading until then. So the page counts as answered
  once no data request to its own host is open and none follows within 0.4 seconds. The first answer has 6 seconds, and
  all parts after it have 3 together, because some pages keep a request open or ask again all the time. Time in which Nullion
  itself holds a request for its check is not part of that: the page gets that time again after each one. Limits: a
  request to another host is not waited for, and a page that is slower is read as it is, with `request_pending`.
- **Pages that move on.** A site can send the browser through several addresses. Each new document ends a read that is
  under way, so `_capture_ready_page` reads again for up to 8 seconds before the page counts as unreadable.
- **A question one website left open** (`_operate_named_site` in `agent_turn/discovery.py`). Reading a page is tried
  first. If a required part is still open, the worker is asked once. A plan that asked for the worker and a
  named site whose pages all failed get there without being asked for. In every other case only the writer brings it in
  and names the missing part, which is then all that the worker looks for. That works when one website is left (`_why_one_site_is_left`): the request names it, or the
  plan holds only that one ready, also if nobody tried it. One of several planned sites counts when every page that was
  tried is on it, when all the others were tried and failed, or when every search hit that was opened led there. A site
  that refused never gets there. The log says which of these reasons brought the worker in.
- **The pages of a blocked visit** (`pages_of_blocked_visit` in `source_observation_contract.py`). A visit that ends
  blocked is no evidence, whatever it says. The pages it read are, so they get a receipt of their own, as an ordinary page
  read, placed before the visit's. The last state of each address counts. The visit stays the latest step and stays blocked.
  There is no such receipt when the user has to act, when the site refused the visit, when the open page asks for a password,
  when something may already have been submitted (`may_have_submitted`, also if the site itself did not fail), in a program,
  or when the request is for an action. An earlier page that asks for a password is left out alone. A press that was left
  to the user is no reason to hold the pages back: what they say is true without it.
  A page can be from an account of the user. A chat therefore keeps the addresses of these pages and never their text
  (`visit_pages_for_history`), as for the other pages of a visit.
- **A card with something over it** (`_open_spot`). The link of a card often lies below the card's own picture. The click
  then goes to the part that is free, as a person would do it. What an open panel covers stays covered, and so does a card
  whose only free part is another button. `press_guard.py` still judges the press.
- **A box that has no size** (`_LABEL_THAT_SHOWS_IT`). Many sites draw a checkbox or radio button themselves and give the real
  one no size. The click then goes to its label, unless the label holds any other control. It is compared with the list and
  judged like a click on the box. One limit: a plain part of the label with a click handler that only a script added cannot be seen.
- **An address that leads to another site** (`_other_site_opened`). No worker opens there on its own. The result names
  the address that opened, and the main model may call `browser_run_task` again with it.
- **Links that run a script.** Older sites write a button as a link with a `javascript:` address. The worker presses it
  like a button. `press_guard.py` judges its words and also what the scripts in its address and its `onclick` are called. Any other address that is not
  http or https stays refused.
- **Closed menus** (`_menu_lines`). The text of a page also holds every option of its dropdowns. They fill the first
  view with times and numbers, so those lines are left out there. The control beside it lists the options and the
  chosen one. Line numbers stay as they are.
- **Steps so far** (`browser_trail.py`). The model sees one page at a time. Each decision also gets
  the steps this task has taken, with the text typed, the option picked and what followed: another
  page, a change, nothing, or a view it had before. A view is compared by address, text, control
  states and field values, not by control ids, so a menu that opens and closes counts as the same
  view. Code only names a repeat. The model decides what to do about it.
  Names are cut here. If the pressed row says more than that, such as the times of a flight, the step has `read_on` with
  the capture and the control that show all of it, because the page that opens often does not repeat it.

Several calls in one reply run in order. An identical call that directly repeats another one
runs once, and the receipt counts it in `identical_repeats_not_run`.

Limit for the approval design: a background submit blocks opening the page again, but code
cannot tell a booking from a search that is sent the same way. If the site then fails, another site
is still offered, so only the worker's instruction not to book protects here. The approval step has to
record a booking before it runs.

Repeated adaptive actions on unchanged page state hand off with the captured
observations. A fresh post-action capture confirms the stall before the worker
stops, and productive interactions keep running.

Screenshot extent belongs to the existing structured tool-scope decision and
survives scope expansion and Code Mode. Automatic captures use a viewport for
websites and preserve complete local rendered documents. An explicit full-page
selection carries a quote from the current user request as provenance; the quote
does not itself prove intent. A screenshot argument cannot expand the selected
extent. Native receipts retain requested and effective modes and any adjustment;
completion checks the actual PNG against the selected capture contract.

The adaptive browser worker handles adaptive multi-step browsing after an
exact structured scope selection. Auto or CDP mode uses the configured managed
browser. Explicit Playwright or headless mode uses an isolated browser. The
worker uses the configured model through a local bridge. Native tools handle
straightforward page reads and form actions. Frequent live polling uses its
prepared narrow read contract. See the [browser guide](../src/nullion/plugins/browser_plugin/README.md)
for setup and ownership details.

In isolated adaptive sessions the optional Stagehand navigator opens the
leased Chromium target and observes its accessibility tree. The SDK callback
binds frame and backend node IDs to the current native offer. Only the shared
navigation planner and provider bridge choose the next step. The model never
receives the raw SDK tree. Playwright executes the selected live control once,
preserving policy, cancellation and interaction receipts. In either mode
Crawl4AI reads visible row context from the same page capture by record and
control ID. These labels guide navigation. PageEvidence still owns reportable
facts. The research graph, citation bindings and writer are unchanged.

Model timing events retain reported token counts when the provider supplies
them. Nested browser performance records retain model/capture time, call count,
reported usage and the count of calls with reported usage. Missing usage is
unknown rather than zero; these measurements do not imply a provider quota
percentage or billing estimate.

To find out why a browser task failed, a developer can create the folder `browser-step-log` in
Nullion's home. While it exists, `_keep_step` writes one private file for each decision, with what
the model saw and what it chose, without screenshots. Known key formats are redacted, but the files hold page text and typed
values, so use it only with made-up tasks and remove the folder afterwards. Nullion never creates it.

**A browser that starts slowly**

Nullion waits 10 seconds for a managed browser to answer (`BROWSER_START_SECONDS`), and up to
60 while its process is visibly still starting (`BROWSER_SLOW_START_SECONDS`). A closed browser
gets a second try within the same 60 seconds before the user is asked what to do. A browser that
is already starting with the saved profile is not started again. If the running programs cannot
be listed, Nullion goes by its own last start. It can then open a second window only when another
Nullion process started the browser. Both ways to start it use one lock per port, and a stopped request starts nothing. A page read keeps its own time budget on top of this
wait (`BROWSER_CONNECT_SECONDS`).

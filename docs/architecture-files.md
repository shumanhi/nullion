# File and artifact details

Part of [Runtime architecture](architecture.md), which holds the core rules.

## Artifact and source completion

Words from a page, a mail, a calendar or a plan can hold an attachment line of
their own. Every renderer of such words passes them through
`artifacts.literal_attachment_text`, so they stay readable and name no file.
`research_presentation._inline` does so for all research items. A written answer
keeps an attachment line unless its path stands on a page that was read. Clean-up
steps that remove emojis or tags pass `artifacts.without_new_attachments`, so they
cannot join letters into an attachment line that nobody wrote.

The delivery step has the last word on where a file may come from. It attaches
files from Nullion's own output folders and uploads. A file elsewhere on the
computer needs a receipt: a local tool of the same run made, opened or found it.
A page that names the path is no receipt, and neither are the words of the reply.
A terminal command vouches only for files that it names itself, or that it printed
and that changed while it ran (`local_files`). The rest of its output can be a page. The saved turn shortens a long
result, but it keeps the files that the command vouches for and the first paths that a search found. A turn that resumes after an approval
returns only text, so such a file is first copied into the artifact folder.
A scheduled job does the same once, between preparing its result and sending it
(`_cron_run_files_in_reach_node`): later steps have no tool results, and they use
the copy as the job's file. The digest from the check stays, so a file that
changed after the check is still withheld. When a file can't be sent, the job's
text still arrives and names it.
A chat answer keeps its text in the same case. `answer_with_missing_file` puts the
reason below it once, for every platform. A reviewed partial reply stands alone. So does a recorded
failure that already is the whole answer (`failure_is_reply` in the delivery manifest).
Raw tool text and Nullion's own line about the attached file never stand above the reason.
When the run did nothing but make files, a reply of one sentence is about the missing file and goes with it.
Other deliveries without receipts attach only from Nullion's own folders. So
does the web chat.

`picture_files` is the only place that opens a picture. Pillow goes by a file's content and not by its name, so
`open_picture` names the types that people really send: PNG, JPEG, GIF, WebP, BMP, TIFF, AVIF and ICO. Any other type
fails there and reaches no reader. The libraries that write Word, Excel and PowerPoint files open pictures on their
own, so they get the path from `require_picture`. HEIC, the iPhone's own type, can't be read: there is no reader for it.

`static_html` is the only place that takes scripts out of a page or mail. A saved copy of a website and the page that
becomes a PDF also start with its rule for the browser that no script may run (`NO_SCRIPTS`). That stops what is no
script element, such as `onclick`.

`error_text` decides what a person reads when something failed. `shown_error` returns a sentence that Nullion wrote
itself, and a plain one for everything else, because other errors can name paths, addresses and code. Those go to the
log. The chat, the model test and saved settings also show the reason a model provider gave, such as a wrong key.

Separate captured records may share a display name, such as two departures from
the same carrier. Presentation deduplication compares the verified title and
details actually shown; a shared title or page is not a record identity. Exact
duplicate cards remain rejected.

A typed artifact format contract keeps supporting files out of the delivery
selection. Competing revisions within one format still require an explicit final
selection. Terminal creation scopes use the current workspace artifact directory;
ordinary shell inspection keeps its configured working directory. Web downloads
must resolve through permitted artifact roots, and a missing download must never
be reported as an attachment success.

A scheduled job's `embedded_html` entry asks for one page that opens on its own.
A page without pictures meets it, and a page with pictures inside is preferred.
Known limit: pictures are only required when the scope request also declares
`embedded_media_artifact_extensions`. The entry alone does not require them. A
finished page in a planned format is never replaced by text. A picture whose
origin differs from the plan is not sent in its place.

Media repair feedback distinguishes a missing file from missing embedded raster
data and exposes current-turn reusable image paths. A selected linked/plain
report may accompany a separately selected, verified embedded report; an
unselected older image-bearing draft cannot satisfy that obligation. Repair
targets the existing output rather than recreating the entire package.

Staged files retain provenance aliases to their original generated paths. Those
aliases can select only known deliverables; several revisions sharing one source
path remain ambiguous. A successfully downloaded source image may replace an
earlier browser collection candidate without changing the required final format
or attaching either source image to the chat.

SVG embedding renders the actual self-contained artwork in an inert Chromium
image document with external requests blocked. Content-addressed raster copies
are written atomically; adjacent PNG files are not assumed to be equivalent.
Conversion failure must not fabricate a generic image in place of the artwork.
Self-contained SVG image data URIs (base64 or percent encoded UTF-8) use the same
resource validation and native rendering as inline markup. Inline HTML SVG
normalizes HTML character references for XML rendering and preserves local
XLink references. Data documents remain strict XML. Failed media guards retain
only structural counts in diagnostic summaries, never the private HTML body.
PDF HTML can supply a complete inline SVG directly. The shared media guard
recognizes actual drawing elements; empty, malformed, and definition-only SVGs
do not satisfy the visual requirement. The typed media contract reaches the
native tool invocation after scope changes. When that contract requires an
embedded visual, the PDF adapter resolves the SVG's document CSS in an inert
browser and embeds its actual pixels, preserving the original viewport and
layout. External resources remain blocked. The final PDF must contain the
embedded image; a successful conversion call alone is insufficient. Ordinary
PDFs without this requirement retain their native vector rendering.
Self-contained HTML preserves complete inline SVG artwork unchanged. Its writer
and final file-evidence counter use the same structural drawing and resource
checks; empty definitions and external image references do not qualify. Native
HTML/PDF scope declarations retain these supported visual requirements even
when no separate browser or image-generation tool is selected.
The media guard consults the saved artifact's native media evidence when an
inline illustration has no separate source-image path. A separate plain memo
can accompany an illustrated poster without being forced to generate another
image. PDF print measurement uses the paper's print viewport and media, and an
automatically inserted illustration cannot collapse the following grid/flex
content to zero width. Generated captions do not expose source asset filenames.
PDF media preserves the complete image rather than cropping it to fill its box.
Spreadsheet cells remain data even when a value is an image filename or URL.
Embedding requires an explicit media field or image-path argument; listing files
must not silently become an image-generation or media-repair workflow.
Browser JavaScript inspections attach independently read local-document
provenance. Inspecting a generated document does not count as new source
research or make its own file stale. An arbitrary script return value cannot
claim that provenance. PDF printing keeps headings with their following content.
PDF pagination and styling follow the shared [layout guidelines](pdf-layout-guidelines.md).
Ordinary reports flow across sheets; explicit page contracts retain deliberate
boundaries. Long content may continue between pages without global shrinking,
while compact related blocks and heading introductions remain together where
practical. Exact page counts are verified against the rendered PDF, never met
by dropping overflow content.

Material-requirements planning also corrects an invalid structured response once,
without tools or repeated file creation. Diagnostics record the failed schema
check and attempt number. Prepared filenames and repaired versions do not
invalidate an otherwise unchanged requirements contract; new evidence-tool
families and changed request context still invalidate it. Large existing
contracts receive a bounded response budget proportional to their row count.

Chat delivery commits a bounded conversation checkpoint instead of waiting for a
full runtime snapshot. It includes current thread metadata, recent receipts,
idempotency keys, and active task-frame state. A late scoped writer can append its
receipt and merge committed keys without rewinding a newer conversation head.
The shared HTTP/WebSocket chat path and approval continuations hold the existing
runtime-turn guard for their entire execution. Full dashboard status refreshes cannot replace that active
store while tools or the model still use it. After the turn, normal refresh can
observe other committed writers; conversation receipts and later tool timings
remain durable. Checkpoint reloads for dashboard status run outside the ASGI
event loop so a slow read cannot block chat completion or health responses.

CommonMark lists written with repeated `1.` markers are rendered and saved with
distinct visible ordinals. Numeric follow-ups resolve against those same saved
choices; separate lists and code blocks retain their original meaning.

A command that exits unsuccessfully does not make core execution unavailable.
The agent can correct its command under the same permissions. Identical failing
invocations still exhaust the failure budget, and that typed terminal state is
preserved through outer recovery rather than starting the whole request again.

Focused completion repairs have a bounded iteration budget. Browser cancellation
propagates to the owning isolated worker and releases its resources before another
request uses them. Linked clarifications may reuse an exact source declaration
from selected user-request ancestors for read tools; background history cannot
supply that authorization, and account writes retain their current-turn checks.
Internal browser jobs carry structured conversation and invocation ownership ids
so diagnostics and scoped cancellation do not depend on rewritten task prose.

Recovery runs carry current-request receipts into the graph before validating
completion. Conversation, principal, and request identity must match; another
conversation or a different request cannot reuse those receipts as current proof.
A retry retains completed invocation signatures and files while preserving the
registry's original action authority and normal approval checks.

A later inspection is a read receipt, not a new producer version. Its referenced
path cannot invalidate the generating tool's image provenance. An actual rewrite
still invalidates that proof. When packaging changes the delivery format, a
separately requested, self-contained sibling can retain its original format only
through a validated selection bound to that exact path and producer version.

A recovery also receives bounded, request-owned tool receipts in its model
context, after conversation/principal/request identity checks. Holding receipts
only in graph state cannot inform inference. Scope inventories are excluded and
serialized outputs stay inside the untrusted-evidence boundary. This recap grants
no new tools or actions. Optional link capabilities do not become required work;
link follow-up hints need an explicit boolean obligation before triggering a
recovery. Existing structured required reads still run through normal fulfillment.

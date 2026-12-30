# Configuration and local data

Use Web **Settings** for normal setup. The installer writes the instance's
`.env` under `~/.nullion` by default. A custom `NULLION_HOME` selects a different
instance. Restart the affected service after changing environment settings by
hand. Choosing another model in Settings or with `/model` needs no restart;
launchers also accept an explicit `--env-file` where shown by `--help`.

## Local HTTP connections

`nullion-tray --poll-interval 10` checks health and status every ten seconds by
default (minimum two seconds). Each tray owns a pool with at most two connections
and one idle connection, isolated from other instances. It bypasses environment
HTTP proxies for its local service. Failed health checks back off exponentially
up to 60 seconds; a manual refresh bypasses that wait. Concurrent refreshes are
coalesced, and quitting closes the pool.

The web launcher keeps idle HTTP connections for 75 seconds. Tray and Codex
model pools expire idle connections after 60 seconds, allowing normal tray polls
to reuse a connection. Custom server launchers should keep the server idle
timeout longer than the tray polling gap to preserve this benefit. Polling
intervals longer than these idle limits reconnect normally.

Apply the upgrade to both the web service and tray, then restart both. Each
running instance needs the updated pair; an older development or stage tray
continues using its previous transport even after production is upgraded.

Codex model variants share their originating client's pool (100 maximum
connections, 20 idle), while authentication headers and deadlines are supplied
per request. Pools close on explicit shutdown or when their last owner is
discarded. An unconsumed or failed model stream is closed, so reuse depends on
the provider completing the HTTP body. This never extends a response deadline.

Restart POST requests are not automatically replayed. If a response is lost
after sending, the tray reports an unknown result; check status before retrying.
A failure to establish the connection can still use the existing CLI fallback.

## Model

| Setting | Meaning |
| --- | --- |
| `NULLION_MODEL_PROVIDER` | Configured provider, such as `openai`, `anthropic`, or `codex` |
| `NULLION_MODEL` | Model identifier; a comma-separated value selects its first nonempty entry for chat |
| `NULLION_OPENAI_API_KEY` | Key for the OpenAI-compatible client; provider-specific credential settings are also supported. With `openai` and no other endpoint, a key that doesn't start with `sk-` is reported as an error, unless it is a short-lived access token issued by OpenAI. It never switches to a saved Codex sign-in. A failed Codex sign-in never uses this key either: chat asks you to sign in again |
| `NULLION_OPENAI_BASE_URL` | Optional base URL for a compatible endpoint |
| `NULLION_REASONING_EFFORT` | `low`, `medium`, or `high`, where supported by the model |
| `NULLION_AGENT_MODEL_TIMEOUT_SECONDS` | Per ordinary agent model call: default 60 seconds for low, 150 for medium and 240 for high reasoning effort, and 60 for models without an effort setting; bounded to 10–240 seconds |
| `NULLION_STEADY_REQUEST_START` | Keeps the beginning of a question's requests the same, so OpenAI can reuse it: default `on`; `off` sends the plain requests |
| `NULLION_ARTIFACT_MODEL_TIMEOUT_SECONDS` | Per artifact or structured source-answer preparation call: default 120 seconds, bounded to 30–180 seconds |

### Sign in with ChatGPT

Choose **Codex (OAuth)** under **Settings → Model → Provider** to use your ChatGPT
account instead of an API key. To sign in or sign in again, use **Re-authenticate**
there or run `nullion-auth --reauth codex`. Your ChatGPT plan's limits apply. When
the plan is used up, Nullion says so and names the time it resets if OpenAI
provides one. An API key and the sign-in never replace each other on their own.

With `codex`, Nullion uses and renews only its own sign-in. Until it has one, it can use
the Codex app's current access from `~/.codex/auth.json`, but it never renews or changes
that file's sign-in.

These are per-call deadlines, not a total task duration. Exhausted model-call
timeouts are reported separately from the overall request deadline. Answer
preparation can recover selected source excerpts without repeating research;
it still reports unfinished work and does not certify completion.

Use `/models`, `/model [provider] <model_name>`, or Settings → Model to select
from the models actually available to your account. The next question uses the
new model. A question that is already running keeps the one it started with. If
the key or sign-in for the new provider is missing, Nullion says so and keeps the
current model. A comma-separated model list
is not a promise of automatic failover for every error. Keep secrets out of
shell history and issue reports; use credential fields or the configured store.

## Capabilities and visibility

Requests use the [limits for one question](#limits-for-one-question), the
iteration limits and user cancellation.
The removed `NULLION_REQUEST_MAX_TOOL_CALLS`,
`NULLION_REQUEST_MAX_MODEL_INPUT_CHARS` and
`NULLION_REQUEST_MAX_EVIDENCE_INSPECTIONS` settings have no effect, including
if left in an existing environment. Diagnostic counts do not stop requests.
Schedules and account permissions are unchanged. Large
source histories are compacted without discarding original receipts; native
email bodies retain text beyond the former 6,000-character cutoff. When a
readable snippet replaces a low-signal body preview, `body_payload` preserves
the original decoded text and `body_is_preview` identifies the preview.
The newest result batch is consumed before archival compaction. Exact inspected
windows remain available across later tool steps while their owned source is
unchanged; parallel inspections must not erase one another's findings.

| Setting | Meaning |
| --- | --- |
| `NULLION_ENABLED_PLUGINS` | Comma-separated enabled capability plugins |
| `NULLION_PROVIDER_BINDINGS` | Explicit `plugin_id=provider_id` bindings |
| `NULLION_ENABLED_SKILL_PACKS` | Enabled instruction packs, without granting access |
| `NULLION_WORKSPACE_ROOT` | Default file/project root |
| `NULLION_ALLOWED_ROOTS` | Additional allowed filesystem roots |
| `NULLION_BROWSER_ENABLED` | Enable the browser capability |
| `NULLION_BROWSER_BACKEND` | `auto`, `cdp`, or `playwright` for low-level browser tools |
| `NULLION_BROWSER_PREFERRED` | Preferred visible browser app |
| `NULLION_BROWSER_CDP_URL` | Managed browser CDP endpoint, when configured |
| `NULLION_BROWSER_WORKER_PYTHON` | Optional interpreter override for the browser worker subprocess |
| `NULLION_BROWSER_NAVIGATION_ENGINE` | Defaults to Playwright. Set `stagehand` for isolated adaptive navigation in a temporary profile. Shared browsers keep Playwright. |
| `NULLION_BROWSER_SEARCH_ENGINES` | Search engines for browser research, in order and separated by spaces. Each is `default` for the managed browser's own engine, or an HTTPS search address with `{searchTerms}` in its query. Defaults to the browser's own engine, Google, Bing and DuckDuckGo. An engine that refuses or shows a check rests for 15 minutes |
| `NULLION_BROWSER_ALLOWED_DOMAINS` | Comma-separated domains the browser may open; empty allows all |
| `NULLION_BROWSER_BLOCKED_DOMAINS` | Comma-separated domains the browser never opens |
| `NULLION_BROWSER_BLOCK_PRIVATE` | Blocks local and private network addresses in the browser; on by default, `false` turns it off |
| `NULLION_DIRECT_WEB_FETCH_ENABLED` | Opt in to the direct fetch tool |

`/verbose on`, `/verbose off`, and `/verbose status` control activity details.
They do not control planner-card visibility. **Settings → Execution → Planner
cards** saves `NULLION_TASK_PLANNER_FEED_MODE=task` or `off`; the default is
`task`. The legacy `NULLION_TASK_PLANNER_FEED_ENABLED` value is read only when
the mode is unset. Activity may be enabled independently of planner cards.
`/planner <message>` starts one explicitly planned request, rather than changing
card visibility. `/thinking` and `/streaming` control separate displays.
**Setup tips** in the same settings saves `NULLION_SETUP_TIPS_ENABLED`; the default
is on.

See [Plugins](plugins.md), [Skill packs](skill-packs.md), and
[Browser tasks](../src/nullion/plugins/browser_plugin/README.md) for exact setup.
Live-tracker worker capacity and recurring-job capacity are separate persisted
Web settings, not undocumented environment switches.

The browser worker uses Nullion’s application environment by default. If you
set `NULLION_BROWSER_WORKER_PYTHON`, use an environment with Playwright and
Crawl4AI installed. The worker can still access existing sign-in state through
the configured browser profile.

### Limits for one question

One standard question may use up to 22 model calls, 700,000 tokens and 300 seconds
of waiting for the model. Extended research doubles these limits, and Exhaustive
research allows four times as much. Time spent on web pages doesn't count.

At a limit, Nullion goes on by itself if it has made progress since the last time,
up to twice these amounts. After that it answers with what it has and names what is
missing. Only if it has nothing useful to show does it give you two choices:

1. **Continue** allows one more portion of the same size and uses the results so far.
2. **Stop** ends the question. The findings already shown stay available.

Reply with the number, or use the buttons where the chat offers them. No more
research runs until you choose, and the next limit asks again. A question that kept
repeating the same steps ends without Continue. Scheduled jobs have their own
limits, described under
[Interactive output budgets](#interactive-output-budgets-and-retained-evidence).

### Research and chat settings

Within these limits, standard research may use 48 tool calls and 16 model calls.
A focused question uses at most 12 and 8. Extended and Exhaustive research scale
the standard counts by two and four. A scheduled job that only sends verified alerts
may use at least the tool calls of Extended research. The writing phase has
its own defaults of eight calls and a time limit that follows the model’s
reasoning effort: 60 seconds for low, 150 for medium and 240 for high. Each
model call uses the same scale unless `NULLION_AGENT_MODEL_TIMEOUT_SECONDS` is
set. Models without an effort setting use 60 seconds. Per-model deadlines and request
cancellation still apply. Configure the base values with
`NULLION_RESEARCH_TOOL_CALLS`, `NULLION_RESEARCH_MODEL_CALLS`,
`NULLION_RESEARCH_WRITING_CALLS`, and `NULLION_RESEARCH_WRITING_SECONDS`.

An authenticated admin can read supported settings in chat and preview one
change for approval. Supported settings include planner cards, activity
display, chat streaming, and live-tracker concurrency. The approval shows
the exact proposed value.

## Chat adapters

Telegram uses `NULLION_TELEGRAM_BOT_TOKEN`,
`NULLION_TELEGRAM_OPERATOR_CHAT_ID`, and `NULLION_TELEGRAM_CHAT_ENABLED`.
Use `/chat <message>` when plain-text chat is disabled. Share a location using
Telegram's native attachment control and send the related request in that chat.
The share is temporary and scoped to the sender and chat.

Slack uses `NULLION_SLACK_ENABLED`, `NULLION_SLACK_BOT_TOKEN`, and
`NULLION_SLACK_APP_TOKEN`. Discord uses `NULLION_DISCORD_ENABLED`,
`NULLION_DISCORD_BOT_TOKEN`, and `NULLION_DISCORD_OPERATOR_USER_ID` for its
single-user operator. Authorize member accounts under Settings → Users.
Never use a bot token as a substitute for an authorized user's identity.

What the apps need:

- **Slack:** Socket Mode with an app token that has `connections:write`. The bot
  token needs `chat:write`, `im:history`, `files:read` and `files:write`, and the
  app needs the `message.im` event.
- **Discord:** Message Content Intent, and permission to view the channel, send
  messages and attach files.

### Shared channels

Other people can read a Slack or Discord channel. Nullion keeps a separate
conversation there for each person and channel. It doesn't use your saved memory
or the history of your private chats in a channel. Commands that show saved
information or settings work only in your private chat. A request can be
approved in a channel only if it was made there.

An answer in a channel is visible to everyone who can read it, including what
Nullion looked up for it. Ask about private matters in your private chat.

## Members and permissions

Add people under **Settings → Users** and turn on **Enable other users**. The
configured operator is the only admin.

- Each member works in their own workspace, with their own files, memory and
  connected accounts.
- For anything beyond that, Nullion asks the admin. The member sees that the
  request is waiting and gets the result or the refusal in their own chat.
- An approval counts only for that member. Approved web access is the exception.
  It is shared by everyone.
- People who are not on the list, or are inactive, have no access.
- Members share the browser profile. Don't leave accounts signed in there that
  members shouldn't reach.

See [who can use which command](commands.md#who-can-use-which-command).

## Memory

Nullion remembers preferences and facts across conversations.

- **Preferences** are included in every question, such as how you like answers
  written or that you want to confirm emails first.
- **Other facts** are added only when they match your question, at most five at a
  time. Nullion finds them with a search on your computer, without asking the model.
- **What you ask Nullion to remember stays** until you delete it, unless you give
  an end date. The same goes for facts you edit. Temporary details that Nullion
  picks up by itself expire after days or weeks.
- **A correction replaces the old text.** You can bring the earlier text back.
- Passwords and keys are not saved as memory.

Open the memory list in the app to see each entry, when it is used and how long
it is kept. You can edit the text, add other words that should find it, bring
back the earlier text, or delete it. In your private chat, use `/memory` to see
entries and `/memory delete` to remove them.

Entries are sorted into three groups: **Preferences**, **Setup and projects** and
**About you**. The group doesn't say how long an entry stays. Each one shows its
end date, or that it has none.

**Settings → General → Memory & Learning** turns memory on or off and sets how
many entries each workspace can keep.

| Setting | Meaning |
| --- | --- |
| `NULLION_MEMORY_ENABLED` | Remember facts across conversations |
| `NULLION_MEMORY_LONG_TERM_LIMIT` | Most entries in **Preferences** per workspace: default 100, at most 200 |
| `NULLION_MEMORY_MID_TERM_LIMIT` | The same for **Setup and projects** |
| `NULLION_MEMORY_SHORT_TERM_LIMIT` | The same for **About you** |
| `NULLION_MEMORY_SMART_CLEANUP_ENABLED` | Delete the oldest facts when memory is full; off by default. Facts you wrote or edited are never removed |

## Data and encryption

New installations keep API keys, bot tokens and passwords out of `.env`. They are
in `.env.encrypted` beside it, protected by the key for provider credentials
(`credentials.key` with local key storage), and Nullion reads both files as one.
A value that you write into `.env` by hand is used first. Older installations
keep them in `.env` unless you say yes when the installer asks, or move them yourself.
Restart Nullion afterwards:

```bash
python -m nullion.env_secrets ~/.nullion/.env            # only count
python -m nullion.env_secrets ~/.nullion/.env --move
python -m nullion.env_secrets ~/.nullion/.env --undo
```

Undo the move before going back to an older version, which reads only `.env`.
Updating or rolling back inside Nullion does that for you.
Names that end in `API_KEY`, `SECRET_KEY`, `ACCESS_KEY`, `PRIVATE_KEY`, `TOKEN`, `SECRET`, `PASSWORD` or `PASSPHRASE`
count as secrets.

The default runtime checkpoint is `~/.nullion/runtime.db`. It includes runtime
and audit state, scheduler records, and live trackers. Chat history uses
`chat_history.db`; provider secrets use the encrypted credential store.
The presence of encrypted history does not mean every file or every field in
the runtime directory is encrypted. `runtime.db` can hold readable text from your
chats, emails and jobs. On macOS and Linux, only your user account can open it.
Protect the entire directory and its backups.

`NULLION_KEY_STORAGE=local` is the default and keeps local Fernet key files
with owner-only permissions. `NULLION_KEY_STORAGE=system` uses macOS Keychain,
Windows Credential Manager, or Linux Secret Service. `keychain` remains a
macOS-specific alias. Back up encryption keys securely; a database without its
required key cannot be decrypted. See [Security](../SECURITY.md).

### How long data is kept

**Settings → Doctor → Stored data retention** sets the age at which stored data
may be cleaned up, and for which kinds of data. The default is **Never**.
With an age limit, older chats are deleted for good, once a day. Nullion asks you first.
A limit that was set before Nullion asked this question leaves your chats alone until you
save it again and agree. Your saved memory
and the record of job changes are not part of this setting.

Deleting a chat, a day in the chat history, or old chats by age removes the messages
from the chat list and the database. They can't be brought back. **Delete day** removes
the messages of that day in your time zone, and a question and its answer always go
together. These stay:

- files, memories, tasks, trackers, scheduled jobs and records of what Nullion did
- what a scheduled job already sent, so that it doesn't report the same thing again.
  It no longer appears in your chats
- when chats are deleted by age: requests that wait for your approval, with their text,
  until you answer or they expire after 30 days. Deleting a chat or a day ends them
- database backups made before an update, until newer ones replace them. Nullion keeps
  the last three, and never deletes copies you made yourself

A request that waits for your approval ends after 30 days without an answer, and
Nullion deletes what it saved for it. Ask again if you still need it.

### Changes to jobs, trackers and reminders

Nullion records when a scheduled job, live tracker or reminder is created, changed
or deleted, and when a job is turned on or off. Each record has the time and
whether it happened in chat, in the app or by Nullion itself. Ask in chat what changed. Changes made before this record
existed are not available.

### Detailed logging

`NULLION_LATENCY_TRACE_ENABLED` is off by default, also after an update from a
version that always saved these details. Set it to `true` and restart
Nullion to save the time of every model call, tool call and reply, plus an event
for each started read and each detected web address. This helps when looking for
a slow step and makes `runtime.db` grow faster. When it is off, chats, approvals,
actions, connections, errors, the audit list and slow-step warnings are still
saved, and a scheduled job still keeps the timings of its own run.

## Updates, recovery, and contributors

`nullion update` follows the latest release; `nullion update --hash` follows
repository head, which may include unreleased behavior. Health checks and
rollback protect updates but do not replace backing up your data. An update waits for
running scheduled tasks and restarts Nullion by itself when it is done. Before an update,
Nullion saves a copy of `runtime.db` and keeps up to three such copies. Recovery
commands and troubleshooting are in [Support](support.md).

Contributors use one repository for app code, tests, installer harnesses, and
local operations. Website source is maintained separately. Instance homes are
runtime data directories, not additional test repositories. See
[Testing](e2e-testing.md) before starting isolated verification.

### Interactive output budgets and retained evidence

Scheduled executions default to 128 model calls per run, shared across source
work, reviews, report composition and provider retries. Ordinary chat has its
own limits and a separate default of 48 iterations, set with
`NULLION_AGENT_TURN_MAX_ITERATIONS` (at most 96). This allowance counts model calls,
not tokens, tool calls or elapsed minutes; raising it permits more work but does
not make blocked sources accessible or remove the existing recovery rules.

`NULLION_CRON_AGENT_MAX_ITERATIONS` overrides the scheduled base allowance. For
compatibility with the existing execution policy, a fresh scheduled run shares
twice that value across all model calls (the default base is 64). Positive
explicit values are honored rather than silently capped at 40; invalid values
use the default, and zero/negative values use a base of one. With no explicit
scheduled override, a larger configured chat allowance can raise that base.
Existing saved approvals retain their original allowance and selected grant.

A scheduled run also goes on by itself while it makes progress, up to twice its
limit of lookups or tokens. Then it sends what it found, and the end of the
message names what it could not check. Doctor asks only if
nothing could be delivered, with at most one open question per task. Continue then
grants one more portion of the same size, with its prior work retained, and Stop
leaves the run ended. `NULLION_JOB_TOKENS` sets the model tokens of one portion;
the default is 1,500,000. These choices do not change `NULLION_CRON_AGENT_MAX_ITERATIONS`,
future schedules, connector access or action approvals. Stop affects only
the continuation. Each approved scheduled continuation shares its granted rounds
across execution recovery; recovery cannot silently double that grant.

When Doctor has delivered a scheduled-task failure alert, the next verified
check queues one recovery update for the same chat. For trackers, the update
says whether anything met the saved conditions.

Scheduled browser checks can capture visible option rows and their enabled
controls together. Alert decisions retain the selected evidence from that
check so a listed label alone cannot establish that the option is available.

An operator can save a `guarded_browser_action` with `submission_mode: observe`
on a verified-matches-only scheduled task using the authenticated cron API.
It checks the exact option labels and their controls on the saved page and
sends an availability update when a matching option is enabled. The observer
only reads the page.

`NULLION_WEB_INTERACTIVE_FAST_MAX_TOKENS` and
`NULLION_MESSAGING_INTERACTIVE_FAST_MAX_TOKENS` apply to the interactive chat
profile. They do not replace the configured workflow client when tool execution
or typed artifact work begins. A response truncated by that optimization is
retried with the original workflow client before a partial call can execute.
An explicit workflow output limit remains in force. The LangChain adapter also
inherits the configured client limit unless its caller provides an override.

Nullion offers a smaller tool menu for independent
chat requests. The model can answer directly or request tools by name and
declare output file extensions. Local work keeps history searches out of
the menu until selected. A complete, standalone calendar read can display
the agenda directly. Requests for analysis still use the writer. Scheduled
tasks, approval checks and recovery retain their existing tool controls.

`NULLION_TOOL_SCOPE_CLASSIFIER_MAX_TOKENS` defaults to 1536 so reasoning and the
structured decision can fit together. This is an output
ceiling for an already-gated selector, not additional calls on plain chat.
`NULLION_TOOL_SCOPE_CLASSIFIER_TIMEOUT_SECONDS` defaults to 30, allowing local
models time to process the scope prompt and return a usable decision. These are
ceilings; successful decisions return immediately. Older explicit token limits
such as 64, 96, or 512 can truncate the JSON decision; remove those overrides or raise
them when updating. An invalid selector cannot automatically turn previous
source-continuation hints into another source check. Invalid-decision diagnostics
record the output size, stop reason and budget without the private prompt.

Model context archives consumed tool results above 8,000 characters and bounds
aggregate archival tool history at 64,000 characters. These are context preview
targets, not limits on generated files, email volume, tool calls, or final output.
New result batches remain readable before archiving. Evidence with ambiguous
protocol ids remains intact even if that exceeds the preview target. Exact older fields remain
available through request-local retained-evidence inspection. Repeated invalid
argument diagnostics and superseded runtime checkpoints are compacted without
rewriting the original execution records or user instructions.

### User-local time display

The saved Preferences timezone is the source of truth for chat, Web timestamps,
history dates, cron descriptions, reminders, tracker notices, approvals and report
generation. The default clock is 12-hour with AM/PM; a 24-hour clock is available
only as an explicit saved preference. Web labels use these settings even when the
browser runs in another timezone or uses a 24-hour locale. Saving a change updates
visible chat timestamps without changing their stored instants. UTC is a valid
explicit user timezone and is never replaced by the host's timezone.

Scheduler expressions retain their stored execution timezone, and persisted/API
timestamps remain ISO timestamps with timezone information. Presentation changes
do not reschedule existing jobs. Date-only calendar events remain dates. Report
composition receives the same timezone and clock policy as chat; source times are
converted for display while source-zone context and machine timestamps are retained
when relevant. Invalid timezone/clock/date settings are rejected before saving.

Cron descriptions use the upcoming run's timezone offset, including DST, rather
than a fixed reference season. Cross-zone conversion carries minutes and weekday
rollovers. If a monthly pattern or DST transition cannot be expressed faithfully
as one local repeating pattern, the UI labels it custom and shows the exact next
run in the saved user timezone.

Media model, command and enable/disable changes take effect in Web after saving settings. Existing messaging services apply the same media adapter refresh when they next reload saved configuration; ordinary messages with unchanged settings reuse their registry. Configuring a model requires a usable credential and provider access, not just an enabled switch. A provider fallback artifact does not prove that the requested image was generated successfully.

To create pictures, open **Settings → Setup → Image generation**, choose **Provider model** and select a model. The list offers the current chat model when Nullion can ask it for pictures. With the ChatGPT sign-in these are its chat models, which use the plan's own image tool. They can make pictures while another provider answers the chat. A picture uses up the plan faster than an ordinary question. When the plan's limit is reached, Nullion says so and when it resets. It never switches to an API key on its own. With an OpenAI API key, first add an image model under **Settings → Model**.

Errors from a configured image model or generation command remain generation failures. The caller receives the provider failure, including available HTTP status and retryability metadata, instead of a placeholder labelled as the requested image. Authentication or depleted-credit failures require fixing the provider configuration or billing before retrying.

### Private research recordings

Production and ordinary installs ship with recording off. The dedicated
`~/.nullion-stage` installation defaults to recording fresh public web research.
Set `NULLION_RESEARCH_RECORDING=0` to disable recording or explicitly set
`NULLION_RESEARCH_RECORDING=1` to opt in. Restart the affected service after
changing the setting. Do not share recordings or the key.

Recording can include personal information in research prompts, preferences,
model inputs and replies, browser content, and the final answer. Use a
dedicated test profile. Recording excludes mixed account-tool workflows.
The initial planning step records the shape of the plan. It keeps values that the
tool offers, dates, and texts whose words all stand in the request. Any other text
can repeat saved memory, so a number replaces it. Of the numbers, only small counts that the tool asks for are kept.
A plan that uses anything but public pages keeps only the values that the tool offers. Writer exchanges
preserve the original request messages, instructions, tools, responses and
the evidence used for publication. The recorder stores encrypted files under
`.research-replay` in the installation home. Its local encryption key is in
the same private directory. Anyone with access to that account can decrypt
the files. Old execution folders are removed after seven days when another
recording starts. Disabling recording does not delete existing files.

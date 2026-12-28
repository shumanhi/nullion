# Commands

Chat slash commands use the shared operator handler. Use `/help` for the short
menu and `/help commands` for the complete list installed in your version.
Permissions and adapter support still apply. Telegram group commands can include
`@bot_username`; underscore aliases in Telegram's menu map to the same commands.

There is no live-tracker or cron-management slash-command family. Ask in chat or
use **Settings → Crons**. Agent tool names such as `create_live_tracker` and
`create_cron` are not slash commands. `/stop` cancels active session work, also
while an answer is being written; it does not mean “delete every schedule or
stop every persistent tracker.”

## Chat requests without slash commands

You can run a saved scheduled task by its exact displayed name. When you use
a partial or descriptive name, reply with the number beside the task you want
to run.

Ask for a particular format when requesting a table. For a large table without
a chosen format, Nullion can offer numbered choices for a chat table or an
export. Available formats depend on the conversation's delivery support.
Reply with the option number.

You can correct a request while it is running, for example with "Make the train
search for tomorrow instead". Nullion stops the old search and starts the new one.
If a short message could belong to more than one request, it asks which one you mean. In Telegram, you can also
edit your message.

When a question reaches its limit, Nullion goes on by itself while it still makes
progress, up to twice the normal amount. Then it answers with what it found and
names what is missing. Only if it has nothing useful to show does it ask: `1`
Continue or `2` Stop. See
[Limits for one question](configuration.md#limits-for-one-question).

An authenticated admin can ask to read supported settings or request a change.
Review the proposed value and approve it in the chat where it was requested.

## Chat commands

The following catalog matches `operator_commands.py`. Angle-bracket arguments
are placeholders. Numbered selections accept the displayed number where offered.

| Command | Purpose |
| --- | --- |
| `/help` | Show the quick-reference command menu |
| `/help commands` | Show the full command list |
| `/chat <message>` | Talk to Nullion Assistant |
| `/planner <message>` | Run a step-by-step planned task |
| `/stop` | Stop active work in this session |
| `/new` | Start fresh while keeping saved history |
| `/verbose [on\|off\|status]` | Toggle activity details |
| `/performance [on\|off]` | Toggle timing and token usage on replies |
| `/thinking [on\|off\|status]` | Show or hide provider reasoning summaries separately |
| `/streaming [on\|off\|status]` | Toggle streamed chat replies where supported |
| `/update [--ignore-checks\|--force]` | Update Nullion with automatic rollback. It waits for running tasks, then restarts by itself |
| `/restart` | Restart Nullion |
| `/models` | Show available and saved models |
| `/model [provider] <model_name>` | Switch to a different model |
| `/memory [all]` | Show saved memory |
| `/memory delete <n\|entry_id\|last-hour\|24h\|all>` | Delete saved memory |
| `/approvals` | List pending approval requests |
| `/approval <n\|approval_id>` | Show one approval request |
| `/approve <n\|approval_id>` | Approve one pending request |
| `/deny <n\|approval_id>` | Deny one pending request |
| `/grants` | List active permission grants |
| `/grant <n\|grant_id>` | Show one permission grant |
| `/revoke-grant <n\|grant_id>` | Revoke one permission grant |
| `/proposals` | List Builder proposals |
| `/proposal <n\|proposal_id>` | Show one Builder proposal |
| `/accept-proposal <n\|proposal_id>` | Accept a saved skill proposal |
| `/reject-proposal <n\|proposal_id>` | Reject a saved proposal |
| `/archive-proposal <n\|proposal_id>` | Archive a saved proposal |
| `/reminder cancel <task_id>` | Cancel a pending reminder |
| `/skills` | List saved skills |
| `/skill <n\|skill_id>` | Show one saved skill |
| `/skill-history <n\|skill_id>` | Show one skill revision history |
| `/update-skill <skill_id> <field> <value>` | Update one skill field |
| `/revert-skill <skill_id> <revision>` | Revert to a prior skill revision |
| `/ping` | Liveness check |
| `/version` | Show installed version |
| `/health` | Show runtime health summary |
| `/doctor [diagnose\|n\|start n\|complete n\|dismiss n]` | Diagnose health or change alert status; `complete` records your resolution choice |
| `/doctor run <id> doctor:<action>` | Request a supported Doctor action or receive its manual next steps |
| `/uptime` | Show current operator runtime uptime |
| `/status` | Show full runtime status |
| `/status active` | Show active work only |
| `/status <capsule_id>` | Show status for one capsule |
| `/deliveries [failed\|partial\|succeeded\|all]` | Show recent platform delivery receipts |
| `/system-context` | Show internal system context |
| `/codebase` | Show abstract codebase summary |
| `/tools` | Show available tool inventory |
| `/plugins` | Show installed and available plugins |
| `/plugins available` | Show plugin catalog |
| `/plugin <plugin_id>` | Show setup details for one plugin |
| `/skill-packs` | Show enabled and available reference skill packs |
| `/skill-packs available` | Show skill pack catalog |
| `/skill-pack <pack_id>` | Show setup details for one skill pack |
| `/backups` | List backup generations |
| `/restore` | Restore newest backup |
| `/restore latest` | Restore newest backup |
| `/restore <generation>` | Restore a specific backup |
| `/auto-skill [conv_id]` | Scan conversation history and propose automatable skills |
| `/accept-skill <n>` | Accept skill proposal number n from the last /auto-skill run |

### Who can use which command

The admin can use every command in a private chat. Members can use `/help`,
`/chat`, `/planner`, `/stop`, `/new`, `/verbose`, `/performance`, `/thinking`,
`/streaming`, `/memory`, `/reminder`, `/models`, `/skills`, `/skill`, `/tools`,
`/ping`, `/version`, `/health` and `/uptime`. Other commands change Nullion itself
or show other people's work, so they stay with the admin.

In a Slack or Discord channel that other people can read, everyone can use only
`/help`, `/chat`, `/planner`, `/stop`, `/new`, `/verbose`, `/thinking`,
`/streaming`, `/ping`, `/version`, `/uptime`, `/approve` and `/deny`. A request can
be approved or denied there only if it was made in that conversation. Use your
private chat with Nullion for the other commands.

## Performance footer

Use `/performance on` or `/performance off` in Web, Telegram, or Discord.
In Slack, use `/nullion performance on` or `/nullion performance off`.
The setting is off by default and saved for the current conversation.

When enabled, Nullion adds a single italic line below final chat replies and
completed delegated work. Scheduled reports use the setting for the
conversation where the report is delivered.

_Performance · 12.4s · Total tokens 3,200 · Cached prompts 1 (1,024 cached input tokens)_

Time covers server-side processing until the reply is ready. Requests lasting
at least a minute display minutes and seconds. Total tokens include
provider-reported input and output tokens, counting cached input once.
Cached prompts counts model calls that reused cached input. If the provider
omits usage, the footer marks the affected measurement as unavailable or
shows the known minimum.

## Terminal commands

```text
nullion --dashboard
nullion --status
nullion --logs
nullion --errors
nullion --config
nullion --restart
nullion --stop
nullion update
nullion update --hash
nullion uninstall --dry-run
nullion-cli --one-shot "Summarize this project"
nullion-cli skill-pack list
nullion-auth --reauth codex
nullion-recovery status
```

Run `<command> --help` for flags in the installed build. `nullion update` selects
the latest release; `--hash` selects repository head. An update bypass such as
`--ignore-checks` skips protection and should be a deliberate recovery choice.
An update first waits up to ten minutes for running scheduled tasks. If they take
longer, nothing is changed. After the update, Nullion restarts by itself and
says in chat when it is back and on which version. If the new version doesn't
start, the old one comes back.
`nullion --stop` stops services; chat `/stop` stops session work.

### Approvals in the terminal

When a request in `nullion-cli` needs permission, the terminal shows its details
and numbered choices. Type a number and press Enter to choose. The choices depend
on the request, for example `Allow once`, `Always allow`, and `Deny`.
`Always allow` also applies in web and messaging chats.

Pressing Enter alone or typing anything that is not listed asks again. Ctrl-C
leaves without deciding, and the action does not run. The command line asks only
about its own requests. Approve requests from other chats where they started.

Approvals need an interactive terminal. When a script runs
`nullion-cli --one-shot` and the request needs permission, the action does not
run. The command prints a message to stderr and exits with code 1. It also exits
with code 1 if you leave without deciding.

See [Support](support.md) for recovery and [Configuration](configuration.md) for
provider, adapter, browser, and local-data settings.

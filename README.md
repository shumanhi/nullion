<div align="center">
  <img src="src/nullion/assets/nullion-assistant-avatar.svg" width="88" alt="Nullion assistant">
  <h1>Nulliøn</h1>
  <p><strong>A browser agent that runs on your computer.</strong></p>
  <p>Give Nullion a task in chat. It can visit sites, compare what it finds, make a file, and check back later.</p>
  <p>
    <a href="#get-started"><strong>Get started</strong></a> ·
    <a href="https://www.nullion.ai/#demo">Watch the demo</a> ·
    <a href="docs/README.md">Read the docs</a> ·
    <a href="https://github.com/shumanhi/nullion/releases">Latest release</a>
  </p>
  <p>Open source · Runs on your computer · Bring your own model · macOS, Windows &amp; Linux</p>
</div>

Ask from the local Web console, Telegram, Slack, or Discord. Nullion uses
the browser and model you choose on the computer where you installed it.
You can follow its work in chat, review a proposed action, and open the
report when it's ready.

## What would you hand off?

| Try asking | What Nullion can do |
| --- | --- |
| “Find a quiet restaurant near the theater with a table for two after 7. Show me the times before booking.” | Open reservation pages, check the date and party size, and bring back available times with booking links. |
| “Compare these three printers. Which one prints on both sides automatically? Send me a PDF.” | Read product pages and manuals, compare the specifications, and attach a report with sources. |
| “What's in my shopping cart? Just give me the quantities and prices.” | Read the cart in your signed-in browser profile without placing an order. |
| “Watch this ticket page for two hours and tell me if a seat opens up.” | Run a temporary, read-only check and notify you when the condition is met. |
| “Every weekday at 8, check my inbox for upcoming deadlines and flag anything missing from my calendar.” | Run a recurring job using the accounts you enable and deliver a briefing to the chat you choose. |

**Sign in on the site itself.** Open the [configured browser profile](src/nullion/plugins/browser_plugin/README.md),
sign in yourself, and complete any two-step verification there. Nullion can
reuse that session on sites you allow. You don't have to put a password or a
login code in chat. A site may ask you to sign in again or limit automation.

A signed-in page can contain private information. Relevant page content may
go to your selected model provider. Limit site access to the accounts you
want Nullion to use. Keep the host awake and connected for scheduled work.

<!-- This is the real Web UI with explicitly labeled example data, not a live customer workspace. -->
![Nullion Web console with an example comparison and a downloadable file](docs/assets/nullion-readme-example.png)

*The actual Web console with sample data. [Watch the product demo](https://www.nullion.ai/#demo).*

## Why Nullion?

**Your assistant, wherever you chat.** Start in the Web console or connect
Telegram, Slack, or Discord. Conversation context, tools, approvals, and results
use the same shared assistant underneath.

**Work you can see.** Follow planned tasks and current activity, review requests
for permission, and receive a clear final result. Planner cards and detailed
activity have separate controls, so you can choose how much to see.

**Useful beyond the current message.** Set reminders and recurring jobs, or
watch a condition for a limited time. Keep your hosting machine running and
connected for background work and notifications.

**A setup you control.** Choose your model provider, enabled tools, file roots,
browser, and connected accounts. Repeated workflows can become reusable skills
through reviewable proposals.

## Get started

### 1. Install

**macOS or Linux** — open Terminal:

```bash
curl -fsSL "https://raw.githubusercontent.com/shumanhi/nullion/main/install.sh?$(date +%s)" | bash
```

**Windows** — open PowerShell:

```powershell
irm https://raw.githubusercontent.com/shumanhi/nullion/main/install.ps1 | iex
```

You can inspect the [macOS/Linux installer](install.sh) or
[Windows installer](install.ps1) before running it. Already cloned the repo?
Run `bash install.sh` on macOS or Linux.

The installer supports Python **3.11–3.13** and attempts to install a compatible
version when needed. It prepares the browser worker and guides you through
configuration. Initial downloads and optional capabilities can take several
minutes. If a dependency cannot be installed automatically, follow the setup
instructions and rerun the installer.

### 2. Connect your model and tools

Open the console at **[localhost:8742](http://localhost:8742)**, or run:

```bash
nullion --dashboard
```

Choose your provider and model in **Settings → Model**. Enable the browser and
file capabilities you want to use; connect chat apps or accounts when you need
them. The local Web console works without a Telegram account.

See [Configuration](docs/configuration.md), [Plugins and account connections](docs/plugins.md),
and [Chat setup](docs/configuration.md#chat-adapters).

### 3. Give it a first task

With browser access enabled, try:

> Open https://example.com in the browser and summarize what the page says.

Then try a file task:

> Create a weekend-trip packing checklist and attach it as a PDF.

If a capability needs an optional package or additional setup, complete its
reviewable setup request first. Start with a small task and narrowly scoped
permissions, then add the tools you want to trust.

## Local first, with clear boundaries

- **Choose what it can reach.** Enable the tools you need, then limit their
  file locations, accounts and network destinations. Member workspaces keep
  separate context and connections.
- **Review sensitive actions.** Start with strict approvals. Check the proposed
  action before you allow it, and revoke saved grants when you no longer need them.
- **Protect the computer that runs it.** Nullion encrypts chat text, titles and
  artifact metadata in `chat_history.db` and protects saved provider credentials.
  By default, keys are local files. You can use the operating system's key store.
  The runtime database (`runtime.db`), generated files, logs, backups and browser
  profile can still contain private information. Protect the whole instance directory.
- **Choose your providers.** Nullion is open source under Apache 2.0.
  Your model, search and other connected services may charge for use.

Read [Security and data handling](SECURITY.md) and the
[configuration guide](docs/CONFIGURATION.md) before connecting accounts.

## Make it yours

| Explore | Start here |
| --- | --- |
| Browser research and visible browser setup | [Browser guide](src/nullion/plugins/browser_plugin/README.md) |
| Reminders, recurring jobs, and temporary watches | [Live tracking and scheduled work](docs/live-tracking.md) |
| Search, files, media, and account connections | [Plugin catalog](docs/plugins.md) |
| Reusable instructions and optional skill packs | [Skill packs](docs/skill-packs.md) |
| Models, chat apps, storage, and settings | [Configuration](docs/configuration.md) |
| Everyday chat and terminal commands | [Command reference](docs/commands.md) |

Email and calendar integrations are **preview features** with provider-specific
setup. Connecting Telegram, Slack, or Discord as a chat interface does not
itself grant account-level messaging access.

## Updates and help

See [release highlights](docs/releases/v0.12.1.md) for more reliable research,
scheduled reports, and chat delivery in v0.12.1.

Update an installed copy to the latest release:

```bash
nullion update
```

Useful commands when you need a closer look:

```bash
nullion --status
nullion --logs
nullion --restart
```

[Find setup and troubleshooting help](docs/support.md) or
[report a bug](https://github.com/shumanhi/nullion/issues).
Include your OS, version, and reproduction steps; keep credentials and private
data out of public reports.

<details>
<summary>Uninstall or recover an installation</summary>

```bash
nullion uninstall --dry-run
nullion uninstall --keep-data
```

Remove the install and its data with `nullion uninstall`. Use `--dry-run` to
preview removal or `--keep-data` to retain local data.

If the main app cannot start, `nullion-recovery status` provides a separate
recovery entry point. For a broken Windows update, see
[Windows installation repair](docs/support.md#updates-and-rollback).

</details>

## Build with us

Nullion is open source. Contributions to browser reliability, integrations,
accessibility, documentation, and everyday workflows are welcome.

The runtime uses LangGraph, LangChain-compatible adapters, and Deep Agents.
Client adapters share one execution pipeline and presentation contract.
See [Architecture](docs/architecture.md) for how it fits together and
[Contributing](docs/e2e-testing.md) to work on the project.

Licensed under [Apache 2.0](LICENSE). Please report vulnerabilities privately
through [GitHub Security Advisories](https://github.com/shumanhi/nullion/security/advisories/new),
following the [security policy](SECURITY.md).

# Security Policy

Nullion is local-first software, but it can be connected to model providers,
chat adapters, browser automation, files, terminals, plugins, and third-party
accounts. Please treat your configuration and connected credentials with the
same care you would give any operator tool.

## Supported Versions

Security updates are handled on the latest public release line.

| Version | Supported |
| --- | --- |
| Latest public release | Yes |
| Older releases and unreleased source | No separate maintenance guarantee |

## Reporting a Vulnerability

Please report security issues privately by opening a private security advisory
on GitHub:

https://github.com/shumanhi/nullion/security/advisories/new

If GitHub advisories are not available yet, open a minimal public issue asking
for a private contact path. Do not include exploit details, API keys, bot
tokens, OAuth tokens, private URLs, logs with secrets, or private file paths in
public issues.

Helpful reports include:

- A short description of the issue and the affected feature.
- The operating system and Nullion version.
- Steps to reproduce using redacted example data.
- Expected behavior and actual behavior.
- Any relevant logs with secrets removed.

## Operator Responsibility

Nullion is provided as-is under the Apache License 2.0. You are responsible for
choosing which tools, plugins, model providers, chat adapters, file roots,
browser permissions, API keys, schedules, and approval modes you enable.

Before running Nullion against sensitive workspaces or connected accounts:

- Review enabled plugins and tool permissions.
- Set Approval strictness in Settings > Security to Strict until you trust the workflow. Nullion
  then also asks before it changes a file that already exists, and "Always allow" on a command
  covers only that exact command.
- Add only people you trust as members. They share the browser profile, including
  the accounts signed in there.
- Follow along when a browser task involves money or a binding booking. Nullion asks
  before the last step, but it can't recognize that step on every website.
- Connect a phone only from its home screen app, never in the browser that Nullion uses.
  Send the link for a member only to that person: whoever opens it first is connected as
  them. Remove a lost phone in Settings > Connections > Phone. The server of the phone app
  can't read messages. But someone who took it over could hand out a changed page, and
  then read your chats, write as you and allow what Nullion asks you to approve.
- Ask about private matters in a private chat. Everyone in a Slack or Discord
  channel can read the answers there.
- Approve shell commands with care. Nullion doesn't hand them the keys and tokens of
  its settings, but a command can still read most of what your user account can read.
  See [Terminal commands](#terminal-commands).
- Scope file roots and external destinations narrowly.
- Redact secrets before sharing logs or screenshots.
- Rotate any token that may have been exposed.

## Terminal Commands

Only you answer Nullion's requests for permission. On macOS, the commands and file
tools of the AI model can't open Nullion's own pages, use the connection of its browser,
read its key and settings files, or change the files directly in its folder. A command that
needs one of these asks you first and can only be allowed once.

"Always allow" on a terminal request covers every later command within these limits. On Strict
it covers only the exact command on the card. That command can still do something else later if a
program or file that it uses changes.
The activity record keeps the program names, the time and the result of a command, not
its text. Of a connection it keeps the site, not the rest of the address. The approval
card and the chat can still hold the text. In a shared channel, everyone there can read a card and the
command or file it names.
These limits remain:

- A program that another app or a background job starts for a command has no such limit.
  The same goes for a file that a command changes and that another program runs later.
- On Linux and Windows the limits hold for the file tools and the browser, not for commands.
- Nullion's own program lies in subfolders of its folder, and so do its Python packages.
  A command can change them, and they run without limits after the next restart.
- If you keep Nullion's data key in the macOS Keychain (`NULLION_KEY_STORAGE=keychain`), a
  command can ask the Keychain for it. This isn't the default.
- With a folder of your own in `NULLION_HOME` or `NULLION_ENV_FILE`, a command can rename
  the folder above it and read the files there.
- They cover this copy of Nullion, not a second one on the same computer.

## Local Data Encryption

Nullion encrypts local chat-history text, titles, and artifact metadata before
writing them to `~/.nullion/chat_history.db`.

Chat-history and provider-credential encryption keys can use:

- `NULLION_KEY_STORAGE=local` (default): owner-only local key files, including
  `chat_history.key` and `credentials.key` in the instance home.
- `NULLION_KEY_STORAGE=system`: macOS Keychain, Windows Credential Manager,
  or Linux Secret Service.
- `NULLION_KEY_STORAGE=keychain`: the older macOS-specific alias.

New installations keep API keys, bot tokens and passwords in `.env.encrypted`,
protected by the key for provider credentials. Older installations keep the ones
in `.env` readable until you move them. See
[Data and encryption](docs/configuration.md#data-and-encryption).

Nullion creates a key only when none exists and nothing is encrypted yet. When a
key is missing or its storage is locked, Nullion changes no saved data. It waits,
tries again every 30 seconds and continues once you unlock the storage or put the
key back. A key that was read stays in memory until Nullion stops.
If a key is lost for good, `python -m nullion.secure_storage --replace-lost-key`
with `memory`, `credentials` or `chat_history` makes a new one. Stop Nullion first,
because a running one keeps saving with the old key. Data saved with the old key
stays unreadable.

Anyone who copies both an encrypted database and its local key can decrypt
that database. System key storage reduces that portability; keep access to its
original secret store when planning backup and restore. Never publish keys or
raw runtime checkpoints.

This is field-level encryption, not full-disk or full-directory encryption.
The runtime database `runtime.db` isn't encrypted as a whole and can hold readable
text from chats, emails and jobs. Runtime/audit records, live-tracker source arguments and conditions, browser
profiles, generated artifacts, configuration, logs and backups may contain
private data. Protect the instance directory and limit access to the Web UI.
Connected models and services receive the data required for authorized tool
work; local-first storage does not make external processing local.

Skill instructions and website text are untrusted inputs. Sanitization, length
limits, domain checks and approvals reduce specific risks; they do not prove
that prompt injection is impossible. Review enabled capabilities, destinations
and destructive actions independently.

## Public Issues

Public bug reports are welcome, but please keep them free of secrets and private
data. If a report needs sensitive details, use the private advisory path above.

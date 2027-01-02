<div align="center">
  <img src="docs/assets/readme-banner.svg" width="100%" alt="Nulliøn. Hand it off. Get on with your day. An AI assistant that runs on your own computer.">
  <h1>Nulliøn</h1>
  <p><strong>The AI assistant that does your online errands, from your own computer.</strong></p>
  <p>Ask in a chat. Nullion opens the websites, compares the options, fills in the form,<br>and comes back with an answer you can use. Meanwhile, ask it the next thing.</p>
  <p>📱 <strong>New: Nullion has an app for your phone.</strong> Free and secure. <a href="#nullion-in-your-pocket-beta">See the phone app</a> (Beta)</p>
  <p>
    <a href="#install-it-with-one-command"><strong>Install it</strong></a> ·
    <a href="#what-would-you-hand-off">See examples</a> ·
    <a href="https://www.nullion.ai/how-to/">How-to guides</a> ·
    <a href="docs/README.md">Read the docs</a>
  </p>
  <p>
    <a href="https://github.com/shumanhi/nullion/releases"><img src="https://img.shields.io/github/v/release/shumanhi/nullion?label=release&color=2f5fe8" alt="Latest release"></a>
    <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-2f5fe8" alt="Apache 2.0 license"></a>
    <img src="https://img.shields.io/badge/runs%20on-macOS%20%7C%20Windows%20%7C%20Linux-2f5fe8" alt="Runs on macOS, Windows and Linux">
  </p>
</div>

You know the evening. Fourteen tabs open to buy one dishwasher. A booking form
that wants your phone number again. A ticket page you refresh every ten minutes.

None of it is hard. It just takes your time. Hand it to Nullion.

## What would you hand off?

| Instead of | Say this | And get |
| --- | --- | --- |
| Fourteen tabs and a spreadsheet | “Find a quiet dishwasher that fits a 60 cm gap, under $700. Send me a PDF.” | A short list with prices, links and one clear pick, plus the file |
| Filling in the same form again | “Book me a haircut on Thursday after 5.” | The form filled in, and a question before the last click |
| Refreshing a sold-out page | “Watch this ticket page until 6 and tell me if two seats open up.” | A message when it happens, and quiet until then |
| Losing track of a date | “Remind me on Friday at 9 to call the plumber.” | A reminder in the chat you use |
| Starting Monday in your inbox | “Every weekday at 8, tell me which emails need an answer today.” | A morning briefing, once you've connected your email (preview) |

## Nullion in your pocket (Beta)

Nullion now has an app for your phone. Nullion keeps working on your computer at home,
and you can be anywhere.

- **Chat from wherever you are.** Hand off the next errand from the train, and answer
  when Nullion needs a yes.
- **Show it what you see.** Send a photo, a file or your location with your question.
- **Get a tap on the shoulder.** An alert tells you when Nullion has found something or
  has a question, even when the app is closed.
- **Open what it made.** Finished reports and files open right on your phone.
- **Just say it.** Tap the microphone and send a voice message.
- **It's free.** The app costs nothing, and there's no paid version. It runs with your own
  free Cloudflare account.
- **It's secure.** Your chats are encrypted between your phone and your computer.
  Cloudflare's service connects the two and can't read them. Lost your phone? Just remove
  it on your computer. [More about security](SECURITY.md)

<p align="center">
  <img src="docs/assets/readme-phone-light.png" width="560" alt="The Nullion phone app: a chat with ideas for Saturday, and the finished plan opened on the phone">
</p>

### Scan a code, and you're connected

There's nothing to install from a store.

1. **Show the code** on your computer, under **Settings → Connections → Phone**.
2. **Scan it** with your phone's camera.
3. **Add Nullion to your home screen** and open it. It connects by itself.

<p align="center">
  <img src="docs/assets/readme-phone-connect-light.png" width="100%" alt="The Phone page in Nullion's settings with a code to scan, and the steps on an iPhone after scanning it">
</p>

Before the first phone, you connect your free Cloudflare account on the same page. You do
that once: Nullion links to the right pages, and you paste one key. The service provided by
Cloudflare also delivers the app page. Your computer has to be on, and alerts on an iPhone
need iOS 16.4 or newer.

**[Set it up on your phone](https://www.nullion.ai/how-to/#phone-app)**

## New in v0.14

- **A new look.** The web app is blue, in light and dark, and fits a phone.
- **Quicker to start.** Searches can begin while Nullion is still planning, and many longer
  answers appear while they're written. [How quick is it?](#quick-where-it-counts)
- **Your own skills.** Write down how you like things done, and Nullion uses it when it fits.
- **Updates that finish by themselves.** `/update` waits for running jobs, restarts
  Nullion and tells you when it's back.
- **Fuller answers.** Nullion reads whole tables, timetables and PDF pages, and each
  item in a list keeps its own link.
- **Change your mind midway.** Stop an answer while it's being written, or correct a
  request while it's running.
- **More kinds of files.** Send a Word, PowerPoint or Excel file and ask about it.
- **Pictures without an API key.** Create images with your ChatGPT sign-in.
- **Quieter jobs.** Scheduled jobs send what they found even when they reach a limit,
  and Doctor writes only when there is something to know or decide.

With v0.14.1, a live tracker can also buy for you within limits you set, and answers about
events, emails and files are more reliable. Buying is new, so start with something small.

With v0.14.2, Nullion has its own [phone app](#nullion-in-your-pocket-beta), and reports and alerts
reach every app you use.

With v0.14.3, you can reply to one message, and links lead to the item itself more often.

Everything else is in the release notes for [v0.14.0](docs/releases/v0.14.0.md),
[v0.14.1](docs/releases/v0.14.1.md), [v0.14.2](docs/releases/v0.14.2.md), [v0.14.3](docs/releases/v0.14.3.md),
[v0.14.4](docs/releases/v0.14.4.md), [v0.14.5](docs/releases/v0.14.5.md) and [v0.14.6](docs/releases/v0.14.6.md).

## Watch it work, in a browser you share

Nullion doesn't click around on a server somewhere. With the recommended setup, it
uses a real Brave or Chrome window on your own computer. You can watch the pages
open and the forms fill in.

It's your window too. Sign in to a website there once, and Nullion can keep using
that sign-in until the site asks again. Want to do a step yourself? Do it right there
in the same window.

- **Your everyday browser stays separate.** The shared window has its own profile, so
  your usual tabs, history and saved passwords aren't in it.
- **What the AI sees:** the AI you chose gets your question and what it needs from the
  pages. With a local model, that part stays on your computer too.
- **Don't want to watch?** Choose the invisible browser during setup.

## See it work

*This is the real app. The people, shops, products and prices are made up.*

### Ask once. Get an answer you can use.

Nullion reads the pages for you and starts with the result. You get links to the
sources and a note on anything it couldn't confirm. Need a file? Ask for a PDF or a
spreadsheet and it arrives in the chat.

<img src="docs/assets/readme-chat-light.png" width="100%" alt="The Nullion app: a chat that compares three dishwashers, recommends one and attaches a PDF">

### Don't wait. Ask the next thing.

Send several requests in the same chat. Nullion works on them at the same time, and a
quick one doesn't wait for a long one.

<img src="docs/assets/readme-several-light.png" width="100%" alt="One chat with three requests: the reminder is already set while Nullion still compares dishwashers and looks up museum hours">

- **Changed your mind?** Just say so. A correction goes to the request it's about.
- **Works where you chat:** in the app, Telegram, Slack and Discord.
- **One thing takes turns:** clicking and typing on websites is done one task at a time.
  Reading pages goes on beside it.

### It does the typing. You make the call.

Nullion can fill in a booking or an order on a website. Before the step that
buys, books, pays, cancels or sends, it shows you the details and asks. Reply
with `1` to go ahead or `2` to stop.

<img src="docs/assets/readme-booking-light.png" width="100%" alt="A chat in which Nullion has filled in a haircut booking and asks before the last step">

The check has [limits](src/nullion/plugins/browser_plugin/README.md#before-the-last-step-on-a-website),
so follow along when money or a binding booking is involved.

### It keeps watch while you do something else.

Ask for a one-time reminder, a job that runs every morning, or a check that
repeats until a time you choose. Nullion writes to you when there is something
to know.

<img src="docs/assets/readme-trackers-light.png" width="100%" alt="The Trackers page: one watches for two seats together, one has found a table">

### Teach it once.

Write down how you like something done, in your own words. Nullion uses it when it
fits, and you can change it or switch it off at any time.

<img src="docs/assets/readme-skills-light.png" width="100%" alt="The Skills page with a meal plan, a packing list and a complaint letter written by the user">

### See what it remembers.

What Nullion remembers about you is on one page. Correct it, or delete it.

<img src="docs/assets/readme-memory-light.png" width="100%" alt="The Memory page with preferences and facts that can be changed or deleted">

## Quick where it counts

- **Simple replies typically take about 2 seconds.** That's the whole answer, not the first word.
- **Longer answers don't keep you waiting.** Many appear paragraph by paragraph while they're written.
- **Searches get a head start.** They can begin while Nullion is still planning, and you
  see which websites it's reading.

<sub>Middle value of 48 replies without web pages or files, December 2026, Nullion v0.13, on one
Mac with GPT-6.2 Sol. Your speed depends on the AI you choose and your connection. Research on
many websites takes longer.</sub>

## Why people keep it around

- **It's where you already chat.** Use the app in your browser or on your phone, or
  connect Telegram, Slack or Discord.
- **Your passwords stay out of the chat.** You sign in on the website yourself, in
  the window you share.
- **It remembers what you tell it.** Say once that you don't eat meat or prefer
  the aisle seat. You can read, correct and delete everything it remembers.
- **You choose the AI behind it.** Sign in with your ChatGPT account, use a key
  from OpenAI, Anthropic, Google and others, or run a local model with Ollama.
- **It doesn't run off on its own.** Long searches go on only while they still find
  something, and only up to a limit. Then you see what was found.
- **It's yours, and it costs nothing.** Nullion is open source under the
  [Apache License 2.0](LICENSE). There's no paid version, no trial and no Nullion account.
  The AI account you connect may have its own costs.

## Install it with one command

**macOS or Linux:** open Terminal and paste:

```bash
curl -fsSL "https://raw.githubusercontent.com/shumanhi/nullion/main/install.sh?$(date +%s)" | bash
```

**Windows:** open PowerShell and paste:

```powershell
irm https://raw.githubusercontent.com/shumanhi/nullion/main/install.ps1 | iex
```

Setup installs Nullion, asks which AI and which browser to use, and opens Nullion.
You set up the rest there with a few clicks, whenever you like. The first download
can take several minutes.

**Then try this** in Nullion, which you also find at [localhost:8742](http://localhost:8742):

> Open https://example.com in the browser and summarize what the page says.

And then something with a file:

> Create a packing list for a weekend trip and attach it as a PDF.

Start small. Turn on more tools and accounts as you come to trust it.

<details>
<summary>What the installer needs, and how to check it first</summary>

You can read the [macOS and Linux installer](install.sh) or the
[Windows installer](install.ps1) before you run it. If you've already cloned the
repository, run `bash install.sh` on macOS or Linux.

Nullion runs on Python **3.11–3.13**. The installer tries to add a suitable
version if you don't have one, and it prepares the browser. If something can't be
installed automatically, follow the instructions it shows and run it again.

You can also open the app with:

```bash
nullion --dashboard
```

Some features need an extra package. Nullion shows you what it wants to install
and asks first. See [Configuration](docs/configuration.md),
[Plugins and account connections](docs/plugins.md) and
[Chat setup](docs/configuration.md#chat-adapters).

</details>

## Your computer, your rules

- **Your data stays with you, with one exception.** Chats, memory and settings are
  stored on your computer. What Nullion needs for a task, including text from
  pages you're signed in to, goes to the AI provider you chose. Search and other
  services you connect receive what they need too.
- **You decide what it can reach.** Turn on only the tools you want and limit the
  folders, websites and accounts. You can take a permission back at any time.
- **Everyone gets their own space.** Add family or teammates with their own memory
  and permissions. They share one browser, so they can also reach accounts that
  are signed in there.
- **Protect the computer itself.** Nullion encrypts its chat history file and saved
  provider keys. Its database holds readable text from chats and emails. Reports, logs
  and the browser profile can be private too, so turn on your computer's disk encryption.

Read [Security and data handling](SECURITY.md) before you connect accounts.

**Good to know:** Nullion works while your computer is on and connected. Some
websites limit automated visits or ask you to sign in again. Email and calendar
are preview features and need some setup.

## Something broke? Please tell me

Nullion opens a lot of different websites, and I can't try them all. If something
goes wrong, looks odd or just annoys you, I want to know. I read the reports myself
and get to them as soon as I can. Small things count too, and you don't have to be
technical.

**[Report a bug](https://github.com/shumanhi/nullion/issues/new?body=%2A%2AWhat%20I%20asked%20or%20did%2A%2A%0A%0A%0A%2A%2AWhat%20happened%2A%2A%0A%0A%0A%2A%2AWhat%20I%20expected%2A%2A%0A%0A%0A%2A%2AMy%20setup%2A%2A%0A-%20Nullion%20version%20%28type%20%2Fversion%20in%20the%20chat%29%3A%0A-%20macOS%2C%20Windows%20or%20Linux%3A%0A-%20Where%20I%20was%20chatting%20%28app%2C%20Telegram%2C%20Slack%2C%20Discord%29%3A%0A%0A%3C%21--%20This%20page%20is%20public.%20Please%20leave%20out%20keys%2C%20passwords%20and%20anything%20private.%20--%3E%0A)**

The form has a few questions to fill in. What helps most is what you asked, what
happened and what you expected. A screenshot is great. You need a free GitHub account.

Reports are public, so please leave out passwords, keys, emails and anything else
that's private. Found a security problem? Please don't post it there. The
[security policy](SECURITY.md) explains how to report it privately.

## Find your way around

| I want to | Start here |
| --- | --- |
| Set up the browser and sign in to websites | [Browser guide](src/nullion/plugins/browser_plugin/README.md) |
| Use reminders, repeating jobs and temporary checks | [Live tracking and scheduled work](docs/live-tracking.md) |
| Connect search, files, email and other accounts | [Plugin catalog](docs/plugins.md) |
| Teach it how I like things done | [Skill packs](docs/skill-packs.md) |
| Change the model, chat apps or storage | [Configuration](docs/configuration.md) |
| Look up a command | [Command reference](docs/commands.md) |

## Updates and help

See the [release notes](docs/releases/v0.14.6.md) for what's new and what to
check after an update.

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

Stuck? See [setup and troubleshooting help](docs/support.md), or
[report a bug](#something-broke-please-tell-me).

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

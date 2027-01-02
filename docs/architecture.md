# Runtime architecture

## Read this first: one job per stage

Read this section before changing the pipeline. It lists who decides what. The
rest of this file explains the details. The matching rules for reviewers are in the
[ownership table](../AGENTS.md#mandatory-decision-ownership-for-every-workflow).

| Stage | Its one job | Main owner | It must not |
| --- | --- | --- | --- |
| 1. Planner | Say what the answer needs: outcomes, limits, preferences | The primary model's plan, normalized in `request_outcomes.py` | Turn a preference into a requirement |
| 1b. Plan reading | Correct or leave out one detail of a new plan that cannot be read, and note it in the log | `plan_repair.py` | Drop a goal or a search over one detail, guess a value with two meanings, or repair an action, a file or a saved job |
| 2. Tool selection | Choose the permitted tools for that plan | `turn_context_policy.py` | Add requirements or answer the request |
| 3. Execution | Run the chosen calls and record receipts | `agent_turn/execution.py` | Judge whether the answer is complete |
| 4. Capture | Keep observed values with their IDs and sources | `retained_work_context.py`, `source_context_projection.py`, `research_evidence_nodes.py` | Guess a missing value or join records by title |
| 5. Review | Match evidence to claims, and name what is still missing | `page_answer.py`, `item_values.py`, `research_item_review.py`, `agent_turn/completion.py` | Look anything up |
| 6. Recovery | Send only the missing work back, within the budget | `agent_turn/discovery.py` for research, `agent_turn/recovery.py` for other work | Repeat finished work or start a second search path |
| 7. Writer | Write one answer from the reviewed evidence | `agent_turn/writer.py`, `page_answer.py` for lists and plain questions, `llama_research_writer.py` for the turns named below | Call a model, run a tool or reopen research |
| 8. Presentation | Format and deliver that answer the same way in every client | `research_presentation.py`, `response_sanitizer.py`, `messaging_adapters.py` | Read sources, start lookups or decide what is complete |

`public_reading.py` answers two questions about a plan. `reads_public_pages` is enough to
search and open pages. Only `only_reads_public_pages` lets research end the turn, choose its
tools or treat all evidence as public. New code uses these instead of comparing capabilities.

`agent_turn/provider.py` makes the model calls. The writer only prepares the input
and reads the reply.

**Rules that are easy to break**

- **One owner per decision.** If two places decide the same thing, delete one.
  Later stages use the earlier result.
- **One search path.** Only discovery starts lookups, in the normal search step. A
  helper that finds, judges and attaches its own links is a second path.
- **No reading while the answer is written**, with one exception. The lookups finish
  or stop first. Only the extra link per item, described below, may finish beside the
  writer. It can fill an empty link and nothing else. It never changes which items
  are listed, a fact or the wording, and it never becomes evidence.
- **One round per request.** The chat starts the step loop once. What is missing is asked for
  inside the loop. Nothing after it may run the request again, also not for a missing file or a
  tool call that the model wrote as text (`_consume_model_reply` asks for that once).
- **IDs become links before formatting.** Citation resolution turns source IDs into
  `(kind, url, unopened)` records. The formatter sees only those records. An ID
  without a public link takes its brackets and commas with it.
- **A link's opened state is decided once**, by `_publication_source_urls`.

**Browser tasks**

- `_browser_invocation` in `agent_turn/execution.py` settles the route once, before
  the tool runs. The model proposes a mode and a step count. More than one step on an
  address that the user or a completed read supplied means the browser worker. A page
  the user is resuming keeps its own tab and controls.
- `browser_task_read_preflight` in `browser_reads.py` owns the page read before the
  worker. It is skipped if this request already read that page, or if a requested
  screenshot goes straight to capture. It never starts the worker or picks the route.
- The worker starts in the same call, after that read completes, if several steps were
  planned. A failed read, a question waiting for the user or a cancellation returns
  first. A supplied page that opens without readable text is the one exception: the
  worker still opens it. Without a plan for several steps, the page read is returned and the model
  decides what comes next.
- When the writer asks for the use of the one website, or its named page could not be opened,
  `_operate_named_site` in `discovery.py` sends the scope and the worker's task as one planned
  read. `_settle_planned_reads` ends it like any other, so everything goes to the writer, also after
  a failed visit. No model plans it again. `_worker_start` takes only an address that the browser
  tool accepts as observed: an opened page of that site that is no PDF, its own address, or the
  shortest link to it. `acting_address` in `press_guard.py` rules out addresses that do something
  when they open, such as signing out. `_why_one_site_is_left` names
  the site and the reason. Without an address, or when several sites are named, the model chooses the start.
  A list also gets one visit and is then written, because `read_again` counts it as the second round.
  After a failed visit the writer can still open a linked page. It can't search again or try another
  site (`_next_site_step`), and the answer names what is open.
- `browser_use_adapter.py` follows the settled route. It never reads the step count or
  changes the mode to pick another. It still refuses addresses nobody supplied and
  pages outside the supplied sources, which is an access check. It links a detail to a
  result only when the report or the captured lines show it.
- `adaptive_browser.py` carries out the steps and reports what the page shows. It never
  books, signs in or decides whether the whole request is complete. `_Visit` holds what one task
  knows about its page, with one method for each kind of decision and for each reason to go on after
  a report. `browser_tabs.py` holds the task's tabs, their rules and
  whether something may have been sent from them.
- `page_answer.py` tells the writer what it can ask for before it writes. A shown link comes before
  using the website, also when it leads to the answer through one more page. The website is for what
  stands behind a form. That sentence is only there while links can still be asked for.

**Known exceptions, to be removed**

- `request_outcomes.py` normalizes the plan, and also reviews evidence and formats
  citations. The citation formatting belongs in `research_presentation.py`.
- `_days_stated_once` in `research_presentation.py` decides that two fields state the
  same date. That is a review decision. It is still needed when a plan asks for a date
  both as its period and as a plain field, so move it, do not just delete it.
- `agent_turn/receipts.py` calls the model to rewrite an answer that contains raw tool
  output, and `agent_turn/images.py` repeats a failed image step itself.

**Extra links per item**

- The plan names the site and the kind of page, both from the user's own request or saved
  preference. No kind of item, page or site is written into the code. A plan without such
  a link starts no work.
- `agent_turn/link_lookup.py` chooses the searches and pages, and
  `read_pages_beside_writer` in `agent_turn/execution.py` reads them. All items share one
  batch of searches and one of pages. They start when the answer form is all the model can
  use, in any phase, so they never delay the pages the answer needs. If the model answers
  while it could still read, they start when its answer is reviewed. All drafts of one answer
  share `LookupRecord`: nothing is searched or opened twice, and optional links hold the answer
  back for at most `LATE_SECONDS` in all. An item whose lookup did not finish stays with the
  normal search. The wait after the answer is written has one short limit.
- The writer's `item_links` decides whether a lookup may start. An answer that also used an
  account never sends its details to a search page.
- `link_matches` in `research_item_review.py` decides whether a page belongs to an item.
  The page must be on the named site. Its title must be the item's name with the planned
  word, and repeat a detail or the year.
- A link on no particular site stays with the normal search, which reads the page before
  using it. A title and a few common words cannot tell two items with one name apart. With a
  search tool, the normal search also looks for a link if no lookup ran beside the writer.
- An item without a match says so.
- `agent_turn/own_page_lookup.py` runs in its place for a plan without such a link, only after a search engine asked for a
  check instead of opening its results. Up to three names that no opened page carries are searched on the next engine,
  each with the kind of thing asked for. An entry known only from a results page gets the opened page that carries its
  name and shows one of its details. Without one it has no link. It holds the answer back for three seconds at most.

**Dates, links and complete answers**

- For a list of items, the writer gives a date as an ISO value beside its quote. `_PageDays` in
  `page_answer.py` confirms it only if the page shows that day: in the quote, in the quote's row,
  in the nearest date above it or just below it, or as the page's own date. The date below does not count where the days of a
  programme head their times (`under_day_heading`). If the quote itself
  gives another day, that decides. A day without a year means the nearest one, unless the page's title or
  address names other years. A weekday or a word such as "today" counts only within six days
  of the day the page was read, and a day number beside it has to agree. A time counts only if
  the quoted row shows that hour.
  When the quote says more than the first start, such as the place, a closing time, further shows or
  "every 30 minutes", `_schedule_note` keeps the writer's words beside the confirmed day, for a period
  as for a single day. A start that the quote confirms is shown in both. A date that stands alone between the day and its time, such as a badge with the month above the day, starts no other item. A word such as tomorrow there has to mean the requested day, counted from when the page was read (`read_on`). On a list page the item's own link can also give the day in its
  address, such as /2026/12/26/, if the quote confirms the start time. Another item's date may stand between the quote and its heading.
  When the writer gives a first and a last day around the requested one, `runs` decides. The quote
  has to show the last day, alone or with a dash after the first. "Open daily" proves no day. A page that
  treats the requested day apart right beside it (`notice_nearby`), or was written for an earlier year, leaves it open.
  Usual opening hours prove no holiday. The planner names the holiday (`special_day` in `date_window`), and `usual_hours`
  leaves a detail open unless the quote names the holiday or its date, or lists free times for that day. "Christmas" also
  matches Christmas Eve, and "year's" both days around New Year. The planner must answer it for every window, with null
  for an ordinary day. A plan that still omits it is read, and then only the writer's rules apply. `_hours_shown_once` lets
  several details with the same open hours show them once, beside their own place, with the name of the holiday. A line with any
  other word, number or sign besides the item's own name stays, because it can be a closing notice.
  The page's own publication or creation date confirms no event, even if the quote is that date.
- The choices of a form prove nothing about opening hours or free places. For an opening-hours detail, `_menu_times` drops a fact
  whose time the page writes only in a long, even run of times. If the quoted hours name their weekdays and leave the requested day out,
  `hours_of_other_days` shows those hours instead of the writer's claim, and the item is no confirmed pick.
- The planner names the answer's language once (`answer_language` of an outcome): that of the person's message, or the one that they or their saved settings ask for. It covers page answers only.
  `language_rule` in `page_answer.py` hands that name to the writer, which never works it out from the pages. An answer in English gets no label translations.
- A quote may leave out one entry of a list in the same line, if the next entry has the same form.
  `shortened_lists` accepts nothing else that is missing without dots, and only the kept entry counts.
- `research_page_dates.py` reads the dates that a page declares in its structured data: the
  start of its one event, or its own publication date.
- A followed link often adds a query, such as `?aff=search`, that the event's own address
  leaves out. `followed_page_event` in `page_metadata.py` then finds the one named event at
  the address without the query. The query can also pick another item, so the capture keeps
  it as `followed_event`, apart from `structured_metadata`. `_available_observation` issues
  no reference to it, and only `PageClock` reads it. It counts for an item of that name,
  unless the page's title or address shows only other years.
- Everything else stays unconfirmed. Never add word lists or rules for one kind of page. Save
  more structured dates instead.
- `article_publication_date` in `page_metadata.py` reads an opened article's own date, also
  from blocks over the markup limit. The entity must name the opened page and no other, and
  all values must agree. The capture keeps it as `article_published_at`, apart from
  `structured_metadata`, which also holds other entities' dates. It is not page content,
  `_available_observation` issues no reference to it, and `published_day` uses it only for a
  publication field of that article. Near midnight the declared day and the reader's day can
  differ, and then a displayed day stays unconfirmed. An age such as "2 hours ago" is
  compared as an instant and gives the reader's day, except for a midnight stamp.
- Opening hours are shown as the page writes them, with their quote. If the page writes one of the
  asked days, or a run of days around it, right beside those hours but not in the quote, the hours
  stay unconfirmed, because that is how closures are shown. No rule in code reads the word for it.
- A plan can describe a visit today as a schedule, an overlap or only a period. For an `event` of
  `schedule`, `dated` reads the same kinds of proof in each: the written day, a day inside a run such as
  "December 26-30" (`in_a_run`), and a weekly schedule under a quoted heading. `_shown_days` reads each
  day of a list such as "December 5, 11 & 27". Hours above such a list hold for each of its days
  (`_stands_over_the_days`), if only the quote and other dates stand between them and no time follows below.
  Limit: code knows no words for closing. A closure that the writer quotes as an opening is not noticed, and
  a list of closed days outside the quote does not block the hours, but a closed run does.
- `is_results_page` in `search_coverage.py` is the one rule for whether an address is a search engine's results page, for planning,
  reading, the answer and files. `web_search_term` gives its words, `configured_search_term` those of the engines Nullion asks itself.
  A store, map or library that searches itself is a source like any other. Whether its page only lists an item shows on the page (`_lists`),
  never by words in its address.
  Limits: an engine that is not configured is only known by the paths that the usual and the configured engines use, so Bing News, Google Scholar, Baidu,
  Naver or lite.duckduckgo.com count as ordinary pages. If the model opens one, its results are ordinary links and no search leads.
  Their maps and redirects can also become an item's link.
- `_own_link` in `page_answer.py` decides which submitted link belongs to an item: its label,
  page title or address has to name the item. A search engine's results page is never an item's link, but a
  store's product page can carry the search words in its address. If the writer gives no link,
  the list's own page or that of another item with the same name, `_link_at_its_place` takes the one the item's
  price or rating stands with. It stays open if the page does not tell them apart or the link of another one can be
  missing. A page titled like the item is a list only if every place of the name links elsewhere (`_lists`). It never meets a wish for the item's own website. An advert, whose address carries that of the page's
  own link for the item, goes (`Page.named`). If not all links of a page fit, its entries stay before its menus, in the
  browser (`mostTelling`) and for the writer (`_most_telling`). After every
  decision about an item, `with_listed_provider_link` in `research_item_review.py` fills a
  preferred link that is still empty, for display only, with the link that capture recorded for
  the item's own entry, when it leads to a service named in the words that asked for that link.
  A preferred link with one planned site, such as a trailer, belongs to the link lookup instead.
  When the plan gives the site's own search address (`site_search`, checked by `_searches_site`),
  the lookup asks it beside the search engine, and the first page that fits wins.
- The reader is told that a listing's link was not opened only if no completed read in this
  request opened that page.
- The planner's `requested_details` ties each thing the user asked for to a field in the
  same call. `_requested_detail_fields` adds a required field for one that the plan left
  out, and only when its quote is in the request. It matches fields by ID or label.
- The planner's `requested_kind` names the kind of item the user asked for, such as films
  and not series. `_requested_kind_fields` keeps it only when its words are in the request.
  The writer answers `is_requested_kind` for each item with yes, no or unclear, and `_project_item` drops a no.
  An unclear one stays in the list, below those of the requested kind (`_items_in_order`), and so does one without an answer: `items_schema` is what the writer is asked,
  and `read_items_schema` is what `apply_research_answer` checks after `readable_items`. The list is never filled up with other things. This is Nullion's own check, so it is never reported as an open detail.
- The planner's `named_sources` lists two or more services or sites the user named.
  `sources_without_items` in `research_item_review.py` compares them with the shown items,
  and `render_research_items` names each one that no shown item came from. It speaks
  only when every shown item of that list states a named source as a whole value or is on its
  site. Any word of a source's name in any shown item keeps it silent about that source.
- `named_sources_of` in `evidence_alignment.py` alone decides which named source a page is
  from or about: by its address, else its title, else most rows of its list. Other page text
  never counts. It never removes a page or a fact.
  `_named_sources_in_turn` in `agent_turn/discovery.py` lets the named sources take turns in
  the next reads, the one with the fewest pages read first. The writer is told to look for
  picks from each named source.
- A link that the user's saved preferences ask for is one field, even when the planner also
  lists it in `saved_links`. `_saved_link_fields` moves the site and title word to the planned
  field. Both must be in the request or in the saved text. When the plan names no site and
  word, the link's own label can name the site. `link_target_on` recognises it by an address on a page that
  was read, or else in the results of one search. Without one, no further lookup starts.
- `link_lookup.py` looks for such a link for every item. Names are taken from the answer form while it is
  written (`WrittenNames`). A page needs a year or a detail to compare, such as the named service the item was found on
  (`named_sources_of`). A page whose title is just the item's name and the wanted word is linked with a mark. The site's own name proves
  nothing, and two items with one name need the year. Searches on the site itself run side by side,
  within one limit for the whole program (`_OWN_SEARCH_PLACES`). A heading in the site's own results counts without opening the page, when its
  whole title passes `link_matches`. A search engine's result is always opened.
- A `one_item` field is a single pick, such as the best one. `reviewed_selection` calls a
  list complete only when exactly one item has it. It never removes the other items. The
  newest submission owns the pick, so `_release_moved_picks` clears it from earlier items.
- `reviewed_gaps` counts the shown items that lack a requested detail, for every kind of list, and `render_research_items`
  says it in one line below them. The general judgment about an item, a `synthesis` as the plan's first field, is named only if no item has it. A compared item names its own open details instead (`with_open_details`).
  A list with fewer entries than the user asked for says so in one line (`fewer_than_asked`), whether the rest was not read, not found or not provable. The number has to come from the request: written there, as that many addresses, or as a list that holds names of the shown entries.
- `render_research_items` lays out every list, for all clients: a headline, then for each item
  its name, a lead sentence, its details as labelled bullets and its own links on a last line.
  A detail that begins with its label, or only repeats it, has the label once.
  A detail that the page does not settle stays in its row and says so. The lists of open details
  leave out only what the built rows name for every item. Merged passages keep all their labels
  and links. A source or a statement stands below the list only when all items share it. Clients turn this Markdown into their own
  form: Slack bullets in `slack_app.py`, plain text on a terminal in `cli.py`. Piped command
  line output stays Markdown.
- An item's rows keep the order of the plan, so an open detail is not moved below confirmed ones.
  What a page says about the requested kind (`requested_kind`) shows only if it says more than the kind itself, and has a label only while it is open.
- `format_readable_date` in `preferences.py` writes dates in answers: "Sat, Dec 26" within half a year, otherwise
  "Jun 4, 2019". A date format that the person chose stays, and answers in other languages keep numbers.
  `build_preferences_prompt` gives the model the same rule for the dates it writes itself, also in tables. Data keeps YYYY-MM-DD. A date
  that every item of a list gives alike stands above the list, once (`_shared_days`).
- One action on several objects names them in `objects`, `not_done` and `unchanged` of its receipt. `_format_action_receipt`
  writes a headline and the names. Internal codes stay in the tool output for the model.
- `present_cron_inventory` answers how many tasks there are and how many are on, then lists the names with their
  schedule. `schedule_for_list` leaves out the reader's own time zone and a schedule that has no words.
- The writer gives the headline, in `HEADLINE_FIELD`. It names the question and states no result.
  `answer_headline` in `agent_turn/state.py` leaves it out of a job's message, which has its own
  title. `usable_headline` refuses one with a web address or more than 90
  characters. A list without a usable headline gets the plain one from `RESEARCH_LABELS`. A written
  answer has one only if the writer gave it. The emoji in front follows the saved emoji setting.
- `update_text` in `update_notifications.py` holds the words of every message about an update, on every chat platform. The
  code that updates only names the step. `update_tips` there adds what the owner should know after the update. The tips
  are a list in `docs/releases/tips.json`, so a release needs a new text and no code. Members get the message without them.
  The last step of an update runs outside every service, so it sends the closing message itself: to the web chat, to
  Telegram, and with `send_owner_message` in `slack_app.py` and `discord_app.py` to the owner there.
- `finish_chat_reply` in `chat_text.py` gives every finished chat reply the emoji of its kind, also a short one
  without a headline. `run_platform_chat_request` calls it once for all clients, with the kind that `reply_kind`
  reads from the turn's receipts. Texts that a client sends itself, such as after an approval, call it where they
  are written. A reply that has an emoji already keeps it. Off adds none, Minimal marks only success, warnings and
  errors (titles of reports and jobs keep theirs), Standard also marks known kinds such as mail or a scheduled job, and Expressive marks every reply.
- `research_citation_catalog` offers the writer at most 16 opened pages. Pages the user named
  and pages already cited come first, and the newest others fill the rest.
- `_mark_unsourced_outcomes` records a citation that leads to no public source. The answer
  and its evidence stay, and `research_outcomes_supported` does not call it complete.

**When an answer stops improving**

- `_second_round` in `agent_turn/discovery.py` is the only place that decides this. A list is
  full when every requested item is found and no other required work is pending. A full list
  gets at most one more round: a second look at the captured text, one planned lookup and
  the rewrite. A search of that lookup names the item, the kind of thing that was asked for and
  the open detail (`_second_look`), because a name alone can mean something else. `second_round_step` records how far the round has got.
- That round lasts at most `SECOND_ROUND_SECONDS`, kept in `research_budget.py`. When it ends,
  the answer that was already checked is sent, with what isn't confirmed. A saved run keeps
  the time it has used. A visit to a website can take longer than that, so the time starts when it is back. Approving more
  research starts a new allowance. A read that is
  already running can finish after the limit, but what it found is not added.
- No round starts if every missing detail already has a partial answer from its page. The
  item's saved wording without a confirmed value shows that, not the diagnostic counts.
- A list that is still missing items isn't limited by this rule, only by the call limits.
- One exception is a list after a visit to a website (`_only_doubts_after_visit`). An item whose
  open conditions are only partly shown counts as found there. If enough items are shown and every open
  detail was read on an opened page and marked as partly shown, the answer goes out with those marks.
  A condition that is partly shown for every item gets one more opened page after the visit first. An
  item of another day doesn't count. A detail that no page gave, that is for other days or people
  (`other_scope`), or that only a list of search results showed, is still looked up. The rule covers every
  list of the question, also one that the visit was not about.
- `reusable_text_pages` in `browser_reads.py` knows a page by the address asked for and by the
  address it landed on, so a redirect doesn't open the page again. A direct read of that
  address, even a failed one, always wins.
- A money amount or a rating counts for an item only if the page shows it with that item.
  `Values` in `item_values.py` alone decides that, once per page, from where the names stand on it:
  links, and the names of all submitted items. In a table with one column per item the column decides. The full name goes before a shorter one, so a
  base model never lends its price to another version. On the item's own page the first price and the first
  rating under its name are its own. Currencies are compared too. A price worked out from two quoted ones,
  such as "$4 more", is allowed. So is a total, if the fact also names its parts and they are this item's. What happens in doubt is said below.
  A limit from the request, as in $447 of at most $600, is no price of the page. It passes
  only beside a price that the quote shows, never alone, so an asked price never comes back as a confirmed one.
- The items can be places that offer the same thing, such as stores, airlines or booking sites. Then the price stands
  beside the thing, not beside the place. The writer names that thing as the page writes it (`of` in `PageFact`), and `is_site_of`
  tells from the site's address or title whether the page is that place's own. The same `Values` rules then apply to the
  thing's name. The reader sees that name beside the first price, so a different model or a used one is never hidden.
- The main text of a page writes a table without its columns. If the table itself gives the thing another price in its own
  column, `denies` refuses the neighbor's price in the main text too. A quote can take a former price or a saving together
  with the price beside them, if the saving taken from the former price is just that price (`former`).
- In a list without links, words between an item's first price and a later one can be another item's name, so the later price
  stays in doubt. If the page marks the item's name as a heading, the next heading ends the item (`Page.headings`). Up to there,
  a line that only repeats a price from above names nothing new, and neither does one with a new price if the later price is
  what a saving leaves of a former one that stands there twice. A line with words and no price still leaves it in doubt.
- If a cited page doesn't show a price, the record of the answer says whether another page that was read shows it. It never holds
  the writer's words, because it outlives a deleted chat.
- `_ItemCheck.prove` in `page_answer.py` alone decides between three cases:
  - Proven: the fact is shown.
  - Unclear: the page gives it, but not whose it is, for example because a menu entry or the venue's link stands between
    the name and the price. It becomes a partial fact (`unclear`), so it is shown with the mark for unconfirmed facts and
    settles nothing. It never completes a list, meets a condition or triggers an alert.
  - Doubted: the quote is on the page, but the check can't settle that it is this item's, or a number differs
    (`doubt`). It is a partial fact too. The reader gets it with the mark. The page's own words stand beside it if they name another submitted
    item, whose value it can be (`_Proof.said`). A row of a website visit names the item it was seen with. If the fact holds a number or
    a time that these words don't, only the page's words are shown. A doubted fact never finds an item or makes it count as found.
    Its page did give something, so no other page is opened in its place.
    An item that a website visit reported under this name was found, so it stays in the list even if all its details are doubted.
- In plain text the writer sets the mark. A row of a website visit that nothing ties to an item has a page mark of its own, such as
  `P1-U1` (`_WorkerRows.doubts`). The runtime turns it into the source link and the words for an unconfirmed fact, once for each row.
  `explain_mark_once` is the one place that shortens this mark, for lists and plain text: in several places each gets a small sign and one line below says what it means.
  An outcome stays open if its proof names such a mark, or a page where a part of the quote stands only in such rows (`doubted_rows`). The rest of the visit reads without a doubt, so one open detail never takes back the finding.
  Only a fact without a place on an allowed page is refused (`NO_PLACE`). The item then names the detail as not confirmed (`refused`).
  A proven time isn't named when only a price beside it was refused.
- An item whose time isn't proven stays in the list with that detail named, also when the list is already full.
  A full list leaves out only a bare link without any fact, and an item whose own passage writes nothing but days
  outside the requested period (`other_day`). Dates alone can't tell a beginning or an end from the day itself. So a short list
  leaves such an item out only if the writer also answers `is_on_requested_days` with no (`surely_other_day`) and another item fits.
- A bare amount with a lower price right beside it keeps the page's own words, such as "Was $150" (`_named_price`).
- In running text, an amount that no page shows is named once below the answer (`_unproven_amounts`). Rounded amounts are not,
  and neither is the total of two or three shown amounts in the same line or the one beside it. Entries of a
  list are not added up, because each states the value of its own item. A small "ft" means feet.
  An amount raised by a percentage counts too, when its line and a page state that percentage.
  A sentence may also repeat a price from the request, such as a limit (`_asked_numbers`), but no date or count from it.

**Agreed, not built yet**

- **Overlapping reads.** Pages open when the first searches return, finished pages are
  prepared while others load, and reading stops once the question is covered.
- **Reusing a browser route** that worked before on the same site.

`tests/test_architecture_rules.py` checks these rules in about two seconds and lists each
exception by name. Remove an exception from that list when you fix it. Never add one
without changing this section.

## Detail files

This file holds the core rules. The details live beside it:

- [Browser](architecture-browser.md): sessions, page reads, controls and tracking
- [Files](architecture-files.md): artifact and source completion
- [Reports](architecture-reports.md): scheduled reports and their presentation
- [Recovery](architecture-recovery.md): saved progress, retries and failure facts
- [Code map](architecture-code-map.md): which file owns what

## Research action selection

Follow the [mandatory research handoffs](../AGENTS.md#mandatory-research-handoffs)
for fresh and resumed turns. Planning defines requirements. Capture supplies
records to the writer. The graph selects an authorized proposal once and returns
actual receipts to capture. Keep attempted queries separate from missing results.
Completion records fulfillment independently of partial delivery.

For a fresh public read plan, the initial scope call supplies independent
queries or public pages. Lists, single facts and source links all take this
route. Extended research without a list keeps its own rounds. When the answer
appears only after the user's own values are set on a site, the plan requires
`browser_run_task` instead, and this route stays out. Discovery binds the planned tool call IDs and keeps
ownership through source and detail batches. Browser-only queries use the
configured engine order. A query goes to the next engine when its engine found nothing or
too few of its opened results could be read: half or fewer for a list, none for a question without a list, or only one if no backup page is left. That repeated search and the plan's backup
pages run beside the detail links already found while the read limit has room for both. An approval, denial or source restriction
never grants permission to switch providers. Keep partial captures and finish
with one answer from the available evidence. An unsuccessful receipt ends
that attempt without establishing a fact or inviting another model plan.

The same discovery transition routes the receipts of interactive, mixed and
resumed work according to their existing permissions and outstanding actions.
A retained plan alone does not prolong research.

A single page keeps the reading tools open, because it can be a directory. If the
model ends its turn there without having been offered the submission, the next
step offers it (`_ended_before_submitting` in `agent_turn/reply.py`). Page
controls use the same state. The offer stays open while the model inspects that
evidence, and ending the turn again is then final. A click or a new read brings the
reading tools back, because it can change the facts. It adds model calls only
where the reply would otherwise be empty.

Publication and follow-up tools share Pydantic schema definitions. Each round
supplies the available IDs. Evidence resolution uses the admitted node and
record offsets before aligning free text. Item review owns source selection
and counts eligibility separately from completed and visible rows.

For synthetic API fixtures, `tests.writer_rounds` snapshots the writer arguments
and structured model response in memory before history reduction. Its replay
uses a mock provider and compares the offered request and publication. For
live recordings, `python -m tests.replay_research research-*.json` grades the
saved reply and estimates the evidence available from retained history.
Candidate positions refer to one round only. They are never retry identities.
Shortened history cannot recover the original model decision.

### Evidence and retry ownership

The writer sees the executable lookup choices for the current scope. A browser
read and a text search are different operations. A previous read does not
imply that the planner has seen the remaining field IDs. The graph offers
those IDs before spending more reads on unrelated links. A retry must
preserve every supported sibling and its citation.

Capture assigns observations to a specific page capture and control or text
selection. The public packet can show a host and evidence ID while the
receipt retains the exact destination. A larger sibling may be omitted from
a bounded packet with its invocation ID available for inspection. Dates on
different records cannot supply one another's year. A date range must own
the cited calendar section or come from the cited page's calendar metadata.

A listing can date its own linked records. When one listing already names
enough records inside the requested window, discovery follows only the links
captured in those records' own rows and sections. A request with a second
outcome keeps every link. `dated_listing_records` only orders reads. It never confirms a date.

For an open shortlist, the sort order of an event belongs on the field that
holds its period, so the writer states and cites that date once. The renderer
also shows a period and a plain date from the same cited cell as one line, unless
the plain text says anything beyond the day.

Every step of a chat uses the saved model. The first step can use a lighter
reasoning effort. So does the closed form of an itemized answer, where
long reasoning can otherwise use up the writing window. The last try of that form
ends early only if the model sends nothing for the time of its effort
(`model_silence_limit`). While it writes, it may use the whole window, so a long
list is finished. A client that cannot tell the two apart gets the shorter time.
A writing step that still has local tools works the same way: the time kept for
one more step (`time_limit`) counts only while nothing arrives. If it is still
writing then, it goes on (`writing_limit`) until a quarter of the window is left.
That rest is for a second, much shorter answer that says what was left out. The
window itself is not longer.

A read can lose its page to a redirect or reload. The read waits for the new
document under one shared limit. It never repeats a failed script on the same
document or requests the page again. A page counts as ready when a rendered region
has content, so the hidden error text of a forwarding page never does. When a blank
page forwards by script only at the end of the wait, the page it leads to gets half
of that wait once more.

Read-only public workers can share a browser through individually leased
tabs, also beside one interactive worker in its own tab. Interactive workers take
turns. Profile maintenance requires exclusive access.
An independent batch of public text pages can open up to five tabs, and at most
two for one site. A search engine's result link counts toward the site displayed
with that result, or toward the engine if none is displayed.
The number of results opened for a list of several picks counts sites the same way
(`_itemized_search_result_read`).
Retries reuse successful mail records by request scope, mailbox binding and
message ID. The reused entry points to the original invocation and field.
Completion decides outstanding reads. Presentation renders the reviewed
report and must never replace it with an earlier failure or a search preview.

## Handoffs between stages

These are ownership boundaries. A simple reply can skip tools entirely.
A complete review proceeds directly to writing. A partial review can send
one missing field back for more work while keeping every supported field.
A failed delivery retries delivery with the original artifact and receipt.
No stage needs an extra model call solely to enforce this structure.

The [mandatory ownership table](../AGENTS.md#mandatory-decision-ownership-for-every-workflow)
defines the handoff for each stage. For a shortlist, the request contract
distinguishes inclusion conditions, required details, and preferences.
A reviewed item carries the applicable fields, supported facts, and missing
details. Discovery, the writer, and presentation consume that review.
A retry uses a plan revision and the original capture IDs. A changed
display name cannot move a fact to another record. If the original proof
is unavailable, preserve the supported siblings and leave the gap open.

### Answers from whole pages

`page_answer.py` owns the one writing call for a list or a plain question and the check of its reply.

1. `PageEvidence` numbers the pages that were read, in reading order, and gives the writer their
   text: up to 120,000 characters a page and 360,000 in all, with links. If they don't fit, every page
   keeps its beginning and the pages that fit the question best get the rest. Search result pages come last. A cut page shows its beginning and the passages that the reader marked
   as relevant. A passage in a table brings the whole table, and a longer table brings the names of its columns. A page opened through two links is shown once. The oldest page comes first, so a later call repeats the same beginning
   and can reuse the provider's cache. A page that was cut says so and names the place to inspect.
   Lines that an earlier page of the same site already showed, such as its menu, go out once (`_LinesShown`): a run with 600 or more
   characters inside it is replaced by a line that names the page. The ends of the run and table rows stay. Only lines that the
   named page really shows are left out. They still count for their own page, and the check of a quote reads the whole page.
   A page that an earlier answer read says when, in the person's time zone (`Page.read_before`), so the writer can name the day of a fact that can change.
2. `items_schema` is a small form: a name, links by page or link number, and facts. Only an item found earlier can be given by its
   number (`earlier`), so the form offers that number only if there is one. Each fact has
   the planned field, the text for the reader, the page number and an exact quote. The writer
   never handles evidence IDs.
3. `answer_items` checks each fact on its own: the quote is on that page, a money amount belongs
   to the item, a date is one the page shows. Words under the line of another submitted item belong to that
   item (`under_another_name`), but only when the page clearly gives each of them a part of its own. So does the row
   that starts with another item's name, if this item has a row of the same form (`in_another_row`). It then creates the native evidence reference
   from the page and the offset of the quote. A fact that fails is left out or shown as not
   confirmed, and the item keeps its other facts. Capture IDs, never names or addresses, identify pages.

If no item of a list can be proven, `_write_without_items` gives the same pages to the writer of plain questions. After an action whose page
update was never confirmed it does not, because the page can still show what it said before. The reply names the unconfirmed update instead.
This happens once per request (`ResearchBudget.list_given_up`), and the next step is the writer, never the calls of the step before: a plan among
them would bring the list back. A chat request that ends at a limit without an answer shows the results that came up (`found_links_reply`) and says
that they were not checked.

A plain question uses `prepare_prose`: the answer as Markdown with marks such as `[P3]`, and for each
outcome the page and quote that prove it. If the text opens with a headline too, `_one_headline` keeps one, with the fuller wording.
`writer_chars` in the timing record says how long each part of the submitted form was, without any of its text.

**The menu below an answer** has one home, `next_steps.py`, for every way to an answer: a list, a plain question, a general research answer
and a reply in plain text. `provider.py` asks for it in the request that writes the answer, so it costs
no request of its own: as the required field `next_steps` of whichever answer form is on offer, else in one sentence of the instructions. The forms
themselves know nothing about it. `take_next_steps` reads the field back, and `_offer_next_steps` in `completion.py` alone shows it, as the last thing of
the finished reply. A reply that already ends with a question and its own options keeps them, gets no second menu, and
only its options are saved (`written_options`), so every menu below an answer is saved as `numbered_choices` of its turn. A question that opens the reply
is its headline and saves nothing: a number after a reply that is only a question is read from its text (`selected_numbered_option_context`). The menu is kept
together with the answer it was written for (`menu_below`), and it is only shown if at least half of that answer's words are still in the reply. If another
text took the answer's place, there is no menu. An unfinished answer from the web without a menu of its own gets `GO_ON` here too, and a request
that its total limit ended gets only `GO_ON`. A choice that Nullion needs, the card at a limit and a question about tracking come first, because a number can mean only one menu.
If entries of a list still lack a detail that was asked for, or show it only in part, code puts an option that gets it first (`with_open_details`), so the answer never
waits for another visit. Its `choice_settings` keep the page of each such entry, and the request that picks the option starts from those pages.
The saved pages of the earlier answer are not offered to that request, because they left exactly this open. The settings also keep what stood there with a mark. If the visit settles nothing, the new answer shows that value with its mark again (`with_values_before`) and doesn't offer
the same entries once more. The writer's own judgment about an entry gets the mark too if it speaks of a marked detail (`with_marked_judgment`).
Jobs, planned lookups, exact formats and people who turned suggestions off get none. The writer can say that nothing sensible comes next. An answer without
a menu is still delivered, and `writer_next_steps` in the timing record says what became of it. Picking an option is a new message and confirms nothing:
booking, buying and sending still ask on their own card.

Only these options are numbered then, so a number as a reply means one of them. The runtime turns the marks into source links. If a quote is
not on its page, that outcome stays open. The answer is still delivered, with one line that says so. A price in the answer
that no page shows is named. The writer names an open part in its answer
and copies that sentence into `still_open`. If the answer lacks it, `_prose_reply` adds it. Only required outcomes count. `writer.prose_pages` turns this on.
After a visit to a website, `PageEvidence.left_open_message` gives the writer the points that the visit could not settle, as its words and not as page text. A list gets them too, for example when the visit had to search for another number of people. A point that only repeats the doubt of a row in view is left out (`_WorkerRows.said`): the row shows it where it stands.
This also holds for given addresses: once all of them are read, the writer is the only next step, and its form can still ask for what they leave open.
The packet of excerpts and the general form in
`llama_research_writer.py` serve turns that read no page, such as mail, scheduled reports, file deliveries and required actions.

A page can show the values of the coming days, such as the hours of a holiday week, without saying so. Code cannot tell that, so both writers get
the same instruction (`_CURRENT_VALUES_RULE`): work out the date of each shown day, never give the value of an exceptional day as the usual one, and leave
that part open. In a written answer, the open part can then bring one more page or search like any other.

**The writer asks before it writes.** For a chat answer, `may_ask_first` in `agent_turn/discovery.py` is the only place
that says what a gap may still bring: linked pages (at most `LINKED_ROUNDS` times), one round of searches, and use of the
one website of the request. The writer asks in the first fields of its form with an empty answer (`open_first`,
`search_first`, `find_on_site_first`), for everything it misses at once, and `ask_first` reads it in one step.
Only what the person asked for can cost such a step. The writer says whether the pages answer the request (`pages_answer`) and copies the person's words
for the missing part (`asked_words`). `PageEvidence.asked_for` looks for half of them in what the person wrote or picked (`_words_of_the_person`), or was offered by the question
and the menu that end the last answer (`accepted_words`). A saved wish does not count, because it can be about another kind of thing.
Without such words, or with a yes, nothing more is read. If the pages hold nothing, or the writer left the words out, it is. A detail that only the plan added is shown if a page has it. For the website it
names the one missing part and a page of the site it means (`site_page`), because only the writer knows which of the opened sites that is. The pages already read are searched for that part first (`PageEvidence.places_of`). If a passage has at
least half of its words, and two if it has more than one, the writer sees those places (`missing_part`) and the website stays closed. If the writer names a part again,
or no page has such a place, the worker looks for that part only. If nothing new can be read, only the writer runs again. Nothing is
read again because of a written answer. One request names up to `MAX_LINKS` pages, because several named things can each need
a page of their own. Otherwise it is one per open part. A list asks the same way, but for no searches and without `pages_answer`. It asks for linked pages only once, and
only if the list is of given things. For picks (`_open_itemized_shortlist`) the writer chooses from what the pages support. Any list can ask for the one
website visit, because some values, such as a price for certain dates, only show once those are entered. What the person asked for decides
about that visit only, not about the links of given things. A round that only plans searches sees no pages and can't ask for it.
Both forms take these fields from `_fields_before_writing` and read them with `_asks_for_more`.
A request for more items than that form holds (`MAX_RESEARCH_ITEMS`) is planned as one answer with a table instead (`apply_scope`).
A named thing that no page showed anything about is handed in with its name alone, and `subjects_without_items` lists it as not confirmed.
In any other list, one note below it names what is missing for every item or for some, also for an item that no page said anything about (`reviewed_gaps`). The link of such an
item carries the title of the page that its name was found on, so a list or search page never looks like the item's own page.
After a search for one item, only the first result and those whose title, snippet or address names the item are opened (`_itemized_search_result_read`).
So every answer is written once, and a question to the user never has to carry a
draft. A number that only a search summary shows is looked up on its page first. A list that did not ask first can still get its own
second look (`_one_more_look`). If every item of an open list meets a condition of the user only in part, such as a price for other days, the
pages have said all they show (`fits_only_in_part`). The worker then asks one website, once: the one the request or its plan leaves,
or else the one that most of these items stand on. The same goes for an open list with a condition of the user that stays empty
although pages were opened (`_unmet_pages`); there the opened pages decide which website it is. The writer never judges
whether a fact is for other days or another size: it copies the page's words that name those (`only_for`), and only if they
stand on the page does the fact count as a part. If the visit brings enough items that fit, these earlier ones give way.
Otherwise they still go out. `_operate_named_site` starts every such visit, once per request, and it ends after `SITE_WORKER_SECONDS` with what it has found by then.
A visit sets up a search and reports the list. The results on that list are then opened together by code (`_entries_of_visit`), because their addresses carry the dates and other choices. A plan can skip the visit with a results address that already has these values (`backup_public_pages`).
If no item has a required detail after a visit that was for it, the note below the list says that the website didn't show it and links to where the visit ended
(`details_a_visit_did_not_show`). Such a page counts as listed, never as opened, so it proves nothing. No goal with a saved detail of the person that the
request lacks reaches a website, and after private reads only a website that the user or the plan chose is visited. A job, a file delivery and an account answer have other forms and don't ask this way.

A scheduled run writes with its own tools. An alert job writes no file and only has to decide. In the step that
can open nothing more, `closed_job_pages` in `retained_work_context.py` shows it all pages of the run whole, texts and links together up
to 96,000 characters. If they don't all fit, the newest reads stay whole and the older pages are named with their place in the receipts.
Beside each text stand its place and, when the whole text is shown, the evidence ID that `present_research_answer` takes. While every
page stands there whole with such an ID, the older excerpts of the same pages are left out. Before that step, a page is shown whole once
and then opened by its ID, as in every request (see [Sources of a request](#sources-of-a-request)). Over public pages its form asks for an entry for every open goal (`require_goals`), and an answer that
names no goal is refused, because nothing of it could be sent. If the job ends in plain text while a finding is open, or its form is
refused, `_correct_alert_proof` asks for the form once more, once for each of the two. A report job writes a file over many steps and
opens saved pages by their ID.

A failed read can't prove a goal, but a file that isn't there can be the whole answer. `absent_files.py` is the one place that says so.
After a command that only shows files, and after a failed `file_read`, our own code looks at the named paths. Those where nothing is go
into the receipt as `absent_files`. Only that field proves a fact goal on such a receipt, never the error text. A path we may not look
at is not absent. `tool_boundaries.read_only_targets` decides which commands only show something. Such a command may also stand in an
`if`. Every other command in an `if`, a loop or a function is still refused.

While a read has failed and nothing took its place, the writer doesn't get the whole pages, because the turn may still have to recover
(`_public_research_source_recovery`). A failed page read is settled when that page opens. A failed start of the website worker is
settled by the worker's next success, also at another address, because its first address can be a guess. A visit that was blocked,
or that only asks the user something, settles nothing.

`_publication_scope` says which plan an answer is written from. A page that can't be read can make a later plan add the terminal,
for example to read a PDF. If the goals stay the same, that same page was read after all and the terminal was never used, the answer
counts as one from public pages (`_without_an_unused_helper`), and the whole pages go to the writer. The turn keeps its tools. A
file, an account, a reminder, the weather or anything that changes something never counts this way: it may be a part that the first
plan forgot.

`request_outcomes` merges, selects and renders a list as before. Nothing in this step calls a
model, reads category names or decides whether to look further.

`reviewed_selection` owns ranking coverage per outcome and field. Discovery and
acceptance must consume the same decision. Missing preferences may guide a
bounded lookup and must never become new eligibility requirements.

When every item is complete and only a wanted extra is missing, `_itemized_preference_node`
in `agent_turn/discovery.py` decides once whether to look further. With a search tool it runs
one search. With only the page reader it opens the pages behind captured links whose whole
text is the item's title, one page per item, and only for a missing fact: a date the list
is ordered by, or the requested kind. When too few items have a date to order the list,
every item without one is looked for in that one batch. No model call chooses those pages, so a label that only mentions the item is never opened. If no unread page
fits, the answer is sent as it is. On this route a missing wanted link gets no second round:
`link_lookup` already looked for a link on a named site, and every missing link is named
as not confirmed. That lookup does not run for scheduled jobs, file deliveries, answers that
read an account, requests limited to supplied pages or listed items, the ask-for-everything
mode, or a request that reached its call limit. A missing wanted link stays unconfirmed there.

A phrase lookup in a saved page is owned by `inspect_review_evidence` in
`workflow_reasoning.py`. It prefers a place whose following text was not shown yet, then a
place where the phrase stands alone on its line, which is usually the item's own entry.
The answer lists the remaining places. Neighbouring windows may overlap. A
lookup is shortened to the text around the name only when one earlier window in the same answer
already holds the whole entry, so a line split over two windows is sent again in full.

A receipt establishes what ran. A claim establishes what the source supports.
An upload acknowledgement establishes what reached the destination. These
are separate decisions. Changing one must not cause the others to run again
unless their inputs also changed.

`pdf_tables.py` writes a note that runs along the columns of a PDF table beside the rows it covers. Two timetables on one page
keep their own notes. A note stays whole. If its pieces can't be put together for certain, or the edge of the table cuts it, its
column says that a note is unclear, because half of a note can say the opposite. Numbers that end at the same place stand in one
column, also where the guessed edge of a column runs through them.

A step that only chose tools leaves no trace in the pages. If it brought no new tool, app, search, page or goal (`tool_request_brought_nothing`),
the next step is the writer alone. Its form can still ask for a page, a search or the website. If it brought something new, the
page message says that the request was answered. Elsewhere two requests that bring nothing get one correction, and only a real
step earns another one. A look into saved text doesn't count as one if the request can end in an answer. A job or an owed file
has to be finished instead.

Pages come first. The plan fills in `site_values`, what a website needs entered before it shows the answer, only if the user
names or links that website, or if pages already read leave the answer open. The form of the plan says so. The writer then asks
for the website, or a second plan does.

`wide_tables.py` owns what a table's columns say, for every kind of table. The writer sees the number of each column. If an entry of
the answer still puts values of two columns side by side while most entries read one column, `split_values` names them and the
answer asks the reader to check them. It also names two values of one column if one stands in another row than for most entries and
that row is empty there, because then the nearest value was taken instead. A list whose entries are the table's rows is read the
same way. Nothing is removed: two columns can belong together.

## One assistant across every client

All clients use one execution pipeline and one presentation layer. A request
submitted through Web, Telegram, Slack, Discord or a future client must preserve
the same goal and follow the same execution policy when its normalized context,
permissions and runtime capabilities are equivalent.

Ingress adapters translate transport input into a common request contract. They
preserve reply identity, attachments, explicit actions and consent. The shared
runtime owns context and memory, reasoning, planning when needed, tool scope and
selection policy, execution, delegation, retries, recovery, approvals,
cancellation, task state and final outcome selection. A client cannot substitute
its own strategy prompt, execution loop or fallback agent. Required execution
policy belongs at the shared runtime boundary with typed evidence; advice in a
tool description alone does not enforce it.

`users.member_principal` is the one place that decides whose work a chat, a
scheduled job or a background run is. Permissions belong to that person. A
member's files stay in their own workspace, and everything else needs the
admin's decision, which applies to that member only. Shared web access and the
admin's own limits apply to everyone. An inactive or unknown identity has no
access and never becomes the admin. `member_approvals` sends a member's request
to the admin and returns the result to the member.

A chat message also carries the person's own live trackers, scheduled jobs and
reminders that it names, at most three, each on one line with its state, time and
page (`known_items.py`). They are read from their own stores when a message has
enough words to name one, reminders after a refresh, only for the person's own
workspace and only in a chat that nobody else reads. Nothing is copied into memory
and no model is called. A name has to share two words with the message that the
person does not use all the time; in a chat with few earlier questions, also half
of the name. Addresses and numbers do not count, and in scripts without spaces
the shared characters are counted instead of words. The page is given only when
the condition, or else the saved reading, names a single public one. The lines are
a hint for the plan, not facts about the person for search or outcome checks. A
question for the link alone can be answered with the saved address, without opening
it. Anything the page says still has to be read. Scheduled runs do not get them.
For a tracker or job the line also has the saved time and result of its last check,
without a new check. A failed check and one that no other has followed in time are
named as such. The writer of a web answer in prose gets the same lines with the other
settings. They only say what was found then: no outcome is settled by them.
**Limit:** what a match contained is not in the line, and the writer of an itemized
list does not get it.

Workspace history and durable-memory reads remain directly visible native tools,
including when Code Mode is enabled. They are also available inside Code Mode
programs through the same scoped native boundary. Tool eligibility and native
visibility are separate adapter metadata; composing a tool must not hide its
native choice or widen its execution authority. Visibility alone performs no history
scan, model classification or account read. The primary agent still selects
retrieval when needed, and saved observations never grant fresh source consent.

Terminal source text can contain paths from old records. Those paths never
declare a delivery request or replace the primary answer. Native artifact roles
take precedence; legacy stdout path discovery needs a current structured format
or exact filename contract. Approval acknowledgements likewise keep the short
action heading separate from the shared review details, rendering that review
once instead of treating its whole body as an inline target.

HTML normalization establishes UTF-8 for both fragments and complete documents.
The shared normalizer preserves body/script/style content while placing the
encoding declaration at the start of the head and replacing conflicting or late
declarations. An encoding signature protects documents with an unusually long
opening prefix. Email previews from inline HTML and source files use this same
normalization as MIME HTML; source files remain unchanged.
HTML source previews enforce the same filesystem read boundary as the send.
Denied paths cannot be copied into preview artifacts before approval; exact
approved reads authorize only the reviewed invocation and file selectors.

An app identifier in a message, such as `google-drive`, opens the reads of that
connected app. A single word doesn't, because the supported catalogue also has
apps named Make, Monday or Box. An email address opens nothing. The main model
selects any connector with `request_tool_scope`, quoting the message for it.

Scheduled destination selection uses the scheduler's actual supported-channel
metadata. Delivery outside those channels requires the selected connector write
and its native transport receipt; a scheduler notification cannot stand in for
that send. Public typed action receipts may be included in a report, while raw
source bodies and internal scope references remain subject to leak checks.
Stored producer report contracts are rendered through the same shared presenter
on Web history restoration and Telegram, Slack and Discord delivery.

Approved terminal deletions produce native before/after observations of the
selected filesystem targets. Shared action receipts name verified removals,
already absent paths and unconfirmed targets; stdout flags and exit codes alone
do not prove deletion. Receipts preserve partial changes after a failed command
and do not equate file size with reclaimed disk space. Approval resumptions use
the same receipt presenter across clients without another formatting model call.
Unlink observations retain the selected final symlink rather than describing
its referent as deleted; approval canonicalization remains independent.
A command that deletes asks first, also if commands have a saved permission. So `tool_boundaries` looks through runners such as
`timeout`, `sudo` and `watch` (`_SHELL_RUNNERS`, one table with their options) and reads what `trap` keeps for later. What it can't
read for certain is refused, such as an unknown option of a runner, an alias that changes files, or a command hidden in a word like
`${ …; }` or a quoted subscript in shell arithmetic. What other programs do inside, such as `git clean`, isn't seen.
Terminal boundary extraction preserves shell quoting and token positions.
Redirections and adjacent file descriptors are separated from command operands
before deletion previews are built, including operands after `--`. Output files
retain write checks; redirecting to the null device never authorizes deleting
that device. Unsupported syntax and unresolved mutation targets return structured
correction requirements before approval or execution. Receipts cannot claim an
unresolved shell expression was already absent or successfully removed.
Approval review renders the native stored action, kind and scope. Ancillary UI
turn binding and its checkpoint cannot replace those details with transport
hints or generic web-access controls. Unchanged bindings perform no write;
changed bindings use the existing bounded checkpoint and background coordinator.
Dashboard approval limits bound recent decided history only; every pending
native decision remains available in the attention panel, even above that cap.
Approval completion projects the exact native terminal turn, receipts and
selected artifacts into history under its original conversation and turn
identity. Older imports and delayed client saves cannot replace that revision.
If the secondary history write is temporarily unavailable, selected history
reads repair bounded batches from durable native events using a persistent
cursor; they never replay the action or start another model request. Explicit
history clears remain authoritative.
Optional UI correlation can be recovered from a stored source turn in the
approval's native context or its exact pending tool event. Later conversation
heads and reply text never establish that identity. Legacy approvals with
verified action/source ownership retain a stable continuation identity when
the original turn is unknown; missing source ownership still stops execution.

A chat has no way of its own to open a page, take a picture or read one source before the shared step loop. The model
that answers picks those tools like any other, so every such request gets the same checks, files and answer.

Every end of the step loop goes through `_complete_agent_turn`. Where several facts lead to the same end, one function
decides and one place ends the turn: `_prepared_end` when a finished listing or checked report is there and no further
model call can run, and `_answer_no_round_can_complete` when a missing step can't be made up by another round.

`approval_continuation.continue_approved_request` alone goes on with a request after its approval, for every
chat. It decides whether the approved call runs by itself, resumes the saved step loop, stores the next pause and
picks the job's report. Web and the messaging chats check who may answer the card, claim the approval once and
then only word, show and store the returned `Continuation`. An approved change is never left to the model to
repeat. A request that breaks off is never started over. If it may have changed something, the reader is asked to
check the result first. If it only read, the reader is asked to send it again.
Work before the pause that is not known here, such as a helper's, counts as a change. A change that Nullion ran but
could not record is not seen.

A deletion asks once. Deleting a live tracker always shows a card. Deleting a scheduled task or a calendar event shows
one unless a lasting permission or the approval settings allow it, and forgetting memories shows one for several at once
or after other sources were read. `deletion_card_guidance` tells the model which of the first three show a card for this
person now. It doesn't ask in text before a card, and asks once in text where there is none. "Delete this" can mean a job that
one of the last messages created, changed, listed or started, or whose result just came. `approved_action_message`
writes the one message after a yes, for every chat: what was done to what, and one line. A yes for a tracker, a task or
a memory that is already gone says so and deletes nothing. If a scheduled task or tracker is deleted in another way while its
card waits, the card closes by itself (`close_cards`, with `deletion_target_is_gone` as the one check): at once
after a deletion in the web app, otherwise within Doctor's next round of 30 seconds. So does the Continue or Stop card of a
deleted job. Closing counts as a No, so the rest of the waiting request ends with it. If its goals say
that the message asked for more, one line in the chat says that this part isn't done (`_tell_what_stays_undone`), otherwise there
is no message. `closing_reason` keeps such a card closed, in every chat and process.

One-time tool consent binds the native request identity, principal and arguments.
The decision and its grant are persisted together. A durable execution claim
consumes the approval before the effect, independently of the continuation claim.
Independent drafts cannot replace or satisfy one another's approval. Email review
binds the previewed HTML and attachment bytes and verifies them when building
the outgoing message. If a source is outside reviewed file access, review its
read permission before preparing the send approval. A legacy draft with files
and no review digest requires a fresh draft.

A terminal approval covers one exact command and its network setting, as shown on
the card. `runtime.py` applies that setting before the review, and a different
setting asks again. Cards and stored contexts hide secrets, so
`reviewed_arguments.py` keeps a salted fingerprint of the full arguments. A
continuation runs the original text or refuses. It never runs the masked copy, and
an older masked approval without a fingerprint must be asked for again.

Only a person answers a card. `command_sandbox.py` is the one place that keeps terminal
commands away from Nullion's own pages, the browser's connection and Nullion's own files;
`own_file` there is the file rule for all file tools. They get it from
`_path_within_any_root` and `_is_approved_filesystem_path`, so a tool that opens a path has to ask one of these. Every process that runs
commands goes through `sandboxed`, and the web app notes its port there at start.
`without_limits` lifts this for one command, after a yes that no standing permission
replaces. After a failed command, `refusal` there tells who refused: Nullion (`nullion_limits`), only if the refused file or
address is one of its own, or the system (`system_block`), with the place where the person can allow it. Nullion doesn't look
for a way around the system. `met_limit_reply` puts either into the answer, above its menu.

`SentinelPolicy` holds the level in Security. Strict has a flag of its own, because turning Auto mode off also lowers
the risk threshold for the other levels. On Strict, `invoke` counts only a yes to the exact command, and an earlier yes to all
commands stays saved for the other levels. Every file tool calls `ask_before_change` once, after it has settled all
the files it will write and before it writes the first one. A new tool that writes to a path chosen by the model has to do
the same. `file_change_refusal` then shows the usual card for file access if the file exists and the same request didn't make it.
A job's own state file doesn't ask. The card names the level, and a job pauses on it like on any other card.

A saved yes for a file keeps the `operation` its card asked about. Reading and changing each need their own yes, and
`_selector_specificity` decides what a saved yes covers, for every place that asks. A yes without an operation is from
before this was saved and covers both, so that no job stops. On Strict it doesn't cover a change.

The audit list keeps the program names of a command, never its text, because deleting a
chat doesn't reach that list.

Approval continuation uses the saved action or the exact suspended program.
The saved request lives only as long as something can continue it. A denial removes
it in the same transaction, and the one run that a claim allows takes it along when
it ends, also after an error. A delegated task keeps its record until its dispatcher
has settled the task. A save never brings a record back that ended here or was
finished by another process.
A card without an answer for 30 days expires (`approval_expired`), and an Allow after
that is refused. Doctor's health monitor closes expired cards once an hour with
`clean_up_requests`. It also closes Continue or Stop cards that a newer run of the same
job replaced and cards of ended tasks, and removes requests and progress rows older than a day that a
crash left behind. Any other approval of a job waits for its answer. It sends no message.
When a foreground graph pauses for an approval, the same runtime process can
hold its request-owned browser tabs for the bounded approval wait. Approved
continuations reclaim those tabs. Denial or expiry releases them. Saved evidence
survives a lost tab, and recovery uses a fresh observation for live controls.
An unavailable action is reported as a continuation failure. Shared progress
reports active work during resume and finalization. Web approval feedback belongs
to the original response and slow continuation work runs off the event loop.
Approval labels and targets use stored request facts. Structured report envelopes
remain undecorated until the shared delivery renderer formats them, including
older stored reports prefixed with a presentation icon.

Messaging upload receipts bind the original bytes, size, principal and workspace.
Quoted-input recovery verifies those identities under the workspace upload root,
otherwise it downloads the quoted native media again. Exclusive durable writes
prevent same-name concurrent uploads from replacing one another; upload writes
and receipt hashing run outside the messaging event loop.

The runtime produces one common message/result contract. One presentation layer
applies saved preferences; client output adapters render supported markup,
escape, split, upload and transport that result, and return delivery
acknowledgements. They cannot add requirements, discard usable findings, change
the requested work or rerun it. Capability differences are explicit normalized
facts with shared fallback/choice handling, rather than implicit client-specific
assistant policies.

Cross-client regression checks replay equivalent normalized requests and context
with controlled model/tool decisions through the actual affected boundaries.
They compare execution policy, action receipts, state changes and semantic
outcomes, then check transport rendering separately. Independent live model runs
may vary, but must obey the same policy. A successful Web replay alone does not
establish successful Telegram, Slack or Discord behavior or delivery.

Code Mode separates native execution from output selection. An invalid JSON
pointer in a program's output projection retains its successful value and a
bounded native evidence view; it cannot turn a completed read or write into a
new execution obligation. The producer may use that evidence immediately or
select saved values in the same interpreter without repeating native effects.
Observed output contracts describe exact retained field paths and types, not
invented aliases or guarantees about future responses. Ordinary plain turns do
not load these contracts or acquire another model decision.

Retained-evidence correction exposes copyable request-owned inspection requests
and bounded field indexes. Unknown references are never guessed or rebound to
another request. A failed pointer may name its valid parent for inspection, but
that parent does not certify the missing field. Programs can handle a failed
read locally, correct just that lookup and reuse successful windows. Existing
inspection budgets, consent, approval, uncertain-write and cancellation rules
remain authoritative across every client and continuation.

Code Mode defaults to a cumulative 4,000,000-byte native transfer allowance per
program and a 64,000,000-byte interpreter allocation budget. Operators can set
`NULLION_CODE_MODE_MAX_TRANSFER_BYTES` (64,000–64,000,000) and
`NULLION_CODE_MODE_MAX_MEMORY_BYTES` (8,000,000–512,000,000). Invalid settings use
the defaults. The budgets are independent; serialized byte size does not predict
the allocation cost of structured data. A request-owned session retains its
configured limits through continuations and approval resumes. Plain chat does
not load the interpreter or add a model call.
Standard research defaults to 16 model calls and 48 research tool calls. The
model can choose Extended for dependent source steps or independent live checks
across required targets. Extended and Exhaustive scale the Standard call limits.
An action that was only partly done keeps a completed receipt with `not_done` rows, and its
goal is recorded as blocked with those rows, unless a later step finished them. A goal that
is opened again for this carries the reason in `reopened_because`. So does any goal whose
proof no longer holds when it is read again (`refresh`). A fact goal that was closed only because pages did not come opens
again when a later read or visit brings content from such a website (`_site_opened_since`), so the writer gets that content.
Another website never counts, because it can't say what stands on a page that the person named.
A goal that waits for the person, such as a sign-in, an action, and a goal of an alert job stay blocked. The timing record of `request_tool_scope` holds what each goal update
asked for: its status, the tools and the first field names, never a value (`outcome_updates`, `outcome_refusals`).
What delivery notes on a result (`DELIVERY_NOTES`) is not part of the evidence, so it never opens a proven goal again.
One request also has a total, `QUESTION_LIMITS` in `research_budget.py`: 22 model
calls, 700,000 model tokens and 300 seconds of model time, scaled by effort and by an
approved extension. A request without research gets the same. Past any of them research ends.
Before a limit ends the reading, the request goes on by itself if it got somewhere since the last time
(`ResearchBudget._add_allowance`, for chats and jobs, and for calls, lookups, tokens and time together). Each addition is
half of its allowance, and `MOST_ALLOWANCE` (2) times the allowance is the end. Getting somewhere means a read with
new text, whatever it read, an action not done before, or a goal closed. The same page read again, a failed step and a repeated action
do not count. A turn also keeps enough steps for its answer.
Opening text that was already read (`inspect_retained_evidence`) does not count either. After five steps in a row that did only
that (`looks_in_a_row`, `_LOOKS_IN_A_ROW`), the next step cannot open more. It has to act or answer, and after another step
saved text can be opened again. A refused step and a repeated read are no other step, and a program without a lookup counts
like a look when it follows one, because it only works on what was read. Each look outside a program is
recorded with counts only (`look_counts`): what it asked for, how many places it showed, and how many of them had been opened before. The token limit of a job also counts
after its reading has ended: then only the answer is left. A job that still owes a file or an action keeps its tools for that.
At the end the request delivers what it has (`_reply_at_a_limit`): the answer, or else the proven findings, and what is
still missing. An action that was not done is named in the first line. If a change ran but its goal was never closed, the
line says that it is not confirmed. With several open actions nothing tells which one ran, so it says "Not done or not
confirmed". If the total limit ended a chat request and something is still open, the reply ends with one menu, Continue or Stop (`GO_ON`),
in the same message and without a card. It takes the place of any other menu. Continue starts the original request again with its own limits.
So `GO_ON` is never offered, here or below an unfinished answer from the web, if something could happen twice (`_could_happen_twice`): a finished or
unclear change, a browser press that the person confirmed, or a form that failed halfway. New files and other browser steps do not count.
Nor is it offered if the earlier part of the request is not known there, because it follows an earlier message or went on after a card.
Continue counts once per menu. `continue_once` notes the pick when it is made (`conversation.request_continued`), so the same pick again answers with
what came of the first one, or that it is still running. It can't know if the person had the action done in words in between and then picks the old menu.
A continued request that failed or was stopped does not start again by its number either. The person writes it as a new message.
Only if nothing usable came out, Doctor asks with Continue and Stop.
Continue allows one more portion of the same size, counted from what was used so far
(`research_continued_from_*`). It uses the saved results, and nothing runs until it is chosen. The next limit asks again. A request that ended
because it went in circles gets no Continue. Scheduled jobs keep their own choices.
A job at its limit tells the person once. A delivered message ends with the open goals (`_open_parts_note`), and no card follows.
A report says "Couldn’t confirm", because its text or file can still hold what the goal could not prove.
An unfinished report without a limit does the same wherever its message would only say that checks remain (`_with_unchecked_parts`).
Three or more goals that differ only in a name or a number become one row, "A, B, C: what is open" (`_said_once`). It compares the texts and
knows no language.
Once a job's file is written, the model only records the proof for the goals that are still open (`final_evidence_update`). One entry can name every fact
that the same result proves (`grouped_proofs_schema`, the same form as in a chat answer). If an answer settles only some of the goals, the rest is
asked for again, up to three times in all. An answer that settles none is the last.
A page that was shown to the model in full can prove that something isn't on it, in a web answer and in a job's report file
(`reviewed_scope` in `_evidence`). Any other job can't use it, so an alert never rests on it.
Doctor's card is only for a run whose message did not arrive. `scheduled_budget.ContinuationCard` keeps it to one open card per job:
a later run that also ends at its limit renews the saved progress behind that card and counts as a failed check.
Only the final answer is left, with no tools and at most two attempts. A file or action
that is still required keeps its local tools within the writing limits. If the reading had already ended for
another reason, that reason stays (`ResearchBudget.reason`) and a complete answer says nothing about the limit. Only if
an action or a file is open when its tools are taken away (`left_unfinished`), the total limit becomes the reason. The
request then ends like any other at this limit, with what was not done in the first line. Time spent on pages and scheduled jobs are not counted.
Model calls inside a browser tool (`count_browser_model_call`) are recorded as their own stage and appear in the
reply's token total, but do not count toward this limit: the browser has its own limits. A second
tool request in a row that adds no tool, goal change, status or evidence gets one correction,
and then the request ends with an answer.
Foreground research that reaches a call limit can pause when
the primary agent has declared a required fact that is still pending and a
source tool remains available. Doctor presents the retained findings and the
existing budget choices. The approval extends only this request's research
allowance. Resume uses the checkpointed execution principal, scoped tools,
completed receipts and Code Mode state. A stop decision returns the saved
partial answer and closes the suspension.

The serialized checkpoint allowance scales with the configured memory budget
(one quarter of it, with a 6,000,000-byte floor), so raising transfer capacity
does not leave the old fixed checkpoint allowance as the next failure point.

Large schema-declared source observations cross into the interpreter as an
explicitly partial view prioritizing accepted facts over optional page captures.
The host retains the exact receipt and an owned inspection reference. Opaque
outputs are never silently reinterpreted. If the remaining transfer allowance
cannot accommodate a result, native work stays completed and the program stops
before another effect. The final model view retains bounded source findings
even without a Python return value, with omission counts and exact references.

Native tool objectives reuse verified selected request lineage, amendments and
the owned question giving a numeric reply its meaning. Prior assistant text is
reference data, and cannot grant action authority or revive a replaced request.
An explicitly selected adaptive interaction continues after a successful native
preflight within the same tool invocation; a page read alone cannot finish the
requested form interaction. Read-only requests and pending source-access choices
retain their existing lightweight path. Browser workers also receive the runtime's accepted date/time context; model
arguments cannot replace that clock. Ingress, native policies and approval
boundaries continue to own source access and side effects.

Source compaction allocates space to accepted findings and their exact provenance
before navigation inventories, model usage counters and other optional diagnostics.
Nested schema-declared source values are projected before the Python return guard
can discard them. The return allowance is 64,000 bytes per typed source
bundle, capped at 256,000 bytes; it uses actual structured results, not prompt
keywords or an extra classifier. Native receipts, VM variables, approvals and
artifact bytes remain unchanged. The inference and stored-history boundaries use
the same projection. Multi-source Code Mode views receive 16,000 characters per
bundle, capped at 48,000 and bounded by the configured model-context ceiling.
Omitted rows remain explicitly counted and inspectable by their owned receipt.

A browser worker's validated `next_action=report` is a terminal handoff for both
answered and useful partial results. A partial handoff remains partial and does
not claim full user-request completion. Pending required controls and rejected
observations still prevent termination. The parent retains responsibility for
coverage and any further source work; the child does not need another model turn
just to issue a redundant `done` action.

### Skills a person writes or installs

`skill_library.py` holds the one list of them. Chats, short questions, the choice of tools and scheduled jobs all take it from
`skills_prompt`, and only the model decides from the descriptions whether one fits. No word matching and no extra model call.

- **Who:** a skill written in Nullion is only for the owner (`written_here`), one installed from a folder or a website is for everyone.
- **On or off:** `set_pack_enabled` is the only place that saves the list, always starting from what is saved. The general saving of
  settings does not touch it.
- **Files:** links that lead out of a pack are removed when it is copied (`_drop_links_out`), also for a look inside.
- **Reading one is no step of the work** (`is_skill_read`). It neither ends the routes for public questions nor counts as a source.
  Its text proves no fact of a web answer, a report or a job.
- **Where its text goes:** to the model, and to the writer of a web answer, which doesn't see the conversation (`skill_guidance`).
  Long numbers from an own skill, such as a phone or an account, are kept out of search words like those from memory (`_saved_details`).
  The same goes for a page address that the model made up, with such a number or with the name, street or email address of the person.
  What the person wrote in this chat counts as given. In a plan it is dropped, and the plan goes on with its searches (`without_saved_details`). In any later step the call comes back
  without opening anything (`held_address_result`). `_address_has_saved_details` decides both. Pages of the person open as always: an
  address that they gave, saved or saw in this chat, one that a page linked to, a page below one of these, and the person's page on a site that they name.
- **Limit:** this guidance isn't counted in the writer's size limit. It can be up to 20,000 characters for each file that was read.

### History that stays in the database

A start loads no events, no audit records and no timings. They were two thirds of the memory of each process, and almost
nothing reads them again. `saved_history.py` decides what stays out (`loaded_rows`, `stays_on_disk`) and answers for it:
`saved_events` for one kind of event, `is_saved` for one id, `recent_timings` for the status page. Each also sees what this
process has added and not saved yet. `store.list_events()` and `store.list_audit_records()` hold only what came since the
start, so code that needs an older record asks `saved_history.py`. The export of the debug page shows these lists, so it
ends at the start, too. An import of old records asks `not_saved` first and takes each only once.
Of the chat events it reads only the rows that it keeps: the index on type and time names the timings to skip, and Python sorts the
rest by time, so SQLite needs no temporary file (`_load_runtime_store_sqlite_payload`). `loaded_rows` is the only place for what a start loads; the repair of a damaged database asks it, too.

A save writes what is new and never deletes or replaces another row of these lists. A row without an id or a date is saved
under a key made from its content, never under its position, because the same position can belong to a row that was not
loaded. If a damaged database is written anew from memory, `_restore_unloaded_history` brings these rows back from the
damaged file and the newest readable backup.

### Forgetting, and what is not saved

`memory_forget` deletes the memories the person means from the database, with any earlier text kept beside them, and only
then reports it. It takes IDs from `memory_search`, needs the person's own words like `memory_save`, and deletes all of the
named ones or none. One memory goes at once if nothing but the memory search ran before it in the request. For several, for
a second one, after a page, mail, file, old chat or other tool, and in a request that continues after a pause, the person
confirms a card with the names (`_review_of`). It covers exactly those memories as they were shown, once. Everyone confirms
this for their own memories, because it grants no access: a member's card is shown and answered only in their own chat
(`require_own_answer` in `member_approvals.py`), and the admin's page and lists leave it out. Known limit: a page from an
earlier request, or text pasted or attached in the message itself, doesn't bring up the card. Then at most one memory per
request goes without a question, and the answer names it.

After a delete nothing else is saved from the same message, not even another fact in it (`_memory_precheck_node`). If Nullion
asks back first, `forget_request` in both prompts keeps the message out of memory. Earlier chats stay, and database backups
hold the text until they are replaced.

Which services are connected is read live and never saved by Nullion itself (`connection_state` in `builder_memory.py`). A
wish such as "use my Cloudflare connection for visits" is saved. `SAVED_NOT_LIVE` goes with every shown memory: if that
connection is gone later, the live list counts.

### A missing detail about the user

Calendar entries, reminders, jobs and trackers are never copied into memory. A question about them reads them where they are.

`personal_sources.py` holds one line per source on what it keeps: memory, calendar and
email. Old chats are left out on purpose. The list is used in two places. The first tool choice (`request_tool_scope`) names
the sources in one line, and the rules for the answer come only once a source is picked (`source_rules`), so that
other requests do not pay for them. The model starts with the likeliest source. And when the model asks for a fact from the user's own life (`asks_for` is
`personal_detail` in `PresentUserChoices`) while a source is unread, the question goes back to it once with the
unread ones. The same happens once when the last place read had nothing and the reply is plain text or any question.
A plain reply also goes back once when only these sources were read and no tool picked to use the detail has run. If the
model asks for calendar or email without quoting the user, the answer tells it to ask again with the quote.
`own_page_read` (`signed_in_pages.py`) is the last place: the owner's own page on a website where they are signed in, in
Nullion's browser. It works only after `email_search` ran in the same request. It starts at a general address without a
number, a query or an origin in an email, and then opens only links of the same site that it returned itself. Addresses
and link names that could cancel, buy, send, change or sign out are left out and refused. The scope request
(`_with_own_page_alone`) brings no tool that clicks, types or hands the page to the browser worker with it. A signed-out
page ends with a request to sign in. Once a page was read, the rest of the request cannot open another site this way or
use a browser tool that clicks or types. After a pause these limits come from the saved request itself
(`resumed_personal_tools`), which also gives the person's own request its history and memory tools back after a yes. Nullion's own pages stay closed
here too, by the same guard as for every browser tool. **Limit:** the question and the mail text of the last request of up to
50 chats stay in the running process for these checks, until the chat's next request or a restart. Deleting a chat does not
clear them earlier.
The next reply is shown. This applies only in the owner's private chat, never in a scheduled job, and it only reads.
The code knows no topics, so a trip and an order take the same way.

### The Settings page

The page saves whole forms, so it may only save what it has shown. `fillSettings` keeps a part closed until its saved
values are in it, and `savedSettings` treats an error answer as a failure, never as an empty form. A part that did not
load is not saved. An emptied field is saved as empty, except the Telegram owner: without one, the next person who writes
to the bot would become the owner.

Finished Doctor and task records stay for the chosen number of days, and one day with Never. They are only bookkeeping;
chats have their own rule.

### Secrets of the settings file

`env_secrets.py` keeps them in `.env.encrypted`. `_read_env_file` in `config.py` adds them to the readable settings and
`write_env_updates` splits them off, so no other code has to know. The settings file is replaced on every save, also when
only a secret changed, because running processes watch it. Without the encrypted file everything stays in `.env`.

### Deleted chats

`chat_deletion.delete_messages` is the only way to delete chat messages from the runtime database. Every process
keeps chats in memory and would save a deleted one again, so the first deletion adds the table `deleted_messages`
and triggers that refuse such a row. The table holds chat IDs, turn IDs and times, but no text. A save first drops
from memory what the table names. The chat list (`ChatStore.delete_messages`) follows the database, never the other
way around. A scheduled job's own delivery only changes its type, because alert jobs read it to avoid repeating
themselves. Deleting a chat or a day also ends the requests that wait in it (`_end_waiting_requests`), because
their answer would bring the question back. For a day, a request that doesn't know its question goes by its own
time, so one made after midnight stays although its question is gone. By age, chats go only for the number of days that the person agreed to
(`NULLION_CHAT_RETENTION_CONFIRMED_DAYS`). That yes ends with the setting, and "Clean data now" needs its own. The triggers read each payload as JSON, so a new row format must stay JSON
outside. An older version keeps refusing deleted rows, but it doesn't know `conversation.deleted_delivery`, so after a
way back an alert job can report such an item once more.

### Encrypted chat turns

`chat_row_encryption.py` reads turns of `conversation_events` whose text is encrypted with the memory key. Nothing writes
them yet. Code that reads chat text with SQL opens the rows with `read_chat_rows`, and a save compares them with
`same_chat_row`, since each encryption of the same text differs. A row that the key does not open stays where it is.

### Looking up the newest event

`RuntimeStore` keeps the newest event of each kind for each chat in an index. Code that needs one, such as the last reset,
asks `list_recent_conversation_events` with the kind and `limit=1`, and gets it from there. Ask for several events only of a
kind that comes often, such as chat turns. A search for several of a rare kind still walks through the whole chat: a long one
has over 100,000 events, and on a full Mac each comes back from the disk.

### Changing the model

`live_model.py` owns the connection of a running Nullion. Settings and `/model` first check that the new
provider's key or sign-in works and that it accepts the model (`cannot_use`, one minimal request). If not, nothing is saved and the
old model stays. A choice is saved in both the encrypted credentials and the settings file, and the previous provider's
key is kept under its own name (`keep_active_key`). The ChatGPT sign-in is never written to the settings file (`key_variables`). The messaging service compares its configuration before each message, and
the web app compares the settings file before each question, job and settings view (`SavedModelWatch`, one file check when nothing changed).
Settings lists the running model first (`_put_running_model_first`), so saving another setting never changes it, and asks no model.
A new default in Settings ends an older default for all chats. If the provider refuses the running model, the chat and Doctor say so by name.
So a choice made in one place answers the next question everywhere, and nothing needs a restart. A running question, its tools and its
helpers keep the connection it started with (`keep_model_while_running`).

### Tool schemas with a rule at their root

Anthropic and some OpenAI models refuse a whole request when one tool has `oneOf`, `anyOf`, `allOf`, `enum`, `const` or `not` at the
root of its schema. A tool may still have one. `_root_rules_in_description` in `model_clients.py` moves it into the description just
before sending, for Anthropic, OpenAI with a key and every Chat Completions provider. The ChatGPT sign-in accepts these rules and gets
them unchanged. The tool keeps its own schema and checks its arguments itself, since a provider never guarantees that they match.

### Saving keys and sign-ins

`credential_store.py` is the only place that reads or writes the saved keys. "None saved" is an answer, a failed read is an
error (`CredentialsUnreadable`): code that saves afterwards must not start from an empty list. Code that only shows or uses
the model goes on with the last known keys. Two parts of Nullion can save at the same time. Code that changes single values
uses `update_credentials`. Code that works on a copy passes it on as it was read (`before`), and only the changes are saved.
`provider`, `api_key`, `model` and `base_url` belong together: the save that chooses another provider sets all four.

### Warnings and errors

`run_user_facing_entrypoint` starts every service and sends warnings and errors to stderr, which is its log file. Code that
catches an error and goes on logs it with `exc_info=True`. Where the error can quote a page, mail or chat, it logs only its
kind and place, as `or_else` does.

## Primary-agent completion

Foreground persistence uses scoped durable writes where the storage contract is
defined. Reminder creation, edits, cancellation and failed-delivery rollback
commit the reminder and its one-off scheduled task together. A revision check
rejects concurrent changes before publishing success in memory. Native reminder
ownership markers also preserve deletion and delivery claims against older full
snapshots; other processes refresh just this inventory before listing or polling.
These commits do not wait for the Python/full-snapshot file locks used while
encoding history and making backups. SQLite still serializes the short writes.

Several processes save to one database. A save first takes over what the others changed, also their tasks and
the current task of each chat (`_merge_tasks` in `runtime_persistence.py`). Each store remembers which tasks it
last read or wrote, so a task that is missing here was either removed here or is new to this process.
A state file in the older JSON format has no such merge of tasks.

The checkpoint audit also covers operator/button cancellation, display-setting
events, memory-use reinforcement, tracker-notice history and generic messaging
finalization. Display settings use a durable conversation write; secondary
history/usage work uses the existing scoped receipt and coalesced background
snapshot owner. Approval and permission transitions retain their synchronous
durability boundary. Pending approval notifications commit only the exact
approval and suspended continuation in one transaction before delivery; Web's
turn binding uses the same commit. Full history snapshots run through the
background coordinator. Failed or timed-out terminal operations retain captured
streams and explicit incomplete-output metadata without claiming success.
Inspection guidance prefers bounded reads and avoids cleanup mutations. On
POSIX, terminal commands own a separate process session; timeout/interruption
kills that session's pipeline descendants and bounds output draining.
Legacy primary state changes in missions, Doctor/admin
operations and approval workflows still use full checkpoints; backup, restore,
update/restart and shutdown snapshots also remain. This is not a claim that all
checkpoint call sites have been converted to incremental writes.

The primary agent owns reasoning, tool use and the final answer. Nullion does not
run a second AI requirements planner, action reviewer, completion grader or
post-execution quality reviewer. Delegated producers follow the same rule.
Grouped results can be composed into one answer, but the composer cannot grade
completed tasks or dispatch another execution cycle.

The normal producer uses the shared reasoning instructions to compare the
request with its evidence, correct its own plan and explain specific limitations.
Usable primary output and valid selected files remain deliverable when other
work is unfinished. No reviewer verdict is required to publish them.

Native runtime checks remain authoritative: principal and workspace ownership,
tool registration and schemas, permissions, consent, approvals, cancellation,
required action receipts, source selection, artifact integrity and final-version
selection, byte-bound content receipts, and actual delivery acknowledgements.
An unavailable local production method whose registered formats do not support
the selected output does not remain an action obligation after an alternative
producer has supplied the complete native file contract. Completion verifies
current producer-owned files, required formats and counts, embedded media and
task-frame obligations before retiring that method. Account actions, consent,
explicit tool obligations and compatible producers remain required. Shared
artifact guidance selects producers by format and asks the primary producer to
measure text, wrap it within panels, and inspect final rendered pixels for
clipping or overlap; metadata alone cannot establish visual quality.
An accepted tool call is not a delivered file. An incomplete producer receipt
remains incomplete; a successful upload does not certify its research. Native failures
retain the authored findings and add a specific missing-receipt notice, rather
than replacing the whole answer. A scheduled run that exhausts its allowance
with a required file still missing can request budget from that native contract,
without a reviewer inventing more work. Approval snapshots retain native media
requirements and recovery receipts while discarding obsolete review authority.

A terminal checkpoint binds the chosen answer to the request, tool evidence and
current file bytes so an adapter cannot restart finished work. Approval and
budget resumptions discard obsolete quality-review state while retaining native
receipts, tool evidence and selected files. For one unambiguous required output,
finalization can close the file obligation directly from the selected native
producer and the file's digest. That binding survives resume and changed bytes
require a newer producer receipt. Other obligations still use their own evidence.
Requested source-file delivery uses validated structured scope and current file
descriptors, not an extra AI plan.
Conditional alert matching remains the task's business logic; it is not a
quality-review pass and continues to distinguish a negative check from failure.
A check of public sources may send one proven match while another finding is open.
A check of mail may do so only when every finding has its proof and some messages
could not be read. The message then names what was not checked. An open finding is
never sent as a match, and unread mail never ends as "nothing found".
A match is whatever the job makes its condition for sending. That can also be something that no longer applies, such as
a concert that is not sold out any more.
A job saved with a `fixed_message`, such as a weekly question that skips holidays, sends exactly these words. It is decided by its
instructions and the time of the run alone, as long as the run plans no finding and reads no source. Every other job, and
one whose instructions changed without setting it again, needs its source.

A scheduled job may do 128 lookups in a run, unless `NULLION_RESEARCH_TOOL_CALLS` is set.
Once its lookups are used up, the next step is the answer, unless a file or an
action is still required. That step sees the key lines of every mail the job read, can
report up to 64 findings and names what was not read.

An alert job can close a goal in three ways: with the proof of a match, as `not_there` (`not_there.py`) if the task asks for a
message when something is missing, or as `nothing_new` (`nothing_new.py`) with the passages that list the current items.

`not_there` needs complete reads, and our code checks that, not the model: each cited search was read to its last page, every hit
shows content or was opened, and no read of that account failed without the same read working later. A website can't close a goal this way, because a read doesn't record whether its list goes on. A mail or
calendar provider that says nothing about further hits counts only when its list is empty, so with hits the check ends as
unconfirmed. The delivery
decision then judges whether the time has passed and whether the search covers the whole period. It says so once for each time
the thing was due, unless the task asks to repeat it. If a later
read of the same account fails, the goal counts as not checked: other proven findings still go out, each as its goal with the pages that prove it or the words of its mail (`_proven_findings_text`), with
a line that names what is open. An incomplete search is never reported as "did not come".

`nothing_new` is refused in a run that is no alert job, after a read of a personal account, without a passage from an
opened page, and while a page that the run planned or tried to open has not been read. The refusal names that page. If the mark comes
with the finished answer and only an unread page or a search without results stands against it (`StaysOpen`), the goal counts as left
pending: the rest of the answer goes out, and the message names the goal under "Couldn’t check".
Such a goal carries `not_checked`, so without a match the check counts as failed and names the closed website, never as "nothing new". The delivery
decision still compares the passages with the messages already sent. If it sees a match there, the run stays unconfirmed. An
empty final text can mean "nothing new" or be a fault. After a check of public pages, the delivery decision judges the pages
then (`_empty_alert_answer`), and a proven match goes out through `_proven_findings_text`. The text of a page is never the message itself. A step that is still open and isn't a finding keeps the run failed.
A message about public pages without a link can be a mere closing sentence, so what was proven is put below it, or
at least its pages. This doesn't touch a job with fixed words.

An answer that was handed in is never lost, in a chat or a job (`agent_turn/held_answer.py`). A check can send it back for more
reading or refuse the proof of one goal, and the request can then end with one closing sentence, a limit, an error or single
passages of a page. `_accept_answer` keeps the last answer that was handed in, also a refused one. `_bring_back_held_answer` in
`completion.py` looks, before anything else, whether the request would end with less, and then ends with the kept answer as if it had been handed in
now. No model is asked again. Goals that were proven later stand below it, and `_with_open_goals` names what is open, also in a reply at a
limit (an alert does it itself). Fulfilment stays with the usual checks, because a step can be missing that no goal names. A last text that the
model only wrote stands alone if it has most of the kept answer's links or numbers and isn't much shorter. Otherwise it stays below the kept
answer, and an alert leaves it out. A refused answer comes back only if at least one finding was proven, and in an alert only once
every refused goal is. Until then an alert goes out with its proven goals and their pages. A report that stopped with open goals, after an error or
over mail, is first composed from what it read. If no model wrote that text (`report_actions_beside_findings`), it gets the kept
answer and the finished actions instead. A text that was composed after the kept answer stands. Requests for a file keep their own ending,
and so do those with an action, unless a limit or an error stopped them.
In a job over mail, a kept answer that is nothing but the private search never comes back (`is_only_a_search`).
Each mail or event in its evidence shows its beginning and its end. If a text doesn't fit, its amounts and dates stand beside
them as exact passages (`amounts_and_dates`), because they often stand in between. If some had to stay out, the row says so
(`more_amounts_or_dates`).
The delivery decision sees the goals and which of them were proven. If all are, the code takes that as settled and the model
gets one short question with three answers (`_PROVEN_CHECK_QUESTION`). If it can't tell, or its answer is missing or unreadable,
the run is no failed check: its message says so and shows the goals, the pages and the words of a mail, never the run's own draft
(`_undecided_alert_text`). A goal whose proof is left out of the decision, such as a mail text with private data, says so
(`proof_shown`). The next run doesn't see such a message as an earlier alert,
and the same one goes out once a day (`_told_today`). So a weaker model can cost a needless message, but never the finished work.

What was finished is never replaced on its way to an app either. A request that only looked at files sends its answer as it is
(`_local_discovery_results_reply` in `chat_operator.py`, for every app). The names of the found files stand in only for a missing answer or
one of Nullion's own fixed texts. A found file that the answer wanted to send is named in it, as not attached.
A plan for a message without files never costs the answer either (`name_files_outside_plan` in `artifacts.py`, for the run, the chat and every app).
Only the attachment lines go, and a reply of nothing but files says what was found and not sent.
A question about files that are too large or too many, and a note that the right version is unclear, go below the answer
(`answer_above_file_note` in `response_fulfillment_contract.py`). In the sent text, a question with numbers takes the answer's own menu and numbers
away, because a number can mean only one menu. Only the sender asks, once it knows the app and its limits.
An alert is sent only when it is proven, so there the note stands alone.

The same holds for every other text that Nullion can write after the run: the output of a command, the text of a page, a list of
search results or mails, "Created the requested ...", "Done — attached ..." and a missing file. `_own_words` in `chat_operator.py`
is the one place that says whether a reply holds an answer, for the chat, the delivery to an app and the web page. With an answer,
its files, the receipt of a real change and the reason for a missing file go below it, and the receipt of a sent mail above it.
A voice message that could not be read is named below the answer too. If nothing else was sent, no answer can know
what was said, so only that note goes out (`only_unread_audio` in `chat_attachments.py`). No separate model call asks back in place of the answer:
whether something is unclear is up to the main model. A receipt with a deletion that was not confirmed goes above as well. A note about a missing file stays until every required file is there.
Without one, the fixed text stands in. `response_sanitizer.py` follows the same rule, and never compares an answer with the
sources word by word to replace it. No field of a tool result can put its own text in the place of an answer. It still replaces raw tool output, a copied mail text and a whole copied page.

A number that picks one of several saved jobs goes through the normal run like every other choice. The chat only adds the job's
saved ID (`_chosen_cron_id`), if the text of the chosen option is exactly the name of one job
in that list. Otherwise no ID is added. With an ID, the run begins with the tools that start a job (`picked_job_registry`), so the model needn't ask for them first. If the model then runs a name that fits several jobs, the picked one is taken. The run then starts the job with the usual permission check, and the lease in `cron_scheduler_state`
prevents a second start. A step that can answer without the model, such as a saved job change, a started job, a new tracker or a
plain read, ends the request through `_confirm` in `agent_turn/native.py`, after the shared check `_open_for_confirmation`.
If the message also asks for something else, the model answers. `_TurnCompletion` adds the receipt of the started job if that
answer doesn't name the job. For a calculation that isn't proven yet, `code_mode` is offered beside the scheduler tools.

A scheduled report over mail remembers which messages it has dealt with. Only message ids and
dates are kept, in `job_mail_memory` of the runtime database, never text. Deleting the job deletes them too. Its searches leave those
messages out and say how many. A message behind a reported item is opened in every run until its
date is over. It counts as reported if the answer rests on it or shares a
day after today with the report, then until that day. Two reports in a row settle a message that they leave out. At most 20 second looks
at messages without a coming day go into one run, so they never take the lookups of new mail. A
message with a day ahead never waits for its second look, and a settled one is opened once more in
the three days before a day that it names. Only written dates count. A cut text or an attachment
leaves the days unknown, and such a message never waits either. A new reply is a new message. Only
a report that arrived counts. An edited job looks at every message again and keeps only the messages behind open dates,
because its search may not reach back to them. Alerts judge every message anew and
keep no such memory.

If a confirmed passage of a message names a day still ahead and the report shows no such day,
the report gets one more line with the sender, the subject and that day. Days that only stand
elsewhere in a message add nothing.

An alert job compares what it found with its own earlier messages (`_cron_prior_delivery_context`). It sees the newest
different ones that fit into `DELIVERED_CHARS`, and how many older ones are missing. The same text sent again counts once, so
messages without news never push out a real alert.

A job may also use 1.5 million model tokens, unless `NULLION_JOB_TOKENS` is set. When a job
reaches its limit of lookups, steps or tokens with work left to do, its findings and files go
out first, as its normal message, and the end of that message names the goals that are still open.
Doctor's card with Continue and Stop comes only if no message arrived. Continue adds one more
portion of the same size and starts from the saved progress. Without an answer the run stays
ended. If the card is not known to have arrived, the run takes its normal failure path, so an
early end is never silent. A check that found nothing to alert about brings no card. A card saved before this rule keeps its 2x, 5x and 10x choices.

A page that can't be opened closes its goal as `blocked` instead, so the run ends without rereading it or asking Continue or
Stop. `failed_page` accepts that after a lasting refusal (such as 403, 404 or a sign-in page) or a second failed try, and never
for a page that opened in the same run. It decides the same way whether the page was alone in its call or
not. A proven match elsewhere is still sent. Otherwise the run is a failed check, never
"nothing new", and Doctor's notice names the website that the blocked goal cites. A run that the
runtime stops after the same failed read twice has no step left to close its goal, so the notice names the pages that failed twice. The same holds if the run also hands in an empty
answer. A page that opens but shows a robot check, a sign-in or a refusal is recorded as read. The delivery decision sees the
opened pages themselves and must leave such a run unconfirmed. Doctor's own rule decides how often: once when the failures start, a
reminder after a week, and again only after a check that worked in between. A report job that runs at most once a day
(`runs_at_most_daily`) gets one notice for each failed run instead. A run that somebody was already told about gets
none (`_run_already_told`): it was called interrupted first, or it was started by hand and its end was shown.

Web terminal history saves carry a typed terminal-reply kind and runtime turn
identity. Runtime import and browser persistence reconcile that one logical reply
atomically even if its rendered caption differs. Other status messages, parts,
follow-ups and conversations keep separate receipts. A real composer send enables
history persistence immediately rather than waiting for startup restoration.

The chat surfaces share routing, tool policy, persistence, and result
presentation. Their transport and rendering code differs, so a passing Web
workflow alone does not prove Telegram, Slack, or Discord delivery.

`voice_messages.py` owns recorded voice messages for Telegram, Slack and Discord. A
message that holds only one becomes the request itself; an uploaded audio file stays
an attachment. A quoted photo or file stays with the request. The understood words go out as their own message beside the work on
the answer, so a mishearing is visible early. That notice never delays or fails the
request, and it stays when the request is stopped or changed.

Telegram persists attachment input identity before dispatch admission and model
work. This receipt is not a completed turn or permission to replay an action.
A reply to a user's media message resolves that exact message's saved input,
or its embedded Telegram media reference when the earlier run was interrupted.
The quoted caption and image anchor context together; unrelated earlier topics
cannot replace the selected media. Bot output files retain the existing receipt
continuation path. Shared image handling derives supported image MIME types from
their bytes, including previously saved uploads with inaccurate transport hints.

Before a planned runtime restart, inspect foreground requests as well as cron
leases. An attachment input receipt without a terminal outcome can represent
work still in admission; an empty cron lease list alone does not prove the
service is idle. Interrupted input remains recoverable without silently replaying
side effects.

## Shared presentation contract

Web, Telegram, Slack and Discord retain their transport renderers for supported
markup, escaping, platform limits and uploads. They do not define independent
workflow style policies. The shared delivery preparation also accepts a typed
message directly. Tests change saved preferences through the real preferences
API, then check chat, scheduler, Doctor and live-tracker delivery, including
platform upload bytes and numeric choices.

A message that Nullion sends on its own starts with an icon and a bold line that names the sender: `SCHEDULED TASK: ...` for a job
(`scheduled_task_delivery_text`), `DOCTOR: ...` for a finding (`notice_message`) and `SYSTEM: ...` for news about Nullion
itself, such as a new phone or a restart (`system_alert`). All three render the one `UserMessage`, so the person's own
settings for emoji and formatting apply, and no sender of such a message writes its heading by hand. Question cards have
their own titles (`approval_display.py`), and messages about an update their own words and icons (`update_text`).

Health-alert status updates and repair requests have separate receipts. Manual
Doctor/Sentinel resolution changes the alert record and explicitly carries
`repair_verified=false`. A requested restart stays unverified until health
evidence confirms recovery; guidance and unsupported commands leave the alert
unchanged. Repeated buttons on closed alerts cannot replay a restart.

The tray owns a lazy synchronous HTTP pool for its instance and serializes
overlapping health/status refreshes. Normal polling reuses a connection across
idle gaps: client expiry is 60 seconds and the standard web launcher uses a
75-second server keepalive timeout. Health failures back off up to a minute.
Connection establishment failures and ambiguous POST response failures remain
distinct; an uncertain restart is not replayed through the CLI.

Codex model variants share a lazy, thread-safe connection-pool owner, rather
than constructing an HTTP client per model call. Request headers and remaining
deadline stay request-local. Closing or discarding the final owner releases
its sockets; ending an incomplete stream still closes that response promptly.
Pool ownership introduces no model calls, routing decisions, or schedule changes.

## Request flow

An amendment received while a task is running updates the linked request.
Publication checks prevent an older response from being delivered after a newer
amendment. A status question does not authorize changing a saved job. A short
cancellation can use the recent verified job receipt; ambiguous candidates need
clarification rather than a guessed deletion.

A request can change a job and start it. The start waits until the change is done, and it runs only when the plan opened
both actions and holds more required actions than changes and starts have completed (`_planned_start_after_change` in
`agent_turn/policy.py`). So a new job never runs just because it was created, and a start never happens twice.
A plan says once whether it reads, starts or changes saved jobs (`scheduler_effect_actions`). If that first choice doesn't fit the plan's own goal, the same
request corrects it (`correctable_action_goals`). Most of these tools ask for no approval by default, so the limits are strict: the action goal was planned
before anything was read, after it only the person's own jobs were read, and nothing was done yet. Otherwise only the person can add an action, and the
model asks with numbered choices. A plan that looks up the job first and names the one action that follows keeps it. Jobs and recoveries never
correct their first choice. Every permission, approval and block is still checked on the call itself.

A message that this relationship check finds separate starts fresh: it gets none of Nullion's earlier answers and no
picks by number (`_starts_a_new_request`). Every message without a linked request also gets a short list of the
person's earlier messages in the chat and the files they sent
(`_earlier_messages_prompt`), each with its local date. Reports of scheduled jobs and approval receipts are not in it, and
neither are files of another person's workspace. A message that points back without a name, such as to a trip or a photo, is resolved from
that list. For a lookup or a new file the likeliest match is taken and named. Changes, costs and messages still ask.

Each chat stays a conversation of its own, but the same person can go on in another one (`other_chats.py`). A message
without a linked request also gets the newest exchanges of that person's other private chats, at most three from the last
48 hours, read from the saved chats without a model call. Once the person has written here again, only what was said
elsewhere since then, or up to an hour before, still counts, so someone who stays in one chat gets nothing extra. The
check of a short message against finished requests learns that the person went on elsewhere (`elsewhere`), so it doesn't
take the message for an older request here. The check of a message with a file, a link or an open task doesn't know it. `users.is_same_persons_private_chat` alone decides whose chat it is. Groups, shared channels and other
people's chats never count, on either side. A reset in one of the two chats is a fresh start, and so is a web chat opened with "New chat"
(`started_anew`). A question, a number or an approval card is answered only in its own chat: for a bare number the model is
told only where the question waits, not its options. Whether a card still waits is read from the approval itself.
Words from another chat never open an account. If the model quotes them for a read instead of the current message
(`quoted_other_chat_request`), the existing check of the account source sees both and decides whether the current message
asks for the same again with another day or person. The read then runs on the current message and its usual permission.
**Limit:** reports of scheduled jobs are left out. A question about one in another chat needs `chat_history_search`.

A new reminder is never confirmed below an answer that another chat was waiting for. The answer or its receipt confirms it, also after
pages were read. Only without any answer Nullion adds one sentence, without an ID or a command (`_new_reminder_text_fallbacks`). It looks
for the reminders of the person's phone app, or of the Slack or Discord channel, as those share one reminder address.

A change to one of several active jobs or reminders is checked before it runs (`agent_turn/saved_items.py`). The model
states how the user pointed to the item (`identified_by`). Unless the message names it, the user replied to a message or
picked a number, the item belongs to the exchange just before, or it is the only active one, nothing is changed and
Nullion asks which one. Turning a job on is compared with the paused jobs. For a deleted reminder the message has to show
its text or time, because it cannot be brought back. One word that only this reminder has is
enough, so an ordinary word can still point to the wrong one if the model also wrongly says that the message names it.
Deleting a job keeps its own confirmation card.

A follow-up that needs a fact which the earlier pages do not give, such as the way to a place, reads a source for it
(`evidence_policy=mixed`) instead of answering from memory.
A public follow-up that reuses a page of the answer before is written by the same whole-page writer as a new question,
so a quote that does not match its source is named below the answer and never removes it.
The chat keeps only the beginning of a long page (`compact_native_page_history`). The whole page stays in memory
(`kept_reads.py`; only a follow-up that pauses for an approval saves it with its other results): 10 minutes if its data gives a price or stock, 30 minutes if it gives a publication
date, 3 days for a PDF, 6 hours otherwise. A follow-up in the same chat gets it in place of the saved piece if it is
the same capture (`with_whole_pages`). Later, or after a restart, it is gone. The page readers then stay available beside the saved
part (`saved_in_part`), so a missing row can be read again.

A command that a plan names as a way to make a file is not required any more once other tools made every file
(`_unused_commands`). A plan with a goal of another kind, such as an action or a calculation, keeps it required,
and so does a scheduled task. An answer without files lets go of it too if a later plan chose other tools instead
and what these read in this run proves every part (`_proven_by_later_plan`).

A bare number that picks a row of a finished result list, not one of the saved options, asks for more than the row:
the model is told to give what the item's own source says beyond it (`_number_picks_a_result`). It gets the reads of
that answer at once, without planning first, if they are files, mails or
calendar windows, all read whole and at most 10 minutes ago, and no file changed since (`_reads_still_current`).
Otherwise it plans as for any other follow-up.

A message sent while a request runs belongs to the newest running request that fits, unless it is a request of its own.
An unclear target is no reason to ask (`settled_without_asking`): if only that one request fits, the effect the model
named applies. With several, also finished ones, or a low confidence, the message waits and gets its own result, so nothing is stopped by a
guess. A new result that builds on the only finished request that fits is linked to it. If other finished requests fit, or the check names nothing that the message would do to another request, it runs on its
own at once. A message that says by itself what it wants never waits, also when it resembles the running one, unless it takes back, corrects or limits something there. Asked with numbered choices are only an unclear wish to stop, a
bare "continue" of a finished request, and a message whose check failed, and these only if several requests run or none.
With exactly one running they belong to it: a stop ends it at once, a "continue" goes on with it, and a message whose
check failed waits for it and changes nothing, also if it was meant as a stop (`/stop` always works). Still asked with one running: a
stop that fits only a finished request, which can have set up a job or a tracker, and the other two if a finished request
that fits waits for an answer or a card (`_waits_for_an_answer`). The question names every running request. A request
that ran beside the question can answer after it, and the number still counts as the answer to the question (`beside`).
A stopped request that is still ending counts as one with the request that took over. The check and the question see a running request
with what it goes on from (`_taken_up_by`), because its own message can be just the number of an option.
The check sees the newest request of each earlier subject in the chat (`other_recent_requests`), not only the last one,
because people move between subjects. When nothing is running and the target is still unclear, nobody is asked at this
point: the request itself gets the recent chat with its files, finds what is meant, and asks only if several things fit.
With nothing running, an unclear wish to stop something still asks. There, a bare "continue" is left to the request in the same way, unless a request that may
be meant, or an earlier step of it, may have changed something or waits for its card. Only the request that asked something can be linked without being named. An older one
has to be named by the message, before anything about it changes. An open question never pulls an unrelated message to a
finished request. A short message is checked in this one place. The check in `_chat_ambiguity_classifier` is left for a
message with a file, a link, a quote or an open task.
A bare continuation links to the last request without asking when nothing is
running, one request fits, and its receipts prove it only read or changed
nothing. A request that sent, booked, or may have changed anything still asks.
The link adds context. It never repeats an action or counts as an approval.
While a question is open, no cancellation token or publication gate is revoked. Choices retain the original message, survive restart, expire,
and cannot cross conversations, resets or explicit replies to another message.
The user picks only the request. The model names the effect with its question,
so a value that replaces an earlier one changes the picked request, and a value
wanted in addition gets its own result after it.
A change to a running request, directly or after the pick, stops it at once
(`RunningWork` in `turn_dispatch_graph.py`); the new turn keeps its completed
reads. Its progress notice ends with a short status that quotes the change and
goes a few seconds later; the changed request shows a notice of its own. This is the same in every chat
app, because `RequestProgressDelivery` hears it from the publication gate.
Once a request has begun to send, book or change something, it is not cut off:
it ends, says what it did, and the change follows. `ToolRegistry.invoke` records
that beginning. New files and browser steps do not count, because a file is the
request's own result and the press guard holds each press that could buy, book,
pay, cancel or send. A confirmed press counts.
Numeric selections resolve locally; plain turns add no relationship model call
or history scan. A selected choice is durably checkpointed even without tools.
A bare number picks only from a list the person really got. If the question how
to show a table replaced an answer, a list at the end of that answer takes no
number. The newest list wins, by arrival and not by the start of its request. A
table question gives the number up to a later list that has it, and to any reply
to a request that began after the question; a quoted reply or a file format
still reaches it (`number_belongs_to_later_reply`). A question that an app adds
below an answer, such as the one about too many files, takes the numbers of that
answer too (`record_shown_reply`, in every app that asks).

Native approval pauses execution, not presentation of completed deliverables.
The shared chat handoff retains current-turn tool receipts and selected files
with the pending action. Telegram renders the existing confirmation card with
the message and attachment; Web renders the same draft and downloadable file.
Sending remains pending and the request is not recorded as fulfilled.
A saved reminder adds its Cancel and Edit time buttons to the reply. The reply can
answer more than the reminder, so its text is never replaced, neither by the card nor
by a button press. Several new reminders get no buttons, because one pair could not say which it changes. `completion.py` takes the marks that this request's reads issued out
of every final text.
`file_search` reads a pattern as a part of the name or as a wildcard. History search
matches words only. Without a match it returns `latest_turns`, an overview of this chat
that is no search result. Turns name the files that came with them, so a photo can be
opened again. `OPEN_DETAIL_GUIDANCE` decides when an open detail is taken as most likely
meant and when Nullion asks first.
It stands beside the question tool on every step of a chat request. `RECENT_REFERENCE_GUIDANCE` says when a
short follow-up may take its subject from the recent chat. A change to a saved job that finds
an empty list ends with the model's answer. Only the changes that are still missing count for this: if the jobs were turned off
and there is no reminder to delete, the answer about the jobs stays. An empty search
or filtered list does not count as empty. If jobs are saved, only the runtime's own line is
shown, because the answer could claim a change that did not happen.
An exact source quote in the selected request ancestry can keep account tools
visible across clarification answers. Account writes can use this continuation
only when their registered metadata requires native approval. This restores the
draft review handoff; it grants no permission and does not enable unguarded
writes, unrelated-history sources or cancelled request ancestry.

Shell producers declare `terminal_exec.output_paths` for generated files. Exact
paths are validated and snapshotted before execution, then staged into the
principal's artifact storage only when created or changed. This avoids relying
on a bounded home-directory scan or parsing stdout as proof of file delivery.
Existing files, escaped roots, missing outputs and unchanged files are not
promoted by a declaration. Dedicated artifact producers remain preferred.

## Three kinds of background work

| Work | Runtime path | State |
| --- | --- | --- |
| Conversation task | Turn orchestration and optional scoped mini-agents | Task/frame/turn state |
| Recurring scheduled task | Cron scheduler and full saved task execution | Recurring job, run, delivery and Doctor records |
| Temporary live tracker | Prepared observation → typed/semantic comparison → bounded outbox | Probe, baseline, deadline, lease, outcome and delivery state |

Live trackers do not create synthetic cron jobs. The Web service owns their
worker; adapter-created trackers share the same instance database. Structured
polls do not call the agent model. Optional semantic evaluation has no tools
and requires evidence from the current observations. See
[Live tracking](live-tracking.md) for limits and failure behavior.
Before the app saves a prepared tracker with a page recipe, `trial_read` reads its
sources through the same code as a check. Presses in a saved recipe run only in a
check, with the `view` watch of `press_guard`: it takes no confirmation and stops
forms, other links, new windows and sending requests, but not a GET or a WebSocket.
New agent/API trackers default to `stop_after_match=false`: each new matching
check gets its own durable outbox identity and the tracker stays active until
the deadline. Snapshot/structured conditions re-arm against the previous check,
while record-based monitors retain durable identity deduplication. Explicit and
legacy one-shot jobs retain their first-match behavior. A new one-shot tracker whose
condition is already met isn't started: `create_live_tracker` returns `already_met` with
the current result. That proves the action and its preparation (`trackers_already_met`),
and the reply gives the current result. Expiration renewal and
three-failure pauses remain independent of match delivery.

`tracker_cart_step.py` alone owns what a tracker does after a match, and that is only a
cart. Its record is a table of its own. The match releases it in the same transaction as
the alert, `started` is saved before the website worker runs, and no state after that leads
back. A run that was cut off ends as `unclear`. The step runs through
`invoke_tool_with_boundary_policy` like a tool call in a chat, so approvals and the press
guard are the same. This is a start of the worker with nobody present, so a missing
permission ends the step: it never leaves an approval card, which would start the try outside
its record. A step needs an exact quote of a message the person wrote in this chat, and that
whole message is shown to them. `live_tracker_cart_messages` keeps which messages led to a try,
so the same words never start a second one, also for another tracker or after a deletion. A yes
counts only from a later chat turn, told apart by the turn and not by the run, and only if the
answer before it showed this very question. `live_tracking_choices.py` reads its number before any
model runs, unless a newer card or notice can take that number. A yes in words comes through
`cart_step_confirmed` and follows the same rule: below any newer numbered list or open approval it
doesn't count, and the question is shown again. It never allows the press of a button like "Buy tickets".
The question is the only numbered list of its answer: other lists get bullets, and no menu stands beside it. The worker gets
the item, never the message, the page or the match. "In the cart" is said only if a quote from the
worker's last page proves it. `_action_receipt(must_say=...)` keeps its limits and
questions in every answer.

`tracker_order.py` alone owns the order after that cart. Its record is a table of its own. A
website visit finds the last page, `order_page.py` in the browser plugin reads it in a tab that
the tracker process keeps, and the person gets a card. The model names the places of the total, the
item and the rest, and code proves each against the page. The number is read before any model runs
and saved, because the chat can run in another process than the tab. The tracker process saves
"started" before the press, and an offer of an earlier process is void. `press_guard.py` holds the
press unless everything on the card still reads the same. Limits set ahead (`limits` in the same
table) skip only the card. They need the owner's number below the question that lists them, sent after it could be read
(`TurnDispatchDecision.came_at`). Code compares count, currency, total, time and higher amounts. A model
judges each unwanted thing, any extra that is selected and the text of a box on its own, and only a clear answer passes.
Every amount on the page has to be the total or a named part of it, and before the press no amount of the page may have changed.
The start of the order uses the permission up in the same transaction. This is the one place where a run without
a chat turn makes the last press. Scheduled jobs never do.

### One result for every app

Whatever Nullion sends on its own is stored once and shown in every app its person uses: job reports with their files,
reminders, tracker alerts and notices about jobs. `app_deliveries.py` is the only owner of that. A sender first delivers
as always, with all its checks, and then calls `AppDeliveries.share` with what it sent and what became of it.

- **One stored result, one state per app.** Text and files are prepared once. Every app gets exactly these. No app has its
  own version, and no sender keeps its own list of apps.
  This also holds for a job somebody starts by hand. The chat it was started in gets its result first, also if the job
  normally reports to another app. A private Discord chat gets it with the other apps, because it only names the person
  and not where to send. A quick job waits with its result until the answer that announces it is out
  (`wait_for_this_answer`), for two minutes at most. A stop ends that wait.
- **Only the person's own apps.** `apps_of_person` decides. A group, a channel and another person never get a copy. Members
  have no web chat. An app that was disconnected meanwhile gets nothing.
- **Once.** The state changes to `sending` before a send. After a restart or an unclear answer it is `unconfirmed` and is
  never sent again. Only saving in the web chat is repeated, because its receipt makes that safe.
- **An app that can't be reached catches up**, for three days, with longer and longer pauses. A late message says from when
  it is. A job counts as delivered as soon as one app has the result. If nobody has it, the job fails as before. The web
  app counts only while it runs (`web_is_there`). Without it, the process that sends reminders brings what is missing.
- **One sender at a time.** Whoever stores a result for an unreachable first app holds it until its own tries are over,
  for at most ten minutes. Once a result is stored, an error never makes its sender send it too.
- **Files stay as they were.** While an app waits, a private copy is kept below the artifact folder of the person. If an app
  can't take the files, its message names them and says where they are.
- **No second archive.** Once no app waits, the text and the copies go. The first line and the file names stay for 30 days
  for open pages. Deleting a chat removes these too, and an app that still waits then gets nothing.
- **Answers.** A tracker's question counts only in the chat of the tracker, so its copies say where to answer. A card
  answered in one app is closed in the others: the web app reads its state, and `close_answered_cards` edits Telegram's.
  A tapped card is forgotten only after Telegram has changed it. Whether a card is still open is read from the database.
- **Running jobs.** A job started by hand shows in every app that it runs, and its result takes the place of that line.
  The `runs` table is the state: the job's program renews its row every few seconds and removes it at the end, so a
  crash ends it too. The web app and the phone app read it (`running_in`), a phone also for jobs started on it. Telegram
  gets a message, which `close_answered_cards` deletes. Slack and Discord get only the result. The setting for task
  cards switches the line off in all of them. Without a result, the closing line goes to every app as a notice.
  A result counts as soon as it stands in the chat, also if its records have to wait for a busy database
  (`web_cron_publication.SHOWN`). Writing these later shows or shares nothing again.
- **Alerts.** `delivery_alert` tells open pages about each result in a web chat, also when another chat is open, and only
  once that chat has it. The phone app has its own alerts.
  `GET /api/deliveries/arrived?after=` returns what came while they were away.
  It goes by the order in which results were stored. If the history was busy and a newer report was seen first, a page that
  was closed gets no note about the older one. The report itself is in the chat.

"Run now" answers only in the chat that asked, like any other answer. A new app needs an entry in `apps_of_person` and a
way to send in `AppDeliveries._send`, nothing else.

**Limit:** cards that Telegram shows as the answer to a message there are not closed when they are answered elsewhere.

## The phone app

A person's phone talks to the Nullion on their computer. The app is a web page on the home screen. A small server at
Cloudflare (`phone_server/worker.js`) hands out that page and lets phone and computer find each other. People set
it up in their own Cloudflare account (`phone_own_server.py`). A shared one for everyone is prepared, but closed
(`SHARED_PHONE_SERVER_IS_OPEN` in `config.py`).

- **The way of a message.** Phone and computer agree on a key when a code is scanned or a link is opened. After that they
  connect directly (WebRTC). Without a direct way the same messages go sealed through the server, within a daily limit. The
  server sees addresses and sizes. It can't read messages, but whoever controls it could hand out another page. Settings says so.
- **Who.** Each phone belongs to one person. `phone_app.py` checks that person with every message, and drops the phone when
  it was removed or the person may no longer use Nullion. A member's phone gets that member's chats and requests only.
- **Connecting somebody who isn't here.** The admin makes a link for one member. It works once and for a day, a newer one or
  "Cancel" ends it. Only the home screen app uses it by itself, so a preview or a browser that loads the page leaves it alone.
  The phone keeps its keys with the link until the computer has confirmed them, so a lost answer doesn't cost the link.
  When it was used, every app of the admin gets a message (`app_deliveries`), until one surely has it.
- **Chats.** A person has one present chat, named by `PhoneStore.current_chat`: `phone:<person>`, later
  `phone:<person>:chat:<id>`. `users.parse_messaging_chat` is the one place that reads these names. Reminders, reports and
  results go to the present chat. "New chat" archives it like the web app does, once nothing runs in it.
- **History.** `phone_history.py` lists, searches and opens the person's own private chats of every app. `may_read` decides
  that by person, not by workspace, because two members can share one. The messages come page by page (`message_page`).
- **Files.** A file from the phone comes in parts and goes on where it stopped. It becomes an ordinary attachment when its
  message arrives (`save_messaging_attachment`), and until then it waits in a folder of that phone, for a day at most.
  Photos are made into JPEG pictures on the phone, which also removes where they were taken.
- **Location.** It is read after a tap and belongs to one message, like a location shared in Telegram.
- **Requests for an OK.** `phone_chat._decisions` turns the shared choices of a request into the commands of the chat, so
  only commands that a person could type are ever run. A member sees requests about more work on their own question only.
- **The end of the chat stays on the phone**, the text of the last 30 messages, so that it shows before there is a connection.
  The computer's list takes its place at every connection. Open requests for an OK are kept with it, so nothing jumps when
  the computer answers, but their buttons wait for the connection. Files aren't kept. The phone deletes the copy when it's paired
  anew or learns that it was removed, and shows it only for the pairing it came from.
- **Old requests** wait behind one line at the end of the chat. A request opens by itself when it's new to this phone, when
  this chat asked for it, or while nothing was said after it. An alert about a request leads to it.
- **The beginning of an answer stays** while the computer works on the request, also when Nullion takes it back and writes
  another one (`take_back_reply`). It goes when the saved answer comes, or when the computer's list shows that the work is over.
- **Files up to 4 MB come by themselves** when they get near the screen, larger ones after a tap. The page keeps at most 40
  files or 80 MB, only while it's open.
- **Files open in the app.** PDF pages are drawn by the computer and come as pictures, one by one, because an iPhone shows only
  the first page of a PDF inside an app. An HTML file goes into `/frame`, a page with headers of its own: scripts of the file,
  its forms and every request to the network are off, and it has no access to the app. The one script there is ours and is
  named by its fingerprint in `_headers`. It first takes out what could still tell somebody that the file was opened, and
  links without a full address. A link opens outside, and only after a tap. Each PDF page is drawn by a program of its own
  that ends after 10 seconds or 700 MB, so a broken file holds up nothing else.
- **The connection's packages** come with every installation and update: `phone_libraries.py` fetches exact versions when
  Nullion starts and they are missing, about 2 MB, also while the phone app is off. It checks their fingerprints each time
  the phone app starts. They aren't in `requirements.in`, because pip would add a large video package that isn't used.

- **What the server may use.** A connection that the computer hasn't accepted may send three small envelopes, and has a
  count of its own, so strangers can't use up the room of a person. All rooms together have one daily total (`DAILY_TOTAL`),
  well below what Cloudflare's free plan allows. No network gets more than about a twentieth of it, and no IPv6 /48 more than a
  fifth. These counts are saved for one day under names made with a key of that day, never with an address. When the total is
  reached, new connections are told so and direct ones go on. Attempts that are turned away still are requests at
  Cloudflare, and this limit doesn't cover them. A person's own server has no such total. It serves one room only.

- **Voice messages.** `voice.js` records after a tap, at most five minutes, and turns the microphone off when the app is
  left or another page opens. The sound is only in memory. It goes to the computer like a file. `phone_voice.py` takes only
  MP4, WebM or Ogg, at most 8 MB and five minutes, one message at a time, and gives it to `voice_messages.py`, which turns it
  into words. With a speech provider set up, the sound goes to that provider; otherwise it stays on the computer. Nullion
  keeps only the words. The phone hears `got` once they are saved, and keeps the sound until then. Copies that a crash left
  behind (`phone-sounds`) go when the phone app starts, and those older than an hour whenever Nullion starts or the phone app
  is switched off. If sending or the transcription fails, the message stays in the phone's memory with "Try again" and
  "Throw away" (`unheard`), which also deletes what had already arrived (`drop`). Parts whose message never came go once
  they are older than a day: regularly while the phone app runs, otherwise when it is switched off or Nullion starts. The button is there only if the computer says that it can hear (`voice`):
  that takes ffmpeg and a working transcription.
- **Text.** `inline` in `app.js` turns signs such as `_` and `**` into elements, never into HTML. `emphasize` in
  `web_app.py` follows the same rules for the web app, after the text was escaped.
  Web addresses, phone numbers (`tel:`) and mail addresses (`mailto:`, without a prepared text) can be links, nothing else.
- **Times.** Every message shows when it was written or arrived, in the phone's own time zone. The style sheet draws it
  (`data-time`), so it isn't copied with the words.
- **Commands.** The computer sends the ones that work for this person, from the one list in `operator_commands.py`. A tap
  only writes a command into the field. Sending it is a second tap, because some change or delete something.
- **A reply to one message** works the same in the phone app and the web app. The app sends only the ID of the message.
  `reply_to.py` takes its words, its request and its files from the saved chat, so it can be of any age, and an ID of another
  chat finds nothing. From there on it is the `reply_context` that Telegram uses too. The page offers it only when the
  computer says that it knows replies (`can_reply`).
- **Look and movement.** It follows Apple's Human Interface Guidelines. The values are at the top of `app.css`:
  - Layers differ in brightness, not by lines. The chat lies lowest, cards one step above it, what can be tapped in a card
    one more, and the bars at the top and bottom hold the chat. What opens over something is brighter in dark mode.
  - Cards, bubbles, pictures and tables have one radius of 16 pixels, buttons 12. What lies inside is never rounder than
    what holds it.
  - Whatever can be tapped has 44 by 44 pixels, and changes its color while it is pressed. One or two filled blue buttons per view.
  - Text keeps a contrast of at least 4.5 to 1 in both looks.
  - Movement is short (a quarter of a second). Pages and what opens from below leave the way they came.
    Messages glide to their place, and buttons give way a little. `motion.js` does this. It only shows what has already
    happened, so nothing waits for it. With Reduce Motion nothing moves by itself, a page still follows a finger.
  - The chat stays where the person reads. Notices lie over it, and pictures keep their room.

Browser tools never open the page of the phone app (`own_pages.py`): in a paired browser it speaks for the person.

## Ownership and durability

Principals, workspaces, source permissions, chat destinations, approvals, and
resource handles remain separate. Durable state belongs to the instance's
SQLite checkpoint. Model/provider calls and chat transports are external
boundaries; retries do not establish successful delivery by themselves.

A live match stops its source checks and creates an outbox notice. Claims,
leases, current-state checks, and bounded retry deadlines suppress late work.
A remote transport can still have ambiguous send outcomes during a crash; this
is not an absolute exactly-once guarantee across third-party systems.

## Linked source context and history reads

A chat search lists each turn once. When the result is too long for the model,
lower ranked replies are shortened before any turn is left out, and their links
stay. A link from the saved chat may be given again, marked as not opened.

An answer only links addresses that a tool showed. When the writer shortens a long one, `_seen_in_full` puts the seen address
back, if it is the only one that fits. Any other unknown link goes, and its words stay.

A linked turn can reuse verified observations from its selected parent, gather
fresh observations, or combine both. If the initial scope is undecided, the
running turn can select an evidence policy through its existing scope tool.
The main model starts without a separate scope decision before it. It sees the
message, links, files, the waiting request and earlier results as reference, and
selects its tools and the evidence policy itself. That also holds for a named file that exists, a quoted report of a job
and media inside a requested file. Finding the file is reference only: an existing file counts as the file to send when the
scope of the main model asks for it (`source_artifact_delivery_requested`). If that plan also requires a tool that makes
the same format from nothing, that tool stays closed unless the plan has an artifact goal for each of the two files. A tool that
requires an `input_path`, such as `pdf_edit`, changes that file and makes no second one, so it stays open. The result of the
scope request says so. Only file formats named beside
a link or file, or several at once, are settled first, because the turn must
deliver every requested format; that wait is in the timing record
(`tool_scope_decision_start`, `tool_scope_decision_done`).
A message that continues an answer made from public pages alone
(`earlier_web_answer_registry`) has those pages in its first model step, and `request_tool_scope` for new reading and any other tool,
with the usual approvals. A plan for `fresh` pages replaces the earlier ones.
If that answer left parts open, the step also has its open outcomes; this needs
an answer made without clicks or programs. The saved scope
receipt of a finished turn also has the final state of each part
(`terminal_request_outcomes`), so an answered part is not handed on as open. A question that stayed open is handed to later follow-ups of
the same chain as `earlier_open_parts` until an answer proves it. It requires
nothing there, so a different question can finish without it.
The planning form goes along with every model call. Once a turn has selected
tools and neither selected nor used any for the web, the form leaves out the
list plan, which is meant for finds on the web. Selecting the web brings it back,
and the plan can then be added to an open goal by repeating its ID.
Historical observations retain their timestamp and original receipt. Browser
compaction can omit rows while preserving their native indexes and exact
citation references. File verification binds a selected final attachment to
its native producer or to the authorized saved file version.
A file that a saved turn sent, of any format and from any turn such as a job's result, counts as that version if it was not
written again since (`_with_versions_sent_then`). That goes by the file's time, so a copy that keeps an old time is not noticed. When the person asks for it and the model cites its path for the file goal,
`bind_cited_saved_file` attaches it, wherever the model read the path. From the plan on, the model is told to give the findings of the answer that the file came with.
In a chat, facts are settled before the file is written, so that it is written once. While a planned fact and the file are both open
and something was read, `_check_before_writing` leaves the file tools out of the offer, for three model calls at most and never after
a reply that brought no result. The tools stay in scope, so a program may still write. Jobs keep their own order.
While a finished file is the only thing left open, `_current_attachment_for_summary` tells the model, in chats and in jobs, that the
finalizer closes this goal, so no step is spent on it. The note never ends the run by itself: steps without a goal of their own,
such as saving numbers for the next run, still come first.

Uploaded source descriptors are recorded before model work and retained only on
the selected request ancestry. In-flight amendments can reuse the source even
when their predecessor was superseded before publishing a reply. Independent
requests, conversation resets, cancelled branches, and other conversations do not
inherit those uploads. Missing files are marked unavailable rather than silently
removed from the request.

Scope selection also receives a bounded view of the selected request ancestors,
including in-flight inputs superseded by an amendment. Its cache key includes
that context. Request text and uploads use the same lineage traversal and stop
at cancelled branches, session resets, or conversation boundaries. A supplied
URL remains source context for the original mission. A `live_research` scope
cannot finish with only a navigation receipt.

Explicitly selected tools can expose one hop of declared read continuations as
optional tools. This follows tool metadata, adds no classifier calls, and does
not make those tools mandatory. Write continuations are not added; each tool's
source-consent, visual-capture, boundary, and approval checks still apply. Native
search stays available as a research alternative when declared by browser tools.
Registered read tools tagged `public_source_discovery` are also available for an
explicit URL or a selected web scope when no exact entry tool was chosen. This
availability does not invoke the tool or bypass source consent.
A required `file_download` is also a web source entry. Acquiring an archive or
document for inspection does not additionally require browser navigation to its
download URL; the download, content inspection, and final deliverable still need
their own successful receipts.

Connector app inventories retain their provenance in scope discovery and cached
prompt context. An installed reference catalogue advertises supported routes
(`app_inventory_kind: supported_catalogue`); it does not establish connected
accounts or authorize reads. Account choices require user selection or verified
connection evidence. Existing read tools can inspect an unambiguous requested
source through normal permissions.

`connector_mcp.call_mcp` owns the MCP protocol. It finds the server's protocol
version, opens and reopens sessions, and repeats a message only when the server
refused it before doing anything. The model sends only the message it means.
An error inside an accepted MCP answer is a failed tool result, with the
server's own reason. A sent action without an answer has an unknown outcome and
is never repeated by itself.

Running an MCP tool asks for that tool and its exact input. "Always allow"
covers the tool with any input. A separate choice covers every tool of that
connection, also ones it adds later, for the person who asked. Both are named
after the saved connection and its address (`connector_mcp.service_key`), never
after a name in the request, so they end when the connection is removed or gets
another address. `connection_setup.end_permissions` compares the list before and
after every save. No pattern reaches either permission, and a rule that allows
everything doesn't either. A saved permission from before is carried over only
if it belongs to exactly one connection. `carry_over_tool_permissions` does this
at every start, and can be deleted once no version with the old names is in use.

Cards with named choices (`has_numbered_choices`) show the same numbers in every
chat, and `approval_decisions.card_modes` holds the decision behind each number.
Calendar changes, tools of connections and the cards that only Strict asks for are
such cards. The phone app shows the same choices as buttons.
`mcp_input` writes what a tool's card says about the input: every field on a line
of its own, long values by kind, size and first words. "Show all" reads the
paused request and shows it only if it is exactly what the card asks about. Only
the tool's name and arguments are sent, because only they are shown.

A scheduled job that waited for a card continues as that job
(`approval_resume.resumed_job_flow`). It keeps its duties, such as a file it
owes, but no earlier permission. An answer of a connected service may only say
what it offers, so it doesn't end the reading before a report is written.

The first planning step hears which services the person connected
(`connected_services_note`): their names and the names of their tools, but
nothing else a server says about itself. It holds at most 12 services of this
person and 800 characters of tool names. Nobody sees the services of someone
else. `connectors_to_name` decides what any text for the model may name unasked, and that is nothing in a chat that others
can read. A connection that the person names there can still be used. It needs no model call, and a changed
list counts from the next message on. Limits apply after the choice by person,
never before.

A service connected by its own address is reached only there. Another address is
corrected before anyone is asked. Replies never show IDs of Nullion's own steps
or sources (`internal_ids`).

Connecting and listing
ask nothing, but only at the saved address of the connection. The same body at
any other address is an ordinary write.

A person hears of and uses only their own connections and shared ones. A
connection found in the environment stays off once a saved one with its key is
switched off, and stays removed once a person removed it.

A completed, grounded public-source answer does not restart browser work merely
because a tool advertises optional continuations or the request includes a URL.
Explicit unfinished source contracts, known material failures, approvals,
iteration limits, required tools, and pending generated files still prevent that
completion shortcut. Search snippets do not become proof of a full-page read.

Approved reads resume answer synthesis rather than publishing an intermediate
tool receipt as the final answer. Pending batches retain tool-call ids, arguments,
and completed receipts, so the resumed batch can reuse an earlier completed action
without executing it again. Matching applies only to the captured pending batch;
new calls still pass ordinary policy and approval checks. Approved write receipts
retain their direct delivery path.

History search returns bounded excerpts with explicit truncation metadata. The
same tool accepts `read_turn_id`, `start_char`, and `max_chars` to read a selected
saved reply in exact character windows, including material and citations beyond
the search excerpt. Reads retain workspace authorization and do not generate or
deliver files. Saved assistant prose remains reference material rather than
independent verification of external facts. An exact read avoids repeating the
discovery workflow; it does not suppress a recorded material-completion failure.

## Compact tool contracts

A tool may opt selected scalar schema properties into discovery with `ToolSpec.discovery_parameters`. Both compact chat awareness and full capability context project those values from the registered input schema, including interval and duration bounds. Tool names alone do not establish unsupported limits. Discovery remains metadata-only and cached by registry revision; changing schema or discovery metadata invalidates the corresponding stable context. A missing user-selected lifetime requires clarification before tracker creation.

Live observation setup records a bounded admission receipt for each exact source
read, independently of model-context compaction. Oversized reads retain their
rejection reason instead of becoming indistinguishable from untested probes.
The model receives the exact prepared tool arguments and can narrow and recheck
an inadmissible source. Setup and polling share the same Unicode-preserving size
budget. Source-region precondition errors keep the existing tool scope while
inspection repairs the selector. A verified successful read clears only that
tool and browser session's consecutive precondition failures; unrelated reads
and source transport failure budgets do not reset them.

Semantic collection polling persists bounded identity hashes from adapter-owned
`source_record_collections[].change_identity_fields` metadata in the tracker
payload. Each evaluation receives current record pointers with baseline/seen/new
facts derived from that durable state. No source prose or vendor-specific path
selects temporal behavior. Only resolved observations commit the seen identities;
source errors and incomplete-scope decisions preserve the previous baseline.
The existing per-observation and evaluator packet budgets remain enforced.

## Chat layout and Telegram serialization

Chat clients wrap prose to the viewport. Scheduled-report presentation must not
insert fixed-column wraps, infer a heading from prose followed by prose, or add
paragraph gaps between consecutive continuation lines. Keep explicit list,
paragraph, code, and artifact boundaries intact on repeated delivery passes.
Generated scheduled-task headers are idempotent for Unicode and symbol-only job
names as well as Latin names, including when a platform adapter wraps a report
that the shared delivery workflow already formatted.

The shared research formatter uses Mistune to serialize citation destinations
and preserve descriptive link labels. When one result cites several pages of the
same site, only one link is named after the site. Each other page keeps its own link,
beside the fact it supports and named after that detail. Beside a summary or the kind of thing asked
for, the link has the page's own title, because those labels say nothing about a page. In a list, an item's own page is
the one link of its site, opened or not, and only an unsure detail keeps another page there. The item's own page always stands first:
its price can come from the page of another item. Its official website, if nobody opened it, stays behind the page that was read. The results page of any search engine that Nullion
uses only led to the sources, so neither a list nor a written answer links it as one. In a written answer, sentences link each page once. A missing field that applies to every
result is reported once. Fields missing from an individual result stay with
that result. Platform renderers consume the same report.

Telegram uses the shipped Mistune inline parser with an allowlisted HTML
renderer. It supports emphasis across a single soft line break, nested emphasis,
formatted link labels, quotations, and literal code. Code entities stay outside
emphasis, link, and quotation entities to satisfy Telegram's nesting rules.
No classification or extra model call is needed for formatting.

The line about a running request is smaller than an answer everywhere. Each app uses its own small style: Telegram a footer
in subscript (`TelegramStatusLine` in `telegram_transport.py`), Slack a context block, Discord subtext, and the web chat and
the phone app their stylesheets. In the first three it has no icon. Telegram has small text only in rich messages. If it refuses one, the line
is an ordinary message. After an unclear failure there is no second attempt, because the first message may have arrived.

Render before splitting: `format_telegram_chunks` closes and reopens formatting
spans at message boundaries without splitting HTML tags or entities. Budgets are
conservative UTF-16 units, including serialized markup. Foreground and scheduled
replies use the same chunker. An oversized attachment caption is delivered in
full as separate messages rather than truncated; the attachment bytes remain
unchanged. Formatting fallback sends readable plain text without a diagnostic
wrapper or newly exposed Markdown delimiters.

Delivery formatting must preserve numeric facts. Collapsed numbered-list repair
requires an anchored, consecutive enumeration, and orphaned-list renumbering
requires one contiguous ascending list. Ordinary prose dates, amounts,
measurements, and separated references cannot be treated as options. This
syntax-based transformation is language independent and remains outside product
intent routing.

Saved execution setup has a separate 30-second model deadline; the existing
short source-scope path retains its five-second deadline. The resolver receives
a valid JSON schema, and successful saved contracts remain cached against task,
connection permissions and registered writes. An attempted but failed setup
returns a typed failure before source work. It must not silently become a
read-only grant or trigger producer/recovery calls with requested writes missing.
Preflight diagnostics include validity and safe failure categories, never raw
provider exceptions or connection records.

`workflow_reasoning.py` supplies one provider-independent reasoning contract to
existing chat, orchestration, planning and delegated-agent calls. It asks the
model to establish the whole requested outcome from current context and selected
references, check premises and constraints, correct its own plan, and compare
what was requested with what the final answer and files actually deliver.
Conflicting dates, targets or preferences require a specific correction or a
numbered question; the model cannot silently replace the user's target or grant
itself account access. These instructions improve model behavior; they do not
prove correctness by themselves.

Missing required tool arguments also return a typed `correct_arguments` result
before a handler runs, including the missing fields and their registered schemas.
Retry accounting distinguishes adapter-declared validation categories: correcting
one category and reaching a different check is progress, while changing argument
values or error prose cannot reset the same-failure limit. Global turn budgets
and the live tracker's three-failure pause remain separate limits.

This does not run a full agent on each live-tracker poll. Polling retains its
bounded observation/evaluation/repair contracts; setup and user-requested changes
receive the shared request checks. Model assessment can still miss an error;
structural validation, permissions, evidence binding and delivery receipts remain
independent requirements. Native weather resolution also preserves a requested
postal area: when geocoding returns a parent locality covering several codes,
it obtains a matching structured postal result before using its coordinates.
An unresolved area is a location failure, rather than a silently substituted
city forecast.

## The look of the web app and the window

`assets/theme.css` is the only place with colors, corners, shadows and text sizes. `web_theme.py` turns it into plain CSS
for the web app and for the loading page of the Mac window. A screen uses the names from that file and never a color of
its own, so light and dark always change together. The choice of light, dark or automatic stays in the browser's storage,
because it belongs to a screen and not to a person.

The menu on the left opens one part at a time in the side panel (`openPanel`). On a phone the same menu slides in and the
panel fills the screen.

The numbered options of an answer are saved with its turn. The page asks for them with the finished answer and with the
restored history (`_open_choices`), and makes that list clickable until the next message is sent. A click sends the
number, exactly like typing it. The page never guesses options from the text.

## Search coverage and stopping decisions

Search works with any search setting. A selected search API needs its key. Without one, and with
the browser setting, searches are result pages opened by `browser_read_pages`. With one, they go
through `web_search`, and each failure has one owner:

| What happens | Who handles it |
| --- | --- |
| The API refuses, stalls, sends something unreadable, finds nothing, or ignores a `site:` limit | `providers._search_with_free_engines` asks the free engines. After a refusal, a server error or a timeout, it does not ask that API again in the same request. The API gets half of the search's time. |
| The free engines fail too | `discovery._browser_takeover` opens browser result pages, once |
| The plan leaves out or misnames an optional detail, such as whether a list is open | Its searches still run, as many as the read limit allows (`_initial_public_discovery_queries`, `_public_discovery_outcomes`). Only a plan with its own assigned pages keeps to those |
| A plan names only pages, and none of them can be read | `_search_after_dead_pages` starts the first search, for what the plan calls the open question. An address in a plan can be a guess. A page that the user named is never replaced |
| No other step takes on the searches or pages of a new plan, such as when it also needs another tool, an action or a file | `_remaining_planned_read` runs them right after the plan, or notes the reason in `planned_reads_skipped`. Only a page that the person's own words name comes before the searches (`_supplied_pages`): not a link of an earlier answer, and not a page of an earlier message that was opened then (`opened_links`), unless it is named again. Only a page that `browser_read_pages` opened counts there. What does not fit the first batch is noted there too. When they run as `browser_read_pages`, the pages they find are opened like those of any plan (`public_reads_stay_open`). Results of `web_search` are not. It never ends the research, and the model keeps every tool with its approvals. Pages saved from an earlier question join such a plan as `mixed` and never replace it |
| A follow-up continues a question whose answer left something open | The new plan decides. A reading goal that it names again by ID stays required, any other stays as context (`_settle_carried_goals`). A list may change its form under the same ID, such as when a pick narrows it (`_changed_carried_goals`). This holds only for the first plan of a message (a day that was only taken over can be corrected once by a later one), and new words alone keep every check. The day, named sources, number and format of the earlier list still hold when the new form does not mention them (`_keep_unmentioned_limits`). Open actions and files always stay required |
| One browser engine refuses, finds nothing, or lists mostly home pages | `_settle_planned_reads` moves those searches to the next engine and opens the plan's `backup_public_pages` beside them |
| Some results of a search cannot be read | The unread `backup_public_pages` open beside the item links. The next engine is asked beside them only for a search without enough readable results: for a list, one that lost at least half of the results its engine redirects to, and for a question without a list, one with no readable result, or with only one when no backup page is left. A redirect that stayed at its own address showed a check, so it is not a readable result (`_searches_with_unread_results`). When a replacement would open, results whose redirect was still blank open again first, once and with the same question, unless no result of that call opened (`_blank_results_read`) |
| Every browser engine refuses, or none is left | The `backup_public_pages` that are still unread are opened, once |
| No search answered, nothing else was found, and every part of the request needed the search | Research ends with `public_search_unavailable`, and the model step says so without another model call |

A key saved for a provider that is not selected is never used, because it can cost money.

`search_key_tip` in `web_research_policy.py` decides on the tip about a search API key, and
`_finished_response` in `messaging_turn_graph.py` puts it below the chat answer. It shows when an engine
answered a search of the turn with HTTP 429, or two engines showed no result, and none answered one, or when the selected search API has no
key and the browser was used. It needs no model call. Only the admin's own chat gets it, never a scheduled
job, and at most once in 14 days across all processes (table `setup_tips`). The switch
`NULLION_SETUP_TIPS_ENABLED` turns it off. An answer that was streamed to the screen gets no tip,
because it is already complete there.

The first search on each engine goes out alone, and the engine's other searches wait up to 6 seconds
for it. After a 429 they are not sent. A refused search then goes to the engine that `untried_search_page` in
`browser_config.py` picks, on the planned route and when the model opened the search itself.

A web chat plan that may search has to fill in `backup_public_pages` and `named_site_search_pages`, or
state that they are empty. A plan without them is still accepted. Backup pages take only the reads that
the engine's searches and the wanted items leave over (`_next_search_read`). An official source comes first among them. When the
results are opened, they fill the free places of that same call, unless the user named the websites. What they list is not followed again,
so they never add a step. Once the results are read, that call waits only a few seconds more for them (`pages_beside_results`).
Among the links of a list, one whose card or address gives only days after the requested ones is opened last (`rank_listing_links`). An earlier start
can be a run, and a day in an address that has passed can be the date of an article, so they change nothing. A planned query never joins alternatives.

`lists_home_pages` in `search_coverage.py` is the only judge of useless results: more than half of the
links on every result page lead to a site's home page. It uses no words, so it works in any language. It
only adds sources and never drops a result.

When the user names websites, the plan's `named_site_search_pages` open beside the engine searches.
What such a page or a backup page lists is read together with the engine's results, in one call built by
`_joined_reads`. It opens each address once and stays inside the question's read limit. The order is the
named site's items, search results, backup pages' items, then the next search. Text after `#` counts as part of an address, except in an engine's own redirects.
Two redirects that show the same result, or a redirect that shows the whole address of another link in the batch, probably lead to one page. The later one waits until the other pages have a place. It is never merged or dropped, because what a result shows is no identity.

Without a setting, the engines are the browser's own, Google, Bing and DuckDuckGo's plain results page, in this order
(`browser_config.DEFAULT_SEARCH_ENGINES`). `_note_engine_answers` is the only place that records an engine's refusal: an
HTTP 429 or 403 for a search, an HTTP 202 without any result, or a check behind the engine's own link to a result. That engine then rests for 15 minutes
and is skipped, in every chat and job. Web, Telegram and the scheduler are programs of their own, so the rests are also
kept in `search-engine-rests.json` in the installation's folder. A results page without results only moves its engine
behind the others for a minute. Nothing tries to get past a check. After a failure, `untried_search_page` picks the next
engine on every route, also one that stands before the failed one and was only passed over. No engine gets the same
question twice.

Within a batch, `execute_page_batch` opens no further result page of an engine that just answered 429, at most three
links of one engine at once, and none of its links after a check. The other links follow as places get free. Pages lost
to a check do not count as reads (`research_budget.after_tool`), so the next engine or the plan's own pages take their
place. A DuckDuckGo link carries its target, so that page opens directly (`carried_result_url`). A page that likely stands in the batch
already waits behind the others: another redirect to it, or its address with more or fewer parameters (`_likely_repeats_last`). If every engine rests, the plan's backup pages are read, and one line below the answer
says so (`web_research_policy.search_rest_note`). Only a plan without backup pages still asks the engine that is free
first.

On a results page that marks no main part, the results are the links in its headings (`search_coverage._rendered_hits`).
An engine can also answer and ignore the query. `browser_search_hits` in
`search_coverage.py` judges that only by the `site:` limits of the query itself: a result page
with no result from the site it was limited to is dropped, and when an engine does that for two
different sites in one batch, all its pages in that batch are. `research_ranking.requested_sites` reads
those limits, and applies none when it cannot read them all with certainty. A page that lists no
results counts as an answer, unless the same engine ignored the other searches of its batch.

Items that a backup page lists are opened. When the backup pages opened without a search beside them, the
links on those item pages are followed only if the plan asks for an item's official link.

When two lists name one item, `_record_field_leads` gives every item a place before any gets a second one.

`search_coverage.py` builds a bounded source ledger from adapter-owned `source_candidates` and native `browser_item_collection` records. Nonempty adapter-declared `source_record_collections` also supply observations, including structured detail reads without a text field. Declarations must resolve to records with their declared identities. Failed calls, empty records, navigation alone and compacted identity inventories do not supply content observations. A captured collection observes its document, not each linked target. It preserves exact query/fragment URLs, treats navigation separately from observed content, and stores the ledger in the goal-bound workflow checkpoint. Model-facing source context is rebuilt from full retained receipts after compaction; restored observations alone cannot authorize completion. Adapters may explicitly declare `canonical_source_url` without certifying any date or filter. Native media/download adapters declare `observed_url_fields` on source-record collections only for actual fetched resources. Screenshot crops declare the captured page URL from the native screenshot receipt; requested pages and linked asset URLs do not establish observation. Distinct deliverables bind distinct native artifact records, while their supporting source records may be shared. Reusing the same primary file across independent deliverables remains invalid.

Comparison plans select `comparison_mode=bounded` for practical recommendations among verified options, or `exhaustive` when the request requires complete coverage or a global optimum. Legacy plans retain exhaustive source checks. A bounded assessment binds every selected option and benchmark to current positive observations, verifies all material requirements and filters, and explicitly discloses its claim scope. Its typed `frontier_candidate_ids` identifies discovered contenders that could credibly change the ranking; each must be checked or excluded with evidence before `ranking_complete` can close the comparison. Incidental unvisited listings remain pending, not certified irrelevant or worse. No fixed candidate count determines completion. Named required subjects, negative conclusions and exhaustive comparisons keep their coverage requirements, including discovery truncation limits.

A non-idempotent upload has distinct acknowledged, rejected, and unconfirmed outcomes. `delivery_acknowledgement.py` binds progress to actual SDK replies and stops a batch when an acknowledgement is lost. Read/write/protocol failures do not authorize replay; an established pre-connect failure or explicit retryable rejection may retry. Provider SDK error normalization stays in the transport adapter. Telegram scheduled, operator, interactive and callback document uploads share media timeouts. Slack and Discord uploads use the same acknowledgement rules. This policy covers artifact types through their existing descriptors, with no filename, account or content matching.

An unconfirmed/partially acknowledged send propagates through the cron LangGraph and persists a receipt with confirmed, uncertain and unsent paths. It never becomes a successful upload or a definitive statement that nothing arrived. The delivery owner may send one status notice, without automatically replaying the uncertain upload. A confirmed SDK response remains authoritative if later client cleanup fails. Durable group delivery stores an in-flight item before calling the transport; restart with an unacknowledged in-flight item becomes unconfirmed, rather than repeating that item. This avoids blind replay, but cannot promise exactly-once remote acceptance when a platform supplies no recoverable acknowledgement.

A numbered choice attached to an owned pending request with a registered
effectful tool goes to the main model with that request's context. Code opens
none of the waiting tools for it, so a decline finds none of them ready. To act
on the choice, the main model selects the tool with `request_tool_scope`, and
approvals apply as usual.
Existing artifact-format follow-ups retain their dedicated typed route. Historical tool context remains visible as evidence, but cannot open tools for this choice.

The same acknowledgement policy covers non-idempotent text sends. A format
fallback requires transport evidence that the first message was not accepted;
a lost response cannot justify a second plain-text message. An uncertain final
stream edit cannot fall back to a new final message. Live-tracker and Doctor
notice owners persist an unknown acknowledgement and do not replay that notice.
Reminder delivery keeps its durable claim on an unknown acknowledgement, records
`reminder.delivery.unknown`, and does not send an origin fallback to the same
uncertain target. Acknowledged external alerts remain acknowledged if secondary
history persistence fails. Outbox failure notices are attempted once across
recovery, independently of retries for explicitly unsent result files.

Transient tool resources belong to one shared chat request, including all of its recovery passes. The request's outer `finally` releases its browser tabs after success, failure, cancellation or suspension, independently of Code Mode. Ordinary research must never lease tabs to the whole conversation or retain them merely because `browser_open` ran. Browser profiles and authentication persist independently of transient tabs. Runtime-declared long-lived owners, such as active trackers, and pages intentionally opened for the user retain their separate leases. Failed close attempts retain exact ownership and get a bounded retry; a missing session yields a zero-count receipt, not proof that every browser tab closed. A close-only scope never creates a navigation requirement.

Explicit `/stop` additionally releases the stopped conversation's retained tool-resource leases after cancellation. The shared stop path scopes cleanup to `conversation:<id>` on all chat surfaces; it never requests global cleanup or closes another conversation's leases. Repeated stops are idempotent.

Scheduler follow-up context retains a bounded identity/timing index alongside sampled detailed rows. The index preserves exact names, selection identities, enabled state and human-readable schedules from the observed source page, allowing a wording correction without repeated reads of full task instructions. It reports index completeness and source-page continuation independently; omitted details and unseen source pages never become verified by compaction.

External search constraints are separate from execution restrictions. Restrictions
on purchases, account writes or file delivery are verified against the run's
material requirements and execution audit, not by repeatedly reading an external
page. Model-facing source-constraint assessments require a citation when claiming
verification; an empty citation list cannot establish an external fact.

A positive finite shortlist can use `source_discovery_required=false` when its
requested records and properties are verified within the observed inventory.
Finding several qualifying records does not alone create an obligation to search
additional providers. Explicit provider coverage and broad absence conclusions
retain their wider discovery requirements. The source reader sizes a broad
candidate batch to the remaining shortlist count. The planner reserves full
evidence review for captured candidates that have usable facts. Equivalent
outcomes keep their individual evidence state and share one displayed entry
when they refer to the same captured subject. Missing requested links appear
as a short note on the resulting reply.

Browser evidence presents an explicit
`control_index` on each captured control; this index binds the stored capture and
is separate from browser automation action indexes.

Live semantic conditions can explicitly select snapshot comparison. Setup tests
the complete prepared source and seeds the same durable comparison record used
by background polling. Each successful check replaces that record; unknown or
failed checks preserve it. The record is bound to the probe and its adapter-owned
source prerequisites, so changing the source starts a new baseline. First
snapshots never generate change alerts, and resuming a comparison does not
discard its first genuine later change. Collection identity tracking and
structured comparisons retain their existing behavior. Current and previous
snapshots share the existing evaluation packet budget without clipping.

Browser locator previews expose typed text truncation metadata on both browser
backends. Semantic monitor admission rejects incomplete previews before storing
an active tracker. Complete text reads declare their independently observed URL
as a bounded, read-only replay prerequisite, allowing a background worker to
restore or refresh its own tab without inheriting a creator's physical handle.
Repeatable full-text reads additionally require an observed readiness selector
or stable label. The adapter verifies it during preparation and repeats that
bounded wait in the worker. A loaded page shell is not ready source data, and
the controller does not substitute a fixed sleep or a site-specific detector.

A later status confirmation preserves the selected object and consent limits,
while distinguishing a constraint on Nullion's own mutation from an account-wide
historical comparison. Exact-target mutation receipts establish the objects the
assistant changed; current read receipts establish their present state. Neither
proves that no other actor changed unrelated objects. Explicit historical audits
still require baseline or history evidence.

Scheduler inventory queries include task IDs as well as names and stored
instructions. Inventory-version mismatches remain retryable argument repairs:
the correction retains the original selectors and page size, resets the cursor,
and supplies the current version. Compact scheduler context preserves typed
recovery, permission, and terminal-action fields. It must not turn a recoverable
snapshot change into an unavailable reader or a valid empty inventory.

Browser SDK reports retain the actual captured document text and control state separately from accepted observations. The shared compact source view includes a bounded index with exact source URLs and JSON pointers; the existing retained-evidence inspector can read an earlier snapshot after navigation changes. Rejected or incomplete report claims remain rejected. Captured documents are internal source evidence and never become delivery attachments merely because they were retained.

When a file inspection uses an unknown absolute path outside its current workspace roots after producing artifacts of that format, the shared artifact lifecycle offers the exact retained paths once. It does not guess an alias, inspect the unknown resource, or grant access. Declared original source paths remain valid after a delivery copy. A corrected call uses normal file policy; an intentional retry of another path also uses normal policy. Ordinary reads without matching retained artifacts and reads inside existing roots take the existing fast path.
The orchestration graph and LangChain/Deep Agents adapter use the same reference recovery. Typed repair instructions remain structured in delegated tool results, and a repairable argument error does not dispatch an alternate tool with the same invalid arguments.

Scheduler inventory tools declare `scheduler_inventory` metadata and a single-kind `inventory_scope`. Selecting an inventory read exposes the other registered inventory reads without loading their records or enabling mutations. A display label does not establish whether an existing task is a cron, live tracker or reminder; an empty result covers only the queried kind. Reading a live-tracker inventory also does not pin the conversation to live creation/mutation mode. `new_tracking_mode` decides how something new gets watched; a plan that only changes a saved live tracker is live too and leaves that open. So one plan can change saved jobs, reminders and live trackers together. A tracker change named together with a new job waits for that job; only a plan of its own opens it now. Reminder reads are workspace-filtered, and reminder writes use the same workspace-access checks as scheduled tasks.

## Source-to-output phase ownership

Artifact creation follows the validated output formats, independent of language,
clarification count, or chat surface. `ToolSpec.produced_artifact_extensions`
declares a registered producer's formats; source-only captures and account-write
tools cannot become producers through that metadata. The existing scope and
request-recovery contract expose a missing output stage once per format set.
Discovery does not execute tools or bypass executor permissions. Read-only
existing-file requests remain read-only. When no dedicated producer is configured,
the existing registered executor may be selected under its normal approval rules.
Research receipts and constraints remain in the same request; source screenshots
are never substituted for the requested generated artifact.

Tool-scope receipts explicitly identify unavailable requested capabilities.
Source compaction retains native delivery manifests and producer receipt identity,
including terminal failure causes. Missing-output failures distinguish generation
from upload, and platform adapters
preserve the shared terminal failure explanation rather than replacing it with a
generic attachment notice. The same delivery selection and presentation boundary
continues to serve Web and messaging surfaces.


## Context compression integrity

Compaction changes model-facing views; request-owned native source records,
action receipts and artifact bytes remain unchanged. Source observations use
their typed compactor before generic collection projection, so large captured
pages cannot displace accepted quotations, values, links and uncertainty.
Recompacting a source view preserves its exact capture inspection references.
Filename references defer output-versus-source selection to the primary model's
structured tool scope, without a separate attachment-format classifier call.
A quoted source-delivery request and one exact native filename match can select
the existing file for delivery after root, existence and descriptor validation.
Ambiguous matches and scopes that decline delivery cannot select attachments.
Code Mode wrappers do not change native filename-discovery classification.

Read-only artifact retrieval linked to a prior turn defaults history lookup to
that conversation. An explicit workspace scope or saved-turn id still supports
cross-conversation lookup. This uses the validated scope and linkage state,
without interpreting phrases or adding a classifier to ordinary chat.

An older result keeps a short outline of its values. Its own short text comes
first, then names, dates and addresses. The full result stays available to inspect.

Once reading has finished, the writer's packet leaves out handles that only reopen
a page (`source_context_projection.READ_HANDLES`) and gives that space to page text.
Citation IDs and notices about omitted pages stay. This is the packet for
steps that still read and for the turns named above. Lists and plain questions get whole pages instead. There, a page
that nearly repeats a newer one (`_near_repeats`) comes last but is never dropped for that reason.

A front page often shows only names with a short label, such as a mark for new items.
`listed_name_records` in `research_evidence_nodes.py` finds them, and `rank_list_records` puts the
rows with the words of the request first. On such a page discovery opens the items before the menu.
When the plan sorts by date, `dated_name_records` finds the items that show their own date or
year. A date above or below a name belongs to it only when a clean start and end of the list show
which side it is on. If both are possible, no date is used. These dates choose what to open. They
are never a fact about an item.

When newest items were asked for, `with_older_date` in `research_item_review.py` marks an item
whose reviewed date is certainly more than a year old (`NEW_FOR_DAYS`). The item stays in the list.

The shared research evidence packet uses LlamaIndex to split captured text into
bounded passages. It uses sentence or token boundaries and can use document
sections for retained Markdown files. It carries inspected passages in the same packet.
Each passage keeps its original invocation, JSON pointer and character offset.
The packet describes omissions explicitly. Discovery listings share an allowance
once direct sources are available. If splitting fails, complete fields that fit
remain visible and longer fields remain available through retained evidence
inspection. A page made mostly of its own content links, such as a news front
page, is shown as `linked_listing_records`: its link labels and the text between
them in page order, each with an evidence ID, in place of sampled passages. If
the page does not fit, the view counts what it left out. Local file and signed-in browser reads retain their native
authorization and redaction. Artifact delivery and action explanations continue
to use verified native receipts. Evidence preparation adds no provider calls
or source access. Follow-up search results use the same local BM25 scorer to
rank named searches within each provider query. Existing browser-read limits
bound the selected destinations. An opened source is still required before
publication uses a search result as evidence.

Research publication uses the configured model to propose fields and citations
from the shared evidence packet. LlamaIndex supplies passage splitting and
parses structured text responses. The browser capture owns the observed source
and tool receipt. The packet, model proposal, verifier, and renderer share one
native evidence ID. The shared Mistune renderer uses an explicit grounded
label or the source hostname and keeps the captured destination intact.
Identical adjacent citations collapse within a line. A cited passage links to its
own page and a cited listing record links to its target. A marker without a source is
removed with its brackets, and so is a source name that stands alone behind a sentence.
A visit that ends below `/.well-known/`, where sites put their robot checks, is a page that was not shown: its read fails, and
the address is left out, because it can name the visitor. If such an address still reaches an answer, `ground_research_links`
links the start page of that site instead. An address of this kind that was asked for stays, and so does a file that moved there
under its own name, such as `/security.txt`. `sent_to_service_address` decides this for the read and for the link.
`ground_research_links` also removes a link that no page or list of this request showed. The words of that link stay where they name a
list entry, a heading or a row, or belong to a sentence. They go at the end of a line, a cell or a bracket, where they only name a
source, unless a colon or a dash leads up to them. A line in which nothing else would be left does not keep them either.
While an answer is built, "(not opened)" stands beside such a link. At the end of a chat
turn `name_unopened_pages_once` replaces it with one sentence below the answer.
`page_answer._with_sources` is the one place that turns the page marks of a written answer into links, also when the model
sent plain text instead of the form. A list that came as plain text once research is closed is shown the same way, below the
sentence that it is not confirmed against the sources (`reply._written_list`). It proves no goal, and a job does not send it. At a limit
it counts as the answer in hand, before any findings and before Doctor's card. Every list entry has its own links, also if entries share a page, and names each page
once. Details below an entry do not repeat its page. Left out is a page beside an entry's own page that others share or
whose address only leads to it. In a list where an entry cites several pages, the sources stand on a line below each entry.
Text outside of entries links a page once, and only if no entry does. Above a list with links only words are linked,
and a sentence whose page nothing else in the answer cites keeps its source. A page that several entries share beside pages of
their own stands once, at the first of them. A link never stands alone, away from its text.
If a visit to a website tied an address to an item, the item's name links it once in a written table or list, unless the writer already did
(`_with_item_links`). An address that several items share is no item's own page and links nothing.
In Telegram and Discord a small table is shown whole with file formats below it, whose numbers go on after the answer's own menu
(`project_table_reply`). The rows of all tables count together, and long text in a cell never makes a table large. For a large one the
chat gets the text above it, a preview and the question how to show it. If a table of the answer already stood in the preview, the whole
answer comes instead of the question (`answer_for_screen`).
A search engine's results page is never linked as a source. What no other page shows ends with the words "Only seen in search results", in a written
answer as in a list, and so does a line whose number no opened page gives. Rows of a table are not entries
yet: a page that several rows share is linked in the first one.
Paragraphs that are shown while the answer is still being written get their links from the same place (`growing`). Links of the
opening come with the next paragraph, if that is no list. A link to a page that nobody opened shows at once, and the sentence about it comes with the finished
answer. An address of a robot check, the
source of an opening above a list and a page that entries share wait for the finished answer. That one is worked out without looking at what was shown, so a shown link
can still move, for example when a list below two paragraphs links the same pages.
Slack and Discord show the same beginnings through `answer_preview.py`: one message that is changed as the answer grows and
becomes the finished answer. If an app refuses a change, takes too long or the answer is too long for one message, the
answer goes out as usual and the preview is removed. `/streaming off` applies there too. Telegram has its own class.
An item that only a search engine's results page names gets the opened page of its venue as a "Related page", because that
page does not state the item (`ResearchItem.related_links`).
`python -m tests.replay_publication ANSWERS` replays kept real answers through this code without a model. Run it before every
install of a change that touches answers. It fails if a kept answer comes out differently.
Publication derives link
status from native opened pages, typed discovery records, and captured links.
For HTTP HTML, Parsel extracts anchors from the retained body without refetching.
JSON Pointer resolves
recorded fields, and local Tantivy token offsets map displayed quotes
back to captured text when line breaks or spaces differ. The citation carries the original text and character
offset. An independently opened page can establish item identity through a
captured name in the exact fact sentence. LlamaIndex locates the sentence and
the alignment helper maps the name to its original character span. User-assigned publisher
pages provide evidence for their assigned subjects. So does a website visit whose row for the subject leads to one of these pages (`seen_on_visit`). Discovery listings can
still provide item identity and context.

The first searches of a plain web question start while its plan is still being written (`agent_turn/early_search.py`). The
plan names its tools and search words first, and once they are complete the browser opens those searches. The finished plan
decides: the call that asks for exactly these pages takes over the running read and counts it, any other call reads for itself.
Only a browser search that has lasting permission starts early, never for a scheduled job. A connection that sends its
plan in one piece, or a search service with a key, starts as before. The audit list names a read that was taken over twice, once under
its early ID, so a count of reads from that list has to leave out one of them.

A longer reply of an ordinary chat is shown the same way as a web answer while it is written (`agent_turn/early_answer.py`,
`EarlyReply`). `writer.may_show_reply_early` allows it only for the first step, before any tool has run and with no goal, file
or saved work open. Finished paragraphs appear from 200 characters on, so the lead-in to a tool call stays hidden. If a tool call or another step follows
all the same, `take_back_reply` removes them from the chat and logs it. Only these cases are counted, not a connection that
breaks and ends the request, or a finished answer that differs from its shown beginning without another step. A follow-up to pages
that an earlier request read is never shown early (`prompt.deferred_observation`): its first answer goes back to the model
if it names a public link before the sources are chosen. Mail,
calendar and file replies come in one piece, because Nullion can still send them back to the model after they look finished.

Several items can sit in one section, card or line. Each item's name is part of its identity
(`_research_display_subject`), wherever the name was quoted, so they are never merged and never
share facts. A price or rating shown several times on an item's own opened page is accepted as a
quote. Dates are not, because their place decides which day they mean. A page's saved event date
answers only for the event it names, and never for a quote that shows another day.

The writer gives facts only for the planned fields it can support, and a missing one stays open.
Citation resolution is reused within a publication pass. Once required reads are complete,
chat can publish supported facts immediately after an isolated citation failure.
The shared
renderer turns verified references into links. Follow-up discovery targets
specific gaps and merges with verified fields from earlier work. Field
diagnostics record submission and rejection counts by outcome and field ID,
without logging source excerpts or generated prose.
When every read in consecutive model rounds reuses previous captures, keep the
original citation receipts available. Direct any further research to new
relevant sources or use the reserved answer pass.

Focused artifact packets contain bounded structured previews and explicit
omission paths rather than cut JSON strings. They retain invocation identities;
the common producer context exposes all retained records, including records
outside the preview sample. Producers may inspect required omitted fields with
the existing read-only retained-evidence tool instead of fetching the source
again. Current inspection protocol pairs and user image/document inputs reach
the consumer intact. Completed producer history is retired only using native
invocation-to-protocol mappings, preserving failed attempts of the same tool.

Delegated fallback summaries declare sampled result counts and omitted fields.
Opaque ids, source cursors, paths, dates and URLs remain exact or the containing
view is explicitly unavailable; shortened handles cannot become new tool input.
These are model-view and recovery rules, not another grader or permission grant.
Plain turns gain no model call, source fetch or broad database scan.

## Sources of a request

`request_sources.py` gives every page, mail, file, table, list and result that a request
has read one short ID. The ID comes from the receipt and the place in it, so it stays the
same in every step. Nothing is stored: the list is worked out from the receipts and ends
with the request. `inspect_retained_evidence` opens a source whole by its ID, or searches
all of them with the in-memory Tantivy index (`PassageIndex`). Both become exact windows of
the original receipts and use the one reader, its size limits and its proof IDs. A table
is one piece, so a hit in one row brings all rows. A search never proves anything, and no
hit never means that a source doesn't say it. Neither one counts as a lookup.

Each result, page, mail and table is taken apart on its own (`or_else`). If one fails, the others stay and it can still be
opened as one piece. The writer is told which page could not be read. The log gets the kind of error and its place in the
code, not its message, because that can quote the page. New code that takes a page or mail apart does the same.

The links that a search or a page showed stand in a list behind everything that changes, so every step pays for it again.
Only the list stands there. The lasting rules on found links (`DISCOVERED_SOURCE_GUIDANCE`) stand once with the
instructions, where the provider can reuse them.

This is no second reader beside the older ways. IDs and searches extend the one existing
tool, and the view of older results builds on them (`producer_context`):

- A long read names its sources in the next message, so a step opens them by ID.
- The search in everything read compares each word together with its beginning, and Chinese and Japanese in pairs
  of characters, like the ranking of page passages (`word_beginnings`).
- Text opened by ID stays in view, up to what one look can open, until the run writes a file
  or does something else (`opened_text_chars`). This is the same for chats and all jobs. When the room is full, the newest
  texts stay whole and the oldest leave (`newest_whole`). An even share would cut all of them at once, and each would be
  opened again. The index names the texts that left (`no_longer_shown`).
- What a step read is shown whole once, in the next step (`shown_once.py`), also when a program read it and
  printed only a part. After that its line in the source list stays, and its ID opens it. The note takes its
  room from the page excerpts of that step.
- An opened passage that stays in the index (`previously_inspected_evidence`) keeps its proof marks beside it
  (`_with_proofs`), so nobody opens it again just to cite it. Marks only use room that is left and never shorten a text. A list with
  many short fields gets marks for about a quarter of its size. A mark that stands there isn't listed a second time.
- A step of a job that can open nothing more (`job_can_open_nothing`) gets the pages the job
  opened, with their proof IDs (`closed_job_pages`), as it gets the key lines of its mails.
  A chat hands its pages to the writer.
- Many opened mails keep one short row each with ID, sender, dates, amounts and proof IDs.
  Mail texts stay whole up to 96,000 characters together (`MAIL_TEXT_CHARS`), because a deadline in words
  stands in no row. In a job with a long mailbox they are read in portions instead (below).
- Every event of the calendar lists stands once in the index (`calendar_rows`), because a
  reminder that is not visible looks like a missing one.
  If not all fit, the earliest are shown, the others are counted, and the ID of the whole list is named.

The writer still gets whole pages, with page numbers that count for one answer only. A follow-up
that only uses saved pages, or that compares and calculates with them, has the same writer. It marks
what it can't match to a page and never drops the answer for it. Values that a program returns in Code Mode are Nullion's own output, not a copy of a source. They have an ID in the same list and
the same search (`OWN_OUTPUT`), stand after every source in a small room of their own, and are marked as own output.
They can prove a goal of kind `computation`, never a fact; `apply_scope` decides that. A few short steps on numbers
from the request itself are planned with `required=false` and need no program. Required or not, such a goal keeps a receipt from
ending the request (`asks_for_a_calculation`), because no receipt shows the result. A value that only repeats one read is not listed twice.

## Notebook of a request

`notebook.py` keeps what a request found out, so nobody works it out again from the receipts:

- A goal update can carry one sentence (`finding`) in the call that proves the goal, so no step is added. It lies on the
  goal beside the evidence and goes when the goal opens again. If a number in it stands in no cited passage, it is marked
  unconfirmed, and the proven value is shown instead. Other words are not checked, so an answer shows the proven value
  beside the sentence.
- Checked sentences of an answer form that name no goal lie in `WorkflowCheckpoint.findings` with their evidence. They are
  shown only while each cited result is unchanged.

While the request runs, the confirmed sentences of proven goals stand in the index of everything read (`own_notes`), so
they stay visible when older results are shortened. Each has the IDs that open its sources.

The mails of a scheduled job are read once in portions (`agent_turn/mail_portions.py`), as soon as their texts together are longer
than 48,000 characters (`START_CHARS`). This is the one way that what a mail says is written down. The model isn't asked to take notes
in its looks. Chats never do this, files stay because their exact form can matter, and public pages have their own reader.

- Before the next step, each mail goes whole into one small question with others, up to 40,000 characters together. The answer says
  whether it matters for the job, and for each fact one sentence with its quote. When in doubt the model says so.
- Code decides what counts. A mail with no row, two rows, an unsure answer, or a quote that it doesn't contain is asked about once
  more and then stays in the view as before. So does a mail whose text looks like orders to the model; it is never asked about
  beside others. A longer mail counts only when each of its parts has a clear answer, and an answer with as many facts as the
  form can hold is no clear one.
- The portions stop when the job's allowance is used (checked before each one), and after two failed calls in a
  row, also when the form comes back empty.
  After such failures the job doesn't ask again for the rest of the run. The mails that are left stay as they were.
- The answers lie in `WorkflowCheckpoint.portions` by what the mail says, so the same mail read twice is asked about once.
- The text of such a mail leaves the view (`mail_view.py`). The index has every sentence with its `evidence_ref`, and every other
  mail with sender, subject and its dates and amounts (`portion_notes`), so a mail wrongly set aside can be noticed. A text that also
  stands in a mail without a clear answer stays. A mail opened again by its ID is shown whole. A number that the mail
  doesn't have marks the sentence as unconfirmed, and the index asks to open the source again before a date, an amount or an
  address goes into an action.
- A text report says at its end how many mails looked unimportant. The decision whether an alert goes out works on the
  receipts, in the same shortened form as before, and doesn't depend on the portions.

`mail_portions` asks, `notebook` keeps, and `mail_view` takes the texts out.

### Long documents

A chat request that needs every part of what it opens says so in its plan (`whole_documents`). If a page or file is then too long for
one step to show (`long_documents`), it is read once from beginning to end before the next step (`agent_turn/document_portions.py`). Mails
and documents share the one way to ask about a piece and to check the answer (`agent_turn/portions.py`). Every other request gets no
extra call, and scheduled jobs don't do this.

- Each piece of up to 60,000 characters is one question of its own, four at a time. The answer has notes with exact quotes. A note
  whose quote isn't in the piece is dropped. An unclear or full answer is asked about once more in halves. Then the piece counts as unread.
- The notes lie in `WorkflowCheckpoint.portions`, one entry for each piece, and stand in the order of the text. The page writer gets
  them in place of the text (`Page.notes`), and every other step finds them in the index (`read_documents`) with their `evidence_ref`.
- One request asks up to `MOST_QUESTIONS`, halves included, for at most `MOST_SECONDS`. This work has its own stage and doesn't use up the limits of a question, because those end the small
  looks that it replaces. `/stop` ends it between two rounds. After a round without any usable answer it stops for this request.
- Code writes the line above the answer that says how much was read (`coverage_line`), and never calls a document complete that was cut while
  it was opened. When the plan didn't ask for all of it, a long file still gets the line if the steps saw only a part. A page that the writer
  sees cut gets it if the writer's form says that the request needs all of it (`needs_whole_pages`).
- Nothing of this is stored beyond the request. A document keeps up to 2,000,000 characters while the request runs.

`research_findings` is the one reader for answers. An answer at a limit, a timeout, an unfinished answer and the Continue card all use it.
A goal without a sentence shows its proven value. The notebook is part of the checkpoint: a paused request goes on with it,
and it ends with the request. It is a note and never proof, so an answer still cites the passage behind it.

## Request-owned Code Mode execution

Before a program runs, `code_mode_check.for_sandbox` writes `next(x for x in y)` as `next(iter(...))`, because the sandbox
turns a generator expression into a list. After a failed program, the next step also gets the native reads that this
program named in `tool_names`, and before the last correction all scoped reads. A program that only worked on saved data
brings none back, since every definition sent once stays in all later requests of the run.
A program's value also carries an `evidence_ref` for each text that exactly one opened mail, file, command, page or list
row holds, so nobody opens a row again just to prove it. A whole list row stands for that row, also when its own page as
text, or an entry of that page with several whole rows, shows it once more. If the words stand anywhere else too, such as
at the start of another row, they get none, because a program can cut texts.

Once the goals stand, the planning form leaves out what only the first plan decides (`plan_form.form_after_plan`): how the
request was worded, and the lookups that start together with the plan. Goals and tools can still be added. A job changes
its form in the step that first offers the saved results, because the start of the request changes there anyway.

The planning form asks only whether a goal is a list (`is_list`). `list_plan.py` then asks for the plan of the list in a
small call of its own, before any tool of that step runs, and puts it into the call as `itemized`, so nothing behind it knows
the difference. It has the last messages, the time and saved memory, and no tool results. The planned searches already load
meanwhile. A plan that can't be read is asked for once more, 45 seconds for both; then the goal stays an ordinary one and gets an answer in prose.
A later step can turn an open goal into a list the same way. A chat, a single fact and a job never cause this call.

A program is written before its first receipt. So a reading tool declares where its output keeps what was asked for
(`ToolSpec.output_fields`), and the program's signature shows it. A test compares each declaration with a real receipt.

A connected MCP server can send the schema of each tool's output. Whole, it fills the tool list, which is then cut in the
middle and looked up again. So the list shows it as field paths with the server's own words
(`connector_mcp.output_outline`). A schema that this form would change in meaning stays as it is, and so does every input.

The program tool shows the whole form of the tools that were picked, of the writers of a requested file and of a tool that
was called with wrong arguments. Every other tool can still be called: it goes out with the type or choices of each
argument, and an argument with more rules is marked, so the model asks `describe_tool` for it. In a chat a tool also stays
whole if a call can't be written from its short form. If nothing was picked, a chat gets every form whole.

`call_tools([...])` runs several independent lookups and returns one receipt per
call, in the same order. Neighboring lookups in one model reply overlap the same
way without Code Mode. At most two wait at once. A group of messages counts as one
and opens three at a time, so an account sees at most six message reads of a request.
Groups that name the same message do not overlap. A message refused with status 429
is asked for once more after a second. A tool joins only when its spec
declares `concurrent_read`, it is a read, and a standing permission of that person
already covers the exact call. Otherwise it runs alone, so a group never opens a
second approval card or spends a one-time permission twice. Admission, approvals,
the count of lookups and program results keep their order, so a group of messages
only takes the reads that the lookups before it left over. Completed lookups are recorded before a
failed or paused one, and are reused when the program resumes. After a restart a
finished lookup may run again. Actions cannot join a group.

Before a program starts, Monty's checker rejects a wrong `call_tool` style call or
`receipt.output`, and no tool runs. Other findings never block a program, nor does
any finding in a program that has its own `try`. A rejection uses one of the three
corrections, like the runtime error it replaces.

The sandbox itself stops an endless program after two seconds. The kill from
outside also counts the program check and a busy computer, so it waits ten seconds
longer. A worker lost before the first tool call is started again, at most twice.
If it is still lost, or a program goes over its time or memory limit, and the
request has changed nothing, Code Mode is withdrawn for this request. The model
then calls the tools directly and can look into everything already read. Known
difference: a Deep Agents task still ends at every such stop. After any completed or
unconfirmed action, the run ends instead. The reply then lists what was done and
what is uncertain, and never asks for details because of a technical failure.

A scheduled report keeps its native file tool. Only a change whose result nobody knows takes it away, not a command
that ran to its end and reported an exit code. The same command is still never repeated by itself. If programs fail
until the report is due, the step for the missing file gets the text of the last failed program as a draft. Its last
round offers the file tool without another lookup. The timing record of a failed program holds the kind of error, the
line and Python's own words, without quoted parts or numbers.

Research programs return selected findings, dates, regional scope, supporting
passages, exact source URLs and unresolved questions together. The model view
prioritizes a compact program value over duplicate native read inventories;
full receipts remain available under their original invocation ids. Calendar
adapters declare schedule record fields so bounded observations retain their
times and exact identities without copying lengthy optional notes. Search
snippets discover candidates; verified claims require underlying source evidence.

Saved-turn search indexes the authorized result set in an in-memory SQLite FTS5
table. BM25 ranks the matches and SQLite can return a relevant excerpt alongside
the saved-turn ID. Exact reads still use the authorized stored turn and its
character cursor. A display copy with the same conversation and turn ID does
not displace the authoritative runtime record. The temporary index is discarded
when the search completes.

For direct web fetch, Trafilatura projects article text and metadata, Parsel
keeps the visible page text, and Feedparser projects RSS or Atom entries from
the response already captured by the HTTP client. The raw response and its
observed address remain available for source evidence.

Search provider responses and supported custom email envelopes use typed
Pydantic projections. Gmail FULL responses and IMAP messages use Python's
MIME body selection, so attached messages cannot replace the current message
body. Attachment descriptors retain their source IDs for a separate read.

`document_text.py` is the one reader for Word, PowerPoint and Excel files, in the workspace and as
attachments. A file, an attachment and the text of a connected service are kept whole up to one limit
(`KEPT_TEXT_CHARS`), with rows and lines as they are, and a receipt says how much a cut left out. The
model sees a short part and opens or searches the rest by its ID.


The primary's structured scope decision also owns output and media format
selection. Preparation does not run separate format/media model calls or scan
all scheduler jobs for ordinary primary-agent turns. Explicit reply/job state
continues to identify scheduled work.

PDF and local image renderers prefer a configured or installed system browser,
then use the Playwright-managed Chromium installed by the application installer.
They verify the managed binary exists and report unavailable rendering when no
binary is installed; rendering does not download browsers or change browser
attachment settings or user profiles.

Setup talks in two ways. Somebody at the keyboard (`person_can_answer`, `Test-PersonCanAnswer`) gets the guided one:
only the AI and the browser are asked, then whether to go on in Nullion or step by step here. Plain sentences are shown,
and the output of every program goes into `logs/setup.log`. A run without a person keeps its order, its questions and its
output, because scripts answer them by position. Both run the same parts, and stopping early answers the other parts with
"skip", so the same answers always save the same settings. Both installers use the same words.

Setup is the only place that installs Brave: when it is chosen but missing, and only after a yes. On a Mac it takes the
download from brave.com and on Windows Brave's release for that one person, both only if Brave signed them. The Mac
must accept the app as well (`spctl`). On Linux it runs Brave's own script with administrator rights. Without a yes, or if it fails, setup shows the download page and goes on.

Designed PDF producers expose up to three bounded previews rendered from the
actual PDF bytes, bound to both PDF and image hashes. These internal previews
reach the existing composer, including through Code Mode; they are not delivered
as attachments and rendering does not certify visual quality. PDFium rendering
is serialized because its native API is not thread safe. The text of the last six
PDFs read stays in memory, by their exact bytes, unless one of their tables
failed. Images preserve their
full frame unless the author marks decorative art with `data-nullion-crop=true`.
An inspection read cannot revoke a producer's embedded-media receipt or cause a
replacement PDF. Shared attachment presentation supplies a readable caption if
cleanup leaves only an icon or punctuation.
Media checks use the latest completed producer at each path. The shared delivery
manifest may select a separate plain memo beside an illustrated document without
causing another image-only fallback file.
`image_render` makes one PNG on the computer itself, from either a card page or `drawing_svg`.
When no image model is connected, a request for a picture gets this tool and the model draws
the picture as one SVG. The drawing is limited to 200,000 characters, needs a `viewBox`, and is
shown as an image source, so it can neither run scripts nor load anything. The reply says in
one line that it is a drawing because no image model is connected. With `photo_path` the same
drawing lies over a photo, for example a color over one marked area. The result is always a new
file without the photo's metadata, at the photo's size up to 2,880 pixels wide, and the photo
itself is never overwritten.

`pdf_create.card_pages` accepts bounded page titles, subtitles and content cards
with optional local images. It renders the same designed-PDF pipeline without
requiring the model to generate repeated CSS, fixed-height panels or oversized
brand artwork. Custom HTML remains available when the design needs it.

The shared runtime retains the existing direct executor and an optional Monty
Code Mode interface. `NULLION_CODE_MODE=on` exposes `code_mode` for scoped reads and writes
across tool families. There is no gatekeeper module, per-tool redirection,
intent classifier, or compilation of native tool calls into wrapper programs.
The model produces a program when the sequence is understood; every `call_tool`
uses the existing native execution boundary, including source consent, security,
action review, approvals, cancellation, artifacts and activity. Scope changes
remain explicit native controls. The sandbox cannot grant or widen permission.

One request owns one logical Python session. Variables survive reasoning turns
through trusted, bounded Monty checkpoints. A program pauses at the native call
that requires approval, retaining completed operation receipts and its exact
continuation. The shared approval path resumes that checkpoint, including when
the pending operation is a write. It rechecks the native action under the new
approval; earlier completed effects do not run again. SQLite compare-and-swap
claims arbitrate duplicate workers and survive process restarts. A crash or
unknown outcome leaves a non-replayable claim. Executable bytes come only from
the private host-owned journal, never model arguments or source content. Terminal
completion clears executable/source state and retains a small claim tombstone.
If a native operation attaches an in-memory store to its first SQLite checkpoint,
the journal migrates its existing sessions transactionally before the next read
or claim. Existing durable revisions win; attaching persistence cannot reset a
running or blocked claim or lose the request's Python variables.
There is no automatic retry of a failed program or write. A recoverable native
failure stops the feed by default. A program may explicitly use
`call_tool(name, arguments, on_error="return")` to handle a failed read or a
verified unexecuted operation and branch to a scoped fallback in Python.
At most three such failures are handled per program; approvals, denials and
uncertain writes still stop or pause. No failed operation is retried implicitly.
An unhandled failure checkpoints globals and exposes typed repair diagnostics
to the next reasoning step. A corrected program may continue that session. The
same-request retry contract carries the session id, and the shared chat request
owns heap cleanup through its final recovery pass. Composed diagnostics do not
promote optional repair capabilities into new completion requirements. Unknown write outcomes
cannot repeat the same native invocation; an unusable session ends the run
instead of cycling tool-scope requests or requesting more iterations. Progress
reports completed counts and active operations, rather than repeating generic
working-with-results text after every tool. The shared progress message is one
compact line with its current phase and at most three useful counts, including
search-result totals when available. Zero findings and internal failed-step counters stay out of that notice;
their native evidence and final limitations remain intact. While public pages or searches
run, the phase names up to two sites or the first search words that are still open. These come
from the running read itself, are shown only where `chat_has_one_reader` holds, and are neither
stored nor passed on to the activity view. Work resumed after an approval keeps the general words,
since somebody else may have approved it. Web renders the same
content in a small muted status bubble. Messaging adapters retain their clients'
normal text rendering, one editable notice and terminal cleanup.
Preparation phases distinguish task context, saved context, tool preparation
and the primary model's next step before native tool activity starts. Slow
messaging requests preserve the initial acceptance notice, then coalesce edits
to the newest phase; a completed source/tool fact may be the first visible view.
Transport-acknowledged progress sends and edits contribute typed phase marks to
the existing surface latency record, without source text or a new model call.

Memory refreshes and normal checkpoint batches resolve their encryption cipher
once per consistent batch, rather than accessing key storage for every row.
The cipher stays local to that operation; snapshot revision invalidation,
owner filtering, authenticated decryption, corruption handling and subsequent
key rotation remain in the shared persistence path. Startup warms the existing
revision-aware memory snapshot without reinforcing memory or changing consent.
Ambiguous free-text follow-ups retain their existing relationship/permission
checks; a warm cache or displayed progress phase never grants tool authority.
Terminal tool-availability failures
remain unavailable for the current request, including through scope refreshes,
rather than being retried with different arguments. Image adapters retain HTTP
authorization/payment refusals as provider-availability failures without
producing a placeholder image. New requests can recheck availability after
the user resolves the provider condition. When a model chooses a revised
production plan, runtime-verified unavailable file producers may be replaced
by an explicitly selected local producer. Requested formats stay mandatory;
account actions, source-only retrieval and consent requirements are preserved.
Actual output bytes and the normal delivery contract must still verify the
replacement. Native control/scope-recovery receipts never substitute for the
failed operation receipt. Programs without a final expression return bounded
native observations and exact inspection references instead of an empty result,
so the model need not reread a source merely to recover its contents.
Screenshot preconditions distinguish an untouched blank tab from a local
document populated by the current workflow. Playwright and CDP attest actual
DOM content before capturing an `about:blank` document; a fresh empty tab still
fails with the loaded-page repair contract. Rendering local content therefore
does not require navigating to an unrelated external site. Artifact role,
selection and delivery verification remain separate checks.
Failed browser navigation also waits for the native error-document DOM event
within a one-second bound before returning its original error. This prevents
Chrome's late error redirect from aborting an immediate in-program fallback;
it never retries the URL or creates a replacement session.
Read-first prerequisites accept a verified native source error/timeout as an
attempted read. The browser adapter records that exact attempted URL for the
same request, allowing another controller without duplicating the failed read.
Consent, policy and argument rejections do not satisfy these prerequisites.
An assistant argument cannot change a configured desktop browser to headless.
The native browser boundary requires either an explicitly headless deployment
or a numeric reply bound to a stored native recovery choice and its exact parent
turn. The shared chat pipeline carries that request-owned grant across clients;
an unrelated turn or a website's proposed choices cannot authorize it. Rejected
mode selections leave the configured profile/session intact and return a typed
correction to use `mode="configured"`.

Adaptive browsing uses the configured browser readiness and ownership gates.
When a worker cannot attach, the task can continue through an admitted native
controller or present a recovery choice.

The native live-stage harness checks that a configured desktop endpoint belongs
to the selected macOS browser before validation, rejecting Docker/proxy owners.
It also fingerprints browser settings and fails if validation leaves them
changed. Explicit remote/fixture validation requires a process-local opt-in;
the harness never persists that override or restores over concurrent edits.

LangChain/Deep Agents use the same composed tool interface and native permission
boundary. Adapter fallback metadata cannot escape a program's selected tools.
`ToolSpec.code_mode_allowed=False` excludes native control operations; other
scoped tools are eligible in `on` mode. The transitional `read_only` setting
permits reads and explicitly opted-in native UI controls only. Adapter-declared
observation prerequisites are checked against completed native receipts before
broad controller calls. No rules infer user intent from prose.

Monty 1.6 runs locally without filesystem mounts or direct network access.
The session registers lazy, explicitly selected CPython host modules for pure
URL encoding/query helpers (`urllib.parse`), HTML escaping (`html`) and bounded
text layout (`textwrap`). The model sees the exact export manifest and can use
`describe_module(name)` for signatures. Normal imports and saved function
bindings work across feeds and approval restarts. Whole Python module objects,
arbitrary package loading and I/O functions are never exposed. Unique export
names such as `quote_plus` have direct bindings; shared names such
as `quote` require a module import. These bindings use the same bounded callable
and canonical accounting as imports. Binary return values are represented as
typed base64 data at the JSON result boundary; saved VM values remain bytes.
Host helpers have separate call, input/output and expansion limits; native calls retain their
existing scope, consent, approval and artifact contracts. Other installed
libraries run through an explicitly scoped native tool in the same session.
Unhandled missing-module errors return typed availability and recovery facts.
Two unsupported-import failures spend the request's durable import-recovery
budget and end truthfully instead of cycling scopes or extending iteration
limits. Completed writes are retained and never replayed. This policy is shared
by the orchestrator and LangChain/Deep Agents and adds no model call or package
inventory scan to ordinary chat.
Programs that only transform saved data or use pure helpers select
`tool_names=[]`; this never authorizes a native operation. A live session keeps
that data-processing interface even when no native tool is currently callable.
Invalid program envelopes return exact field, size and scope constraints through
the shared `correct_arguments` contract. Three consecutive validation failures
end the request instead of consuming the model's entire iteration budget; a
valid program resets that streak. Scope controls remain separate native calls.

Recovery follows Monty's [exception guidance](https://pydantic.dev/docs/monty/quickstart/python/)
and [snapshot contract](https://pydantic.dev/docs/monty/concepts/snapshots/):

| Failure | Session handling | Action handling |
| --- | --- | --- |
| Syntax, type or ordinary runtime error | Preserve safe globals; return typed exception and source frame positions | At most three consecutive failed corrections; a completed program resets this streak; never replay an earlier feed |
| Unsupported import | Return the host-module manifest and native-library recovery route; spend the durable import budget | Stop after two unhandled missing-module errors |
| Native tool failure or approval | Stop or pause at the exact native call; retain a trusted continuation only when the feed ends safely | Apply the native repair/approval contract and preserve receipts |
| Timeout or memory limit | Discard the heap, even if the worker still responds | End truthfully; retain completed action receipts |
| Worker loss, mid-execution conversion failure or failed checkpoint restore | Mark the session unusable; no automatic replay or restore from the failed heap | Keep confirmed/unknown outcomes distinct; do not repeat writes |
| Session journal busy | Retry the rolled-back transaction for up to 60 seconds per program; `/stop` ends the wait | The revision check prevents a second claim; no native call repeats |
| Terminal stop after a page of this request was read | Close research and write the answer from retained receipts, naming what is unfinished | Never after a write with an unknown outcome or in a scheduled run; these keep the explicit stop message |

Host helper exceptions use Monty's exception channel. An unknown external
function becomes a correctable `NameError` naming the function, never a new host
capability. Sandbox guidance requires string exception/assert messages rather
than unsupported structured exception arguments.
Resource failures while draining a failed feed also prevent checkpoint reuse.
Only runtime-owned, compatible checkpoints may be restored; suspension state
and native approval receipts remain authoritative across restarts.
Opened mails keep their full text in view until the answer is written, not only
for the step after they were opened (`mail_history_chars`). The room follows
their real length and ends at 96,000 characters. Without it the model looked the
same mails up again, one request for each piece.
When older results are shortened and the normal view would hide what one of
several opened mails is about, the read becomes one short row per mail
(`_mail_key_lines`): sender, subject, date and up to three key numbers as exact
text with their `evidence_ref`, or the first words of a mail without an amount.
With very little room, only sender and amount remain. Numbers are ranked by
format, never by words. The counts of a read that missed messages stay, and a
program names its other results that were left out. References of drafts that
nobody saw are taken back.

Retained-evidence inspection is offered inside Code Mode when the current
request has omitted native fields. It uses the existing inspector, ownership
validation and shared 24,000-character view budget across the program's calls;
it performs no new source reads. A native program whose arbitrary return value
exceeds its return allowance first projects typed source findings; an arbitrary
oversized value retains its execution result and native receipts, with an
explicit omitted-value diagnostic and bounded native observations.
Data-only oversized values still require a smaller return value. Neither path
replays the program or certifies completion of the user's requested outcome.
The native registry attests availability failures of local file producers
separately from account actions and source-only tools. Once the final contract
accepts an alternative's actual file bytes in the matching requested format,
the shared outcome layer binds that success receipt to the optional failed
method. A stale provider billing warning then cannot contradict a completed
delivery. Required methods, account effects, approvals, absent files and
unrelated successful tools remain unresolved until their own contracts pass.
Native failure accounting preserves the composer's caption, findings and source
references bound to current selected paths or explicit media references. Earlier failed attempts may remain
in a partial execution outcome; that state must not replace the authored reply
with a generic attachment receipt or conceal a pending action.
Legacy results with files inferred only from tool history retain their native
receipt fallback. Reply wording never decides which ownership path applies.
Web image cards fit the entire delivered image inside their preview frame;
portrait and landscape artifacts must retain their edges on mobile and desktop.

Execution time, memory, source size, native call count and transferred data are
bounded. Programs use native APIs for file generation, account changes and other
writes, and all calls preserve the original native receipt identities. Compaction
retains operation receipts and exposes exact inspection references for omitted
large values. Both execution interfaces share the existing presentation layer.
Large program values also retain a bounded host-owned view of native findings,
with exact invocation references. Accepted facts and selected control values
precede optional selector catalogs, document text and capture inventories. The
program's arbitrary return value cannot manufacture those native observations.
The shared delivery boundary preserves a verified approval pause ahead of file
captions, and preserves the native action receipt after approval. Preparing an
attachment cannot replace either the pending action or its completed outcome.
The orchestration deadline excludes time spent inside native tools, whose
existing execution deadlines and cancellation remain authoritative. Timing
receipts separate native wait from orchestration work. A valid slow source must
not fail the next Python statement after its native operation has completed.
Parallel CDP reads exclude tabs with an in-flight close acknowledgement from
tab assignment, preventing another read from inheriting a closing target.

The default `off` configuration preserves the old tool interface and executor;
a missing optional dependency also keeps it available. Plain chat starts no
worker, performs no checkpoint IO and gains no model call. Disabling Code Mode
blocks stale program selections. No Node service is required. Stage changes and
live acceptance are performed only after local verification and outside active
user testing.

## Native delegation preflight and saved local defaults

`browser_run_task` owns its request-bound native read preflight, including when
called first from Code Mode. It does not advertise a duplicate outer read
prerequisite that could reject the program before its preflight runs. JavaScript
page execution retains its observation prerequisite. A failed preflight records
that delegated interaction did not execute; cancellation, source errors and user
choice still prevent the adaptive worker from starting.

The shared profile supplies the default local location across chat surfaces. An
unrelated trip destination does not replace it. Current explicit locations and
linked-task locations take precedence; independent-task and short-message guards
retain profile defaults and ask only for information that remains unresolved.

Native detail reads retain visible, scope-bound anchor labels and exact resolved
URLs alongside their record, with explicit link counts and truncation metadata.
Single and batched detail extraction use the same DOM program, so choosing a
detail view cannot hide item links needed for subsequent verification.

Shared comparison guidance distinguishes a quoted billing interval from actual
usage duration. Derived effective rates use the verified usage quantity and
retain the original source rate basis, rather than treating a weekly/monthly
price label as proof of elapsed time.

Explicit `keep_open` on browser open/navigation promotes only a successful
session to a conversation-owned lease using runtime identity. Request cleanup
still closes ordinary research sessions. Follow-up capture retains the original
page state; browser close, conversation stop and shutdown release the lease.

Native failed-process captures carry an invocation-bound incomplete-observation
receipt. The primary can publish its authored partial report with a native
limitation while fulfillment remains false. This ends redundant success nudges
only when captured operations are the entire missing tool contract; missing
actions and artifacts continue through their existing recovery boundaries.
Raw streams are never automatically appended to final messages.


Live alert preparation supports a lossless text-only browser projection (`include_links=false`)
when a full link index would exceed the polling observation limit. Admission failures return
source-owned input schemas so the shared agent can repair that exact read before creating
an alert. Missing confirmation in a complete relevant source is distinct from missing source
data; admission and polling retain the same conditional evaluation and evidence checks.
Structured live conditions resolve the same RFC 6901 field paths as citations
and use JSON Schema for comparisons. Change conditions compare the saved
baseline and current source value. Terminal source validation failures use the
shared outcome presenter across clients. One Parsel-backed asset reader supplies
linked HTML references for artifact review and messaging delivery.

Updater health verification runs independent Web and messaging bootstraps concurrently
with the HTTP check. All enabled checks must pass. This also keeps the new release's
health probe within the original 45-second deadline retained by a running v0.11.0
updater during its first upgrade. New updater parents use a conservative outer budget;
probe timeouts and process startup errors enter the same failed-health rollback path
as an unsuccessful check.

An update never leaves the running program on replaced files. A program loads some of its modules only when it needs
them, so it would mix old and new code. `run_update` decides this for chat, Web and the command line. Before it changes a
file, it puts a hold row into the lease table of the scheduler, so no job starts, and waits up to ten minutes for running
jobs and for requests that its own process answers. If they take longer, it changes nothing and says so. Afterwards it
compares the program files with those from before. If they differ, also after a rollback, it gives requests that came in
during the installation two more minutes and starts `update_restart.py`.

That is a process of its own, because the program that runs the update ends in the restart. It loads all its code first
and keeps the update lock and the hold. It restarts the services, waits until each program that ran before runs again
with a new process, and says in chat which version is online. If one doesn't start, it brings back the snapshot and
restarts again. A web app that runs and still waits for its key counts as started. The step never undoes local changes or
another version, and says every fault of its own in chat. Updaters up to v0.13.1 know nothing of this, so the
migration step, the first new code that they run, starts it for them. Requests that another process answers are not
known, and a restart cuts them off, as `/restart` does.

`app_launcher.py` makes the Nullion icon. The migration step, which every install and every update runs, calls it, and
uninstalling removes it. Only the main installation in `~/.nullion` gets one. The icon holds no code of its own: it runs
`nullion.webview_app` with the Python of the installation. On a Mac it is a small app that is made on that Mac, so it has
no download mark and Gatekeeper doesn't ask. It is written again only when its content differs. Every trial with a home
folder of its own must set `NULLION_APPLICATIONS_DIR`, or it writes its app to the real `/Applications`. Its picture, `assets/nullion-app-icon.png`, is
drawn from `assets/nullion-assistant-avatar.svg` and has to be drawn again when that changes. `desktop_entrypoint.open_window` is the one place that opens the window, for the tray, the command
line and the update. If the window can't reach the web app three times in a row, `service_control.start_stopped_services`
starts what doesn't run. It leaves running programs alone and does nothing during an update
or while an installer replaces files or prepares the database (the file `installing`, for at most half an hour).

The window (`webview_app.py`, pywebview) shows the same page as a browser. It adds `window=mac` or `window=plain` and
the look to the address, the head of the page turns that into `data-window`, and everything that is only for the window hangs on it: styles in
`web_app.py`, `WINDOW_COMMANDS` for menus and keys, and `tellWindowTo` for what the window should know (light or dark, the
count of "Needs you", something new is there, start Nullion). That goes through the shared state of pywebview, because its usual
functions need `eval`, which the Content-Security-Policy of the page forbids. `mac_window.py` holds what only a Mac has: the
page also fills the title bar, menus, Dock count, full screen, a short context menu. All of it runs on the
main thread. `window_state.py` keeps place, size, look and zoom in `window.json`. The window is not private anymore, so the
page finds its switches again; every answer below `/api/` carries `no-store`, so no chat is written to its cache. Windows and
Linux keep these switches in `window` in Nullion's folder. macOS keeps them in `~/Library/WebKit/ai.nullion.desktop`, which
belongs to the Nullion app alone and goes when Nullion is uninstalled. Opened without the app, the window uses the folder
that all programs of the same Python share, so uninstalling leaves that one alone.
If `mac_window.py` can't be loaded, the window is an ordinary one (`window=plain`).
A test notification didn't show on the Mac we tried. The cause is not proven, probably the missing signature from Apple.
So the Dock icon jumps instead.

A launchd job restarting itself uses `kickstart -k`, preserving its registration.
It must never unload itself before attempting to bootstrap its replacement.

WebSocket and HTTP fallback progress use the same coalesced delivery queue as
messaging clients. Preparation keeps the shared acceptance notice readable;
subsequent tool and model phases advance through that queue. Streaming, early
replies, failures, cancellation and terminal responses close pending progress
before it can replace the result.

A closed web page only stops the sending. Its request stays in the dispatcher until its work ends, so `/stop` and the
update still see it, and the next page of that chat fetches the saved answer. With background tasks switched off the
dispatcher doesn't know the request.


Oversized native browser snapshots stay complete in the Code Mode program.
Their model-facing views are projected by schema, keep exact control identities
and URLs, mark omitted controls, and point to the retained full receipt. Browser script scope retains
adapter-declared native read continuations so inspection and navigation remain
available during recovery. Shared foreground progress reports the actual model
review phase after tool execution alongside cumulative completion facts; an
unmapped finished operation must not leave a count as the only active status.

The context handling follows [Deep Agents offloading guidance](https://docs.langchain.com/oss/python/deepagents/context-engineering#offloading)
and the [Monty host-value boundary](https://pydantic.dev/docs/monty/quickstart/python/#which-values-cross-the-boundary):
retain original structured data for execution and retrieval; reduce only the model-facing view.

## A steady start for every request of a question

A provider reuses a request only up to the first difference: tool list, instructions,
conversation. `request_start.py` therefore remembers for one question what was already
sent. With OpenAI's Responses API and the ChatGPT sign-in:

- The tool list keeps every tool this question already sent, and `allowed_tools` names
  the ones that the step may call. A call outside the step is refused before it reaches
  a tool. Scope, permission and approval checks are the same.
- Instructions are compared paragraph by paragraph. Those that last through the question
  come first, in a developer message, and those that change go to the end. So a paragraph
  that differs in every step does not cost the others. A block of outside data stays in one
  piece, with its boundaries and its warning. Some models put the top-level
  `instructions` after the conversation and never reuse them.
- The answer form joins the tool list like any tool. Only a step that can do nothing but
  answer has its own short instructions and tools, and sends them plain.
- An older result that was shortened once keeps its text while every result still has
  at least 90% of the room it would get without this. Otherwise all of them are shortened
  again. A complete view is worth more than a reused one.
- The newest results that programs of the model returned keep their full size within half
  the room for older results. The model would otherwise lose its own summary and build it again.
- The findings of a task that worked through a site (`source_observations`) have room of their own, 16,000 characters
  for all such tasks of a request, the newest first (`task_findings`). The first 40 findings of a task keep their proof
  marks. The pages that the task read get no part of it and stay available by ID. If every finding is shown, only the pages
  are named as left out.

A service that refuses a part gets the plain request, and the rest of that question stays
plain, so a question repeats at most one request for this. A part that the service
named is not tried again until Nullion restarts. `NULLION_STEADY_REQUEST_START=off` restores the plain requests.
`steady_start` in the timing record names the parts that were sent, without content. If
none was, it says why: `switched_off`, `not_for_this_step`, `refused` or `nothing_to_keep`.

## The versions of the libraries

`requirements.in` names the libraries Nullion uses and the range that works.
`scripts/lock_libraries.py` turns it into the `dependencies` in `pyproject.toml`: one exact
version for each library, with those that come along, for every system and Python version.
That list is the only lock. The installers, `/update` and released updaters read nothing
else, and the Windows updater reads it as text, so it can't move to another file.
The tests run with exactly these versions. Nothing else may install a library of its own choice.

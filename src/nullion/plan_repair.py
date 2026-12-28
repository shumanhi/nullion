"""Read each detail of a new research plan by itself.

A model can write one detail in a form the plan does not allow, such as "6:00 PM" for 18:00.
That detail is corrected if only one meaning is possible, and left out otherwise. The goal,
its list and its searches stay. A valid plan never comes here.

Only new read-only goals are repaired. Actions, files, saved jobs, goals of an unknown kind and
goals that already exist keep their strict checks: guessing there could change what is done.

A limit that had to be left out stays on the goal as `unread_limits`, and the writer has to say
that it was not checked. The details whose time was not read stand in `unread_times`, and the
check after the writer never confirms them.
"""
from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from datetime import date, datetime, timedelta
from functools import lru_cache
import json
import logging
import re
from zoneinfo import ZoneInfo, available_timezones

from jsonschema import Draft202012Validator
from pydantic import TypeAdapter, ValidationError

from nullion.evidence_alignment import title_key

logger = logging.getLogger(__name__)

READ_ONLY_KINDS = frozenset({"fact", "source_link", "listed_link"})
_MAX_REPAIRS = 200
_CLOCK = re.compile(r"T?(\d{1,2})(?:[:.h](\d{2}))?(?::\d{2}(?:\.\d+)?)?\s*(?:([ap])\.?\s?m\.?)?", re.IGNORECASE)
_DAY = re.compile(r"(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})")
_WRITTEN_DAYS = ("%Y%m%d", "%B %d, %Y", "%B %d %Y", "%b %d, %Y", "%b %d %Y", "%d %B %Y", "%d %b %Y")


def _clock(value, *, day_style=False):
    """HH:MM for a time of day with one meaning, else None. A bare number is not one, and "6:00" can be morning or evening."""
    if not isinstance(value, str) or not (match := _CLOCK.fullmatch(value.strip())):
        return None
    hour, minute, half = int(match[1]), int(match[2] or 0), (match[3] or "").lower()
    if half:
        if not 1 <= hour <= 12:
            return None
        hour = hour % 12 + (12 if half == "p" else 0)
    elif match[2] is None or len(match[1]) == 1 and hour and not day_style:
        return None
    if (hour, minute) == (24, 0):
        return "24:00"
    return f"{hour:02}:{minute:02}" if hour < 24 and minute < 60 else None


def _day(value, zone):
    """An ISO day and its time of day, if the text has one. 3/4/2027 has two meanings, so it gives nothing."""
    if not isinstance(value, str):
        return None, None
    value = value.strip()
    if match := _DAY.fullmatch(value):
        try:
            return date(*map(int, match.groups())).isoformat(), None
        except ValueError:
            return None, None
    for form in _WRITTEN_DAYS:
        try:
            return datetime.strptime(value, form).date().isoformat(), None
        except ValueError:
            continue
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return None, None
    if moment.tzinfo is not None:
        # The same moment can be another day for the person who asks. The first and last minute can also stand for the
        # whole day as written.
        if not zone or (moment.hour, moment.minute) in {(0, 0), (23, 59)}:
            return None, None
        moment = moment.astimezone(ZoneInfo(zone))
    return moment.date().isoformat(), f"{moment:%H:%M}"


def _zone(value):
    """A known timezone, also when only its city is written. Any other text stays unread."""
    if not isinstance(value, str) or not (name := value.strip().replace(" ", "_")):
        return None
    try:
        return ZoneInfo(name) and name
    except (ValueError, OSError, KeyError):
        cities = [zone for zone in available_timezones() if zone.rpartition("/")[2].casefold() == name.casefold()]
        return cities[0] if len(cities) == 1 else None


def _window(value, clock):
    """The period in the plan's own form, and whether all of it could be read. Days that cannot be read leave no period."""
    if not isinstance(value, Mapping):
        return None, False
    # A zone that is missing is the user's own. One that cannot be read may be another place's.
    zone = _zone(value["timezone"] if value.get("timezone") else (clock or {}).get("timezone"))
    (first, opens), (last, closes) = _day(value.get("start"), zone), _day(value.get("end"), zone)
    # An unreadable day must not turn a range into a single day.
    if first is None and value.get("start") is not None or last is None and value.get("end") is not None:
        return None, False
    first, last = first or last, last or first
    # Days in the wrong order can be a wrong year as well as a wrong order.
    if first is None or last < first:
        return None, False
    # A midnight behind a day can be the way a plain day is written. Only the last one after a real time ends an evening.
    opens = None if opens == "00:00" else opens
    if closes == "00:00":
        closes = None
        if not value.get("end_time") and last > first:
            if not (value.get("start_time") or opens):
                return None, False
            closes = "00:00"
    window = {"start": first, "end": last}
    if isinstance(value.get("match"), str) and (match := _meant(value["match"], ("overlap", "schedule", "opening_hours"))):
        window["match"] = match
    if window.get("match") == "opening_hours" and isinstance(special := value.get("special_day"), str) and special.strip():
        window["special_day"] = " ".join(special.split())[:80]
    if value.get("start_time") and opens or value.get("end_time") and closes:
        # Two times for one end. Neither says which day is right.
        return None, False
    texts = value.get("start_time") or opens, value.get("end_time") or closes
    # One time in 24-hour style shows how the other one is written.
    day_style = any(isinstance(text, str) and re.match(r"T?(0\d|1[3-9]|2\d):", text.strip())
                    and not re.search(r"[ap]\.?\s?m", text, re.IGNORECASE) for text in texts)
    start, end = _clock(texts[0], day_style=day_style), _clock(texts[1], day_style=day_style)
    from_now = value.get("start_at_request_time") in (True, "true", "True", 1)
    if not (texts[0] or texts[1] or from_now):
        return window, not (value.get("start_at_request_time") or value.get("time_match"))
    # Half of a time limit is a different limit. Keep the day alone.
    if not zone or texts[0] and not start or texts[1] and not end:
        return window, False
    if start == "24:00":
        return window, False
    daily = value.get("time_match") == "daily"
    if end == "00:00" and last > first and not daily:
        # The evening ends as the last day begins.
        window["end"] = last = (date.fromisoformat(last) - timedelta(days=1)).isoformat()
    if end in ("00:00", "24:00"):
        end = "23:59"
    timed = {**window, "start_time": start or "00:00", "end_time": end or "23:59", "timezone": zone}
    if daily:
        timed["time_match"] = "daily"
    elif from_now and (clock or {}).get("accepted_at_utc"):
        timed["start_at_request_time"] = True
    if timed["end_time"] < timed["start_time"] and (daily or first == last):
        if daily:
            return window, False
        # A night ends on the next day.
        timed["end"] = (date.fromisoformat(last) + timedelta(days=1)).isoformat()
    return timed, True


def _meant(value, names):
    """The one known name that a text spells almost exactly, else None."""
    name = re.sub(r"[\s-]+", "_", value.strip()).lower()
    if name in names:
        return name
    # One letter too many, missing or wrong. Another word, such as "not" or "exclusion", means something else.
    close = [known for known in names if len(known) >= 8 and _one_letter_apart(name, known)]
    return close[0] if len(close) == 1 else None


def _one_letter_apart(one, other):
    short, long = sorted((one, other), key=len)
    same = next((n for n, (a, b) in enumerate(zip(short, long)) if a != b), len(short))
    return len(long) - len(short) <= 1 and short[same + (len(short) == len(long)):] == long[same + 1:]


def _corrected(key, value, error):
    """A value of the expected type with the same meaning, else None."""
    expected = error["type"]
    if expected == "string_type" and isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    if expected == "string_too_long":
        return value[:error["ctx"]["max_length"]]
    if expected == "too_long" and isinstance(value, list):
        return value[:error["ctx"]["max_length"]]
    if expected in {"list_type", "tuple_type"} and isinstance(value, (Mapping, str)) and value:
        return [value]
    if expected == "less_than_equal":
        return error["ctx"]["le"]
    if expected == "literal_error":
        if isinstance(value, str) and (name := _meant(value, re.findall(r"'([^']+)'", error["ctx"]["expected"]))):
            return name
        if isinstance(value, str) and value.strip().lower() == "true":
            return True
        if value == 1 and value is not True:
            return True
    return None


def _walk(plan, location):
    """The containers and keys that lead to an error. Names of union variants are not part of the plan."""
    steps, current = [], plan
    for position, part in enumerate(location):
        inside = (isinstance(current, Mapping) and part in current
                  or isinstance(current, list) and isinstance(part, int) and part < len(current))
        if inside:
            steps.append((current, part))
            current = current[part]
        elif position == len(location) - 1:
            return steps, part
    return steps, None


_DEFAULTS = {"fields": list, "timing": list}
_GOAL_KEYS = frozenset({"id", "description", "kind", "required", "itemized"})
_OWN_CHECKS = ("requested_details", "requested_kind", "named_sources", "saved_links")
# Names and pages that the strict check compares with the request.
_FIXED_ITEMS = ("item_sources", "requested_subjects", "one_item_per_explicit_url", "exact_format_excerpt")


# Details that decide which items are allowed or how they are ordered.
_CONDITIONS = ("role", "order_by_date", "allow_unknown", "mode")


_PLAIN_TIMING = frozenset({"id", "label", "role", "request_excerpt", "mode", "event", "precision", "order_by_date"})


def _words(entry):
    """What a part of the plan is about, in the words it was written in."""
    if isinstance(entry, str):
        return entry.strip()
    return next((entry[key].strip() for key in ("request_excerpt", "quote", "label", "name", "id")
                 if isinstance(entry, Mapping) and isinstance(entry.get(key), str) and entry[key].strip()), None)


def _named(entry):
    """An entry can miss its ID or its label, never both."""
    for key, other in (("id", "label"), ("label", "id")):
        if not entry.get(key) and isinstance(entry.get(other), str) and entry[other].strip():
            entry[key] = entry[other].strip()[:80]
            return True
    return False


def _read_itemized(plan, adapter, description, clock, notes, limits, unread):
    from nullion.request_outcomes import MAX_RESEARCH_FIELDS

    def open_condition(words):
        """A time limit without a readable field of its own becomes a detail that every item has to show."""
        words = (words or "time")[:80]
        if words not in unread:
            limits.append(words)
            unread.append(words)
            conditions.append({"id": words, "label": words, "role": "required_for_inclusion"})

    conditions = []

    plan = deepcopy(dict(plan))
    # The compiler reads these entry by entry itself and ignores what it cannot read.
    checks = {key: plan.pop(key) for key in _OWN_CHECKS if key in plan}
    if isinstance(plan.get("answer"), list) and len(plan["answer"]) == 1:
        plan["answer"] = plan["answer"][0]
    for key in ("fields", "timing"):
        value = plan.get(key)
        if isinstance(value, Mapping):
            by_id = value and all(isinstance(entry, Mapping) for entry in value.values())
            value = [{"id": name, **entry} for name, entry in value.items()] if by_id else [value]
        if key == "fields" and isinstance(value, list):
            # A field written as its name alone.
            value = [{"id": entry.strip()[:80], "label": entry.strip()[:80]} if isinstance(entry, str) and entry.strip()
                     else entry for entry in value]
        elif value and not isinstance(value, list) and key == "timing":
            open_condition(_words(value))
        if value is not None:
            plan[key] = value
    for entry in (*(plan.get("timing") if isinstance(plan.get("timing"), list) else ()),
                  *(plan.get("fields") if isinstance(plan.get("fields"), list) else ()), plan.get("answer")):
        if not isinstance(entry, dict):
            continue
        for key in [key for key, value in entry.items() if value is None]:
            del entry[key]
            notes.append(f"{key}: empty")
        if "date_window" in entry:
            window, complete = _window(entry["date_window"], clock)
            if not complete:
                limits.append(_words(entry) or "time")
                if not isinstance(entry.get("id"), str) or not entry["id"].strip():
                    entry["id"] = (_words(entry) or "time")[:80]
                entry["id"] = entry["id"].strip()[:80]
                unread.append(entry["id"])
            if window != entry["date_window"]:
                notes.append("date_window: " + ("left out" if window is None else "read"))
            if window is None:
                del entry["date_window"]
            else:
                entry["date_window"] = window
    if isinstance(timing := plan.get("timing"), list):
        # A date without a readable period is still something to show and check, but it limits nothing by itself.
        kept, moved = [], []
        for entry in timing:
            if isinstance(entry, dict) and "date_window" in entry:
                entry["mode"] = "window"
            elif isinstance(entry, dict) and entry.get("order_by_date"):
                entry["mode"] = "rank"
                entry.pop("precision", None)
            elif not isinstance(entry, dict):
                open_condition(_words(entry))
                continue
            elif _words(entry) is None:
                open_condition(None)
                continue
            else:
                if entry.get("id") not in unread and (entry.get("mode") == "window" or set(entry) - _PLAIN_TIMING):
                    # It names a period that is not where a period belongs.
                    entry["id"] = entry["id"].strip()[:80] if isinstance(entry.get("id"), str) and entry["id"].strip() else _words(entry)[:80]
                    unread.append(entry["id"])
                    limits.append(_words(entry))
                moved.append({**({"role": "required_for_inclusion"} if entry.get("id") in unread else {}),
                              **{key: entry[key] for key in ("id", "label", "role", "request_excerpt") if key in entry}})
                continue
            if isinstance(entry, dict) and "event" not in entry:
                entry["event"] = "schedule" if entry["mode"] == "window" else "other"
            kept.append(entry)
        plan["timing"] = kept
        if moved:
            fields = plan.get("fields")
            plan["fields"] = [*moved, *(fields if isinstance(fields, list) else ())]
    for _ in range(_MAX_REPAIRS):
        try:
            # Numbers and flags written as text come back as numbers and flags.
            plan = adapter.validate_python(plan)
            break
        except ValidationError as failure:
            error = failure.errors(include_url=False)[0]
        steps, missing = _walk(plan, error["loc"])
        if missing is not None:
            holder = steps[-1][0][steps[-1][1]] if steps else plan
            if not steps and missing in _DEFAULTS:
                plan[missing] = _DEFAULTS[missing]()
                continue
            if missing in ("id", "label") and isinstance(holder, dict) and _named(holder):
                continue
            if missing == "event" and isinstance(holder, dict):
                holder["event"] = "other"
                continue
        if not steps:
            plan = None
            break
        container, key = steps[-1]
        value = container[key]
        correction = _corrected(key, value, error) if missing is None else None
        if missing is None and error["type"] == "too_long" and isinstance(value, list):
            # What does not fit is named, so the answer never looks complete without it.
            limits.extend(filter(None, map(_words, value[error["ctx"]["max_length"]:])))
        if correction is not None and correction != value or isinstance(correction, bool) and correction is not value:
            container[key] = correction
            notes.append(f"{key}: read")
        else:
            if isinstance(value, Mapping):
                # How many are wanted and how the answer is headed limit no item.
                if steps[0][1] == "timing" and isinstance(key, int):
                    open_condition(_words(value))
                elif key not in ("requested_count", "answer"):
                    limits.append(_words(value))
            elif key in _CONDITIONS and isinstance(container, Mapping):
                limits.append(_words(container))
            del container[key]
            notes.append(f"{key}: left out" if isinstance(key, str) else f"entry {key}: left out")
    else:
        plan = None
    if plan is None:
        return None
    taken = {field["id"] for field in (*plan["fields"], *(plan.get("timing") or ()))}
    # First, so that a long list of details never pushes a condition out.
    plan["fields"] = [*(field for field in conditions if field["id"] not in taken), *plan["fields"]]
    if not (plan["fields"] or plan.get("answer") or plan.get("timing")):
        plan["fields"] = [{"id": "answer", "label": description[:80], "presentation": "synthesis"}]
        notes.append("fields: replaced by the goal")
    if (room := MAX_RESEARCH_FIELDS - len(plan.get("timing") or ()) - ("answer" in plan)) < len(plan["fields"]):
        limits.extend(map(_words, plan["fields"][max(0, room):]))
        plan["fields"] = plan["fields"][:max(0, room)]
        notes.append("fields: too many")
    return {**plan, **checks}


def _goal_kind(row):
    """The kind of a goal that only reads, else None. An unknown kind can be something to do, so it is never a fact."""
    kind = row.get("kind")
    if kind in (None, "", [], {}):
        return "fact"
    # No spelling is guessed here. "act" is one letter from "fact".
    name = re.sub(r"[\s-]+", "_", kind.strip()).lower() if isinstance(kind, str) else None
    return next((known for known in _goal_schema()["kind"]["enum"] if known in READ_ONLY_KINDS and name in (known, known + "s")), None)


def repaired_goal(row, clock, *, identity, request="", searches=""):
    """A new read-only goal whose plan can be read, the limits it lost, the details whose time was not read, and notes.
    No goal if there is none.
    """
    if (kind := _goal_kind(row)) is None:
        return None, (), (), ()
    notes, limits, unread = [], [], []
    if kind != row.get("kind", "fact"):
        notes.append("kind: read")
    plan = row.get("itemized")
    texts = [text.strip() for text in (row.get("description"), searches, row.get("id")) if isinstance(text, str) and text.strip()]
    if not texts:
        return None, (), (), ()
    description = texts[0][:1200]
    if row.get("description") != description:
        notes.append("description: replaced")
    goal = {"id": identity, "description": description, "kind": kind}
    if (required := {True: True, "true": True, False: False, "false": False}.get(
            row.get("required") if isinstance(row.get("required"), (bool, str)) else None)) is not None:
        goal["required"] = required
    for key in [key for key in row if key not in _GOAL_KEYS]:
        if key in _goal_schema() and Draft202012Validator(_goal_schema()[key]).is_valid(row[key]):
            goal[key] = row[key]
        else:
            notes.append(f"{key}: {'moved' if key in _plan_parts() else 'left out'}")
    if isinstance(plan, list) and len(plan) == 1:
        plan = plan[0]
    # Parts of the list plan that stand beside it belong inside it.
    if beside := {key: row[key] for key in row if key in _plan_parts() and key not in _GOAL_KEYS}:
        plan = {**beside, **(plan if isinstance(plan, Mapping) else {})}
    if isinstance(plan, Mapping):
        read = _read_itemized(plan, _plan_adapter(), description, clock, notes, limits, unread)
        if read is not None:
            goal["itemized"] = read
        else:
            limits.append("the details of the list")
    elif plan is not None:
        limits.append(_words(plan) or "the details of the list")
        notes.append("itemized: left out")
    limits = list(dict.fromkeys(limit[:200] for limit in limits if limit))[:12]
    # Only words the person wrote join the goal. The planner's own go to the writer as names of what was not checked.
    said = [limit for limit in limits if title_key(limit) and title_key(limit) in title_key(request)
            and title_key(limit) not in title_key(description)]
    if said:
        goal["description"] = f"{description} ({'; '.join(said)})"[:1200]
    return goal, tuple(limits), tuple(unread), tuple(notes)


# What a goal lost while its plan was read. Kept with the goal, also when a follow-up takes it over.
LOST_LIMITS = ("unread_limits", "unread_times")


def with_lost_limits(rows, source):
    """Goal declarations with the limits that were lost earlier, for a follow-up. The strict check never sees them."""
    lost = {row["id"]: {key: row[key] for key in LOST_LIMITS if row.get(key)} for row in source
            if isinstance(row, Mapping) and isinstance(row.get("id"), str)}
    return [{**row, **lost.get(row["id"], {})} for row in rows]


def unread_limits_rule(outcomes):
    """What the writer has to say about limits that could not be read. Empty when every limit was read."""
    limits = list(dict.fromkeys(limit for row in outcomes.values() for limit in row.get("unread_limits") or ()))
    if not limits:
        return ""
    return ("\nThese parts of the request could not be checked: " + json.dumps(limits, ensure_ascii=False)
            + ". Say so in the answer in plain words. Never state or suggest that an item meets them, unless a cited page "
            "shows it for that item, and leave out an item that a cited page shows does not meet them.")


@lru_cache(maxsize=1)
def _plan_adapter():
    from nullion.request_outcomes import _ResearchPlan

    return TypeAdapter(_ResearchPlan)


@lru_cache(maxsize=1)
def _goal_schema():
    from nullion.request_outcomes import scope_properties

    return scope_properties()["required_outcomes"]["items"]["properties"]


def _plan_schema():
    from nullion.request_outcomes import _research_plan_schema

    return _research_plan_schema(True)


@lru_cache(maxsize=1)
def _plan_parts():
    return frozenset(_plan_schema()["properties"])


_TEXT_LISTS = ("capabilities", "tool_names", "required_tool_names", "artifact_extensions", "connector_app_ids",
               "initial_public_pages", "backup_public_pages", "named_site_search_pages", "site_values")


def _readable_rows(rows):
    """Goals as the scope step needs them. The goals themselves are read by apply_new_plan."""
    kept = []
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        if "kind" in row and not isinstance(row["kind"], str):
            row = {key: value for key, value in row.items() if key != "kind" or value}
            if "kind" in row:
                row["kind"] = "unreadable"
        beside = {key: row[key] for key in row if key in _plan_parts() and key not in _GOAL_KEYS}
        if beside and "itemized" not in row and row.get("kind", "fact") in READ_ONLY_KINDS:
            row = {**{key: value for key, value in row.items() if key not in beside}, "itemized": beside}
        kept.append(row)
    return kept


def readable_scope(arguments):
    """The scope request with each argument in the type it needs. The same object when nothing had to change.

    An argument that cannot be read is left out, as if it was not sent. Nothing is ever added to what was asked for.
    """
    from nullion.tools import MAX_PUBLIC_SEARCH_BATCH

    read = {key: value for key, value in arguments.items() if value is not None}
    for key in _TEXT_LISTS:
        if key in read:
            value = [read[key]] if isinstance(read[key], str) else read[key]
            if isinstance(value, (list, tuple)):
                read[key] = [text for text in value if isinstance(text, str) and text.strip()]
            else:
                del read[key]
    if "initial_public_search" in read:
        value = read["initial_public_search"]
        value = [value] if isinstance(value, (str, Mapping)) else value
        searches = [row for row in value if isinstance(row, str) and row.strip()
                    or isinstance(row, Mapping) and isinstance(row.get("query"), str) and row["query"].strip()
                    ] if isinstance(value, list) else []
        read["initial_public_search"] = searches[:MAX_PUBLIC_SEARCH_BATCH]
    if "required_outcomes" in read:
        value = read["required_outcomes"]
        read["required_outcomes"] = _readable_rows([value] if isinstance(value, Mapping) else value
                                                   if isinstance(value, list) else [])
    if isinstance(mode := read.get("tracking_mode"), list) and len(mode) == 1:
        mode = mode[0]
    if mode is not None and mode in ("", "none", []):
        del read["tracking_mode"]
    elif mode is not None:
        # Any other value is refused as before. It decides whether the user is asked first.
        read["tracking_mode"] = mode if isinstance(mode, str) else "unreadable"
    if read == arguments:
        return arguments
    logger.warning("A scope request had parts that could not be read as written: %s", ", ".join(
        key if key in _known_names() else "unknown part" for key in arguments
        if key not in read or read[key] != arguments[key]))
    return read


@lru_cache(maxsize=1)
def _known_names():
    from nullion.request_outcomes import scope_properties
    from nullion.research_recording import _schema_words

    return frozenset(_schema_words([{"properties": scope_properties()}, _plan_schema()]) | {
        "goal", "goals", "initial_public_search", "tracking_mode", *_TEXT_LISTS})


def _fact_goal_text(searches, tools):
    """What a plan without a readable goal is about: its own searches. Only where nothing but reading pages was chosen."""
    if not isinstance(searches, list) or not tools or not set(tools) <= {"browser_read_pages", "web_search"}:
        return ""
    return "; ".join(dict.fromkeys(row if isinstance(row, str) else row["query"] for row in searches))[:1200]


def apply_new_plan(apply, outcomes, arguments, *, clock=None, updates=None, request=None, searches=None, tools=()):
    """Apply a scope's goals. Returns the goals, the declarations used, notes, and the goals that stay refused.

    `apply(outcomes, arguments)` is the strict check. It decides every time. This only offers it a readable form.
    """
    failures = (ValueError, TypeError, KeyError, IndexError, ValidationError)
    searched = _fact_goal_text(searches, tools) if arguments.get("capabilities") == ["web"] and not outcomes else ""
    rows = arguments.get("required_outcomes")
    if searched and isinstance(rows, list) and rows and all(isinstance(row, Mapping) and row.get("required") is False
                                                            and _goal_kind(row) for row in rows):
        # Something has to answer the question. A plan of extras alone would count as done before it starts.
        rows = [{key: value for key, value in row.items() if key != "required"} for row in rows]
        arguments = {**arguments, "required_outcomes": rows}
    if searched and (not rows or isinstance(rows, list) and not any(isinstance(row, Mapping) for row in rows)
                     or not isinstance(rows, (list, Mapping))):
        # Searches without a goal still answer something. Without a goal, nothing would check the answer.
        arguments = {**arguments, "required_outcomes": [{"id": "goal", "description": searched}]}
    try:
        return apply(outcomes, arguments), {**arguments, "outcome_updates": updates or []}, (), []
    except failures as failure:
        refused = failure
    if "required_outcomes" not in arguments:
        raise refused
    rows = arguments["required_outcomes"]
    rows = rows if isinstance(rows, list) else [rows]
    used, notes, errors, current = [], [], [], outcomes

    def refuse(row, problem):
        identity = row.get("id") if isinstance(row, Mapping) else None
        errors.append({"id": identity if isinstance(identity, str) else None, "error": str(problem)[:600],
                       "error_type": type(problem).__name__})

    taken = {row["id"] for row in rows if isinstance(row, Mapping) and isinstance(row.get("id"), str)}
    for row in rows:
        if not isinstance(row, Mapping):
            refuse(row, refused)
            continue
        try:
            current = apply(current, {**arguments, "required_outcomes": [row]})
            used.append(row)
            continue
        except failures as failure:
            problem = failure
        identity = row.get("id")
        if isinstance(identity, str) and identity in current:
            goal, *_ = repaired_goal(row, clock, identity=identity, request=request or "", searches=searched)
            if goal and goal["description"] == current[identity]["description"]:
                try:
                    # The same plan sent again.
                    if apply(current, {**arguments, "required_outcomes": [goal]}) == current:
                        continue
                except failures:
                    pass
            # Other words can mean another goal. The open one stays, and the planner hears that this one was not added.
            refuse(row, problem if "Use a new ID" in str(problem) else ValueError(
                "This outcome ID is already open and stays as it is. Use a new ID for additional work."))
            continue
        if isinstance(identity, int) and not isinstance(identity, bool):
            identity = str(identity)
        if not isinstance(identity, str) or not identity.strip():
            identity = next(name for number in range(1, 99) if (name := f"goal-{number}") not in taken and name not in current)
        goal, limits, unread, changed = repaired_goal(row, clock, identity=identity.strip()[:120], request=request or "", searches=searched)
        attempts = [goal] if goal else []
        if goal and "itemized" in goal:
            shared = {key: value for key, value in goal["itemized"].items() if key not in _FIXED_ITEMS}
            attempts += [{**goal, "itemized": shared}, {key: goal[key] for key in goal if key != "itemized"}]
        for attempt in attempts:
            if attempt["id"] in current:
                continue
            try:
                current = apply(current, {**arguments, "required_outcomes": [attempt]})
            except failures:
                changed = (*changed, "itemized: reduced")
                continue
            if attempt is not goal:
                limits = (*limits, *_lost_with(goal["itemized"], attempt.get("itemized")))
            if limits:
                current[attempt["id"]]["unread_limits"] = list(dict.fromkeys(limits))[:12]
            if unread:
                # The writer's word is not enough here: no item can be confirmed for a time that nobody read.
                current[attempt["id"]]["unread_times"] = list(unread)
            used.append(attempt)
            notes.extend(changed)
            break
        else:
            refuse(row, problem)
    # Names of plan details only. The person's words stay out of the log, also when they stand where a name belongs.
    notes = [note if note.partition(":")[0] in _known_names() or re.fullmatch(r"entry \d+: left out", note)
             else "unknown part: left out" for note in notes]
    logger.warning("A plan had details that could not be read as written: %s", ", ".join(notes) or "none")
    return current, {**arguments, "required_outcomes": used, "outcome_updates": updates or []}, tuple(notes), errors


def _lost_with(plan, kept):
    """What the strict check still refused, named for the writer."""
    parts = [*(plan.get("item_sources") or ()), *(plan.get("requested_subjects") or ())]
    if kept is None:
        parts += [*(plan.get("timing") or ()), *(field for field in plan["fields"] if field.get("role") == "required_for_inclusion")]
    return [words[:200] for part in parts if (words := _words(part))]

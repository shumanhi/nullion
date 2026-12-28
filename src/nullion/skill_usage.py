"""Ways through websites that worked: saved per site, found by address, set aside when they stop working."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from heapq import nlargest
import re
from urllib.parse import urlsplit, urlunsplit

from nullion.redaction import redact_text
from nullion.skills import SKILL_WRITE_DELETE_CONSENT_STEP, BrowserSkillSource, SiteStep, SkillRecord

MAX_SITE_FAILURES = 2
_MAX_STEPS = 20
_NUMBER = re.compile(r"\d{5,}")
_STEP_RESULTS = frozenset({"choices", "another_page", "page_changed"})


def _site(url: str) -> tuple[str, str]:
    parts = urlsplit(url)
    return (parts.hostname or "").removeprefix("www."), parts.path.rstrip("/") or "/"


def _still_works(skill: SkillRecord) -> bool:
    return skill.browser_source.failures < MAX_SITE_FAILURES


def _last_used(skill: SkillRecord) -> float:
    moment = skill.browser_source.last_worked_at or skill.updated_at
    return moment.timestamp() if moment else 0


def site_skills(store, *, owner: str, url: str, limit: int = 3) -> tuple[SkillRecord, ...]:
    """Saved ways through the site of this address, closest page first."""
    host, path = _site(url)

    def closeness(skill: SkillRecord) -> tuple[int, float]:
        shared = 0
        for ours, saved in zip(path.split("/"), _site(skill.browser_source.start_url)[1].split("/")):
            if ours != saved:
                break
            shared += 1
        return shared, _last_used(skill)

    return tuple(nlargest(limit, (
        skill for skill in getattr(store, "skills", {}).copy().values()
        if host and skill.browser_source and skill.browser_source.owner == owner
        and _site(skill.browser_source.start_url)[0] == host and _still_works(skill)
    ), key=closeness))


def _clean(value: object, limit: int = 120) -> str:
    return redact_text(" ".join(str(value or "").split()))[:limit]


def record_site_result(
    store, *, owner: str, start_url: str, title: str, worked: bool, steps=(), obstacles=(), result_path: str = "",
) -> SkillRecord | None:
    """Keep one record per owner, site, start page and result page. A failure only marks a record that exists."""
    from nullion.builder_memory import _page_can_be_saved

    title = _clean(title)
    try:
        parts = urlsplit(start_url)
        host = parts.hostname if parts.port is None else f"{parts.hostname}:{parts.port}"
        start_url = urlunsplit((parts.scheme, host or "", parts.path or "/", "", ""))
        result_path = _NUMBER.sub("*", _clean(urlsplit(result_path).path, 300))
    except ValueError:
        return None
    # A page of one account or order is no start for the next question, and its number is private.
    if not owner or not title or _NUMBER.search(parts.path) or not _page_can_be_saved(start_url):
        return None
    now = datetime.now(UTC)
    found = next((
        skill for skill in store.skills.values()
        if (known := skill.browser_source) and known.owner == owner and known.result_path == result_path
        and _site(known.start_url) == _site(start_url)
    ), None)
    if not worked:
        if found is not None:
            found.browser_source = replace(
                found.browser_source, last_failed_at=now, failures=found.browser_source.failures + 1)
            found.updated_at = now
        return found
    way = tuple(
        SiteStep(_clean(step.kind, 40), _clean(step.name), _clean(step.method, 40),
                 step.leads_to if step.leads_to in _STEP_RESULTS else "")
        for step in tuple(steps)[:_MAX_STEPS] if _clean(step.name))
    if not way:
        return None
    source = BrowserSkillSource(
        owner, start_url, result_path, way,
        tuple(dict.fromkeys(text for item in tuple(obstacles)[:5] if (text := _clean(item)))),
        last_worked_at=now, last_failed_at=found.browser_source.last_failed_at if found else None)
    readable = [" ".join(filter(None, (step.method, step.kind, f'"{step.name}"'))) for step in way]
    if found is not None:
        found.browser_source, found.steps, found.updated_at = source, readable, now
        return found
    from nullion.runtime import create_skill_result

    site = _site(start_url)[0]
    return create_skill_result(
        store, title=title, summary=f"A way through {site} that worked", trigger=f"Tasks on {site}",
        steps=readable, tags=["website"], actor="builder_auto", browser_source=source,
    ).skill


def recent_browser_skills(store, *, owner: str) -> tuple[SkillRecord, ...]:
    """Ways through a website that worked. A skill that only describes an answer has none, and its start page is no search."""
    records = getattr(store, "skills", {})
    return tuple(nlargest(
        8,
        (skill for skill in records.copy().values()
         if skill.browser_source and skill.browser_source.steps
         and skill.browser_source.owner == owner and _still_works(skill)),
        key=_last_used,
    ))


def browser_skills_for_principal(store, principal_id):
    """Build the current owner-scoped catalog, also when resuming a saved turn."""
    from nullion.runtime_config import _env_enabled

    if not principal_id or not getattr(store, "skills", None) or not _env_enabled("NULLION_SKILL_LEARNING_ENABLED"):
        return ()
    from nullion.connections import workspace_id_for_principal
    from nullion.memory import memory_owner_for_workspace

    return recent_browser_skills(store, owner=memory_owner_for_workspace(workspace_id_for_principal(principal_id)))


def fresh_browser_receipt(result):
    from nullion.tools import normalize_tool_status

    return (normalize_tool_status(result.status) == "completed" and not result.error
            and isinstance(result.output, dict)
            and not result.output.get("terminal_user_action_required")
            and result.output.get("goal_status") != "blocked"
            and not result.output.get("reused_from")
            and not any((result.response_requirements or {}).get(key)
                        for key in ("_retained_observation", "_native_reused_observation")))


class BrowserSkillUsage:
    """A selected skill becomes active on a fresh read of its starting page."""

    def __init__(self, results=()):
        self._pending = {}
        self.used = {}
        for result in results:
            self.observe(result)

    def observe(self, result):
        from nullion.search_coverage import browser_navigation_destinations, observed_source_urls

        if not fresh_browser_receipt(result):
            return False
        if result.tool_name == "request_tool_scope":
            skill = result.output.get("learned_browser_skill")
            if isinstance(skill, dict) and all(isinstance(skill.get(k), str) and skill[k].strip()
                                                for k in ("skill_id", "title", "start_url")):
                if skill["skill_id"] not in self.used:
                    self._pending[skill["start_url"]] = (skill["skill_id"], skill["title"])
            return False
        if not self._pending or not result.tool_name.startswith("browser_"):
            return False
        direct, followed = browser_navigation_destinations([result])
        visited = set(direct) | {target for _, target in followed}
        if (result.tool_name not in {"browser_read_pages", "browser_run_task"}
                or result.output.get("result_kind") == "source_observations"):
            visited.update(observed_source_urls(result.output, tool_name=result.tool_name))
        matched = self._pending.keys() & visited
        for url in sorted(matched):
            identity, title = self._pending.pop(url)
            self.used[identity] = title
        return bool(matched)


def selected_browser_skill(skills: tuple[SkillRecord, ...], skill_id: object) -> dict[str, object]:
    for skill in skills:
        if skill.skill_id == skill_id and skill.browser_source:
            return {
                "skill_id": skill.skill_id,
                "title": skill.title,
                "start_url": skill.browser_source.start_url,
                "steps": [step[:300] for step in skill.steps[:12]],
                "guidance": (
                    "Reuse this starting page and the relevant read-only steps with live browser tools. "
                    "Confirm the destination and use fresh controls and data for the current inputs. "
                    "If the page has changed, use the current page state. "
                    + SKILL_WRITE_DELETE_CONSENT_STEP
                ),
            }
    return {}


__all__ = [
    "BrowserSkillUsage",
    "browser_skills_for_principal",
    "fresh_browser_receipt",
    "recent_browser_skills",
    "record_site_result",
    "selected_browser_skill",
    "site_skills",
]

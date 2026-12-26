"""Shared learned-skill usage hints for chat surfaces."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from functools import lru_cache
from heapq import nlargest
from typing import TypedDict

from langgraph.graph import END, START, StateGraph

from nullion.skills import SKILL_WRITE_DELETE_CONSENT_STEP, SkillRecord

LEARNED_SKILL_INJECT_MIN_SCORE = 4
DEFAULT_LEARNED_SKILL_USAGE_LIMIT = 3

@dataclass(frozen=True, slots=True)
class LearnedSkillUsageHint:
    title: str
    titles: tuple[str, ...]
    prompt: str


class _SkillUsageState(TypedDict, total=False):
    skill_id: str
    explicitly_selected: bool
    should_include: bool


def _skill_usage_selection_node(state: _SkillUsageState) -> dict[str, object]:
    return {
        "should_include": bool(state.get("explicitly_selected") and state.get("skill_id")),
    }


@lru_cache(maxsize=1)
def _compiled_skill_usage_graph():
    graph = StateGraph(_SkillUsageState)
    graph.add_node("selection", _skill_usage_selection_node)
    graph.add_edge(START, "selection")
    graph.add_edge("selection", END)
    return graph.compile()


def _skill_usage_decision(skill_id: str) -> bool:
    final_state = _compiled_skill_usage_graph().invoke(
        {"skill_id": skill_id, "explicitly_selected": True},
        config={"configurable": {"thread_id": "learned-skill-usage"}},
    )
    return bool(final_state.get("should_include"))


def build_learned_skill_usage_hint(
    store,
    user_message: str,
    *,
    skill_ids: Iterable[str] | None = None,
    min_score: int = LEARNED_SKILL_INJECT_MIN_SCORE,
    limit: int | None = DEFAULT_LEARNED_SKILL_USAGE_LIMIT,
) -> LearnedSkillUsageHint | None:
    """Build a learned-skill prompt only from explicit structured skill IDs.

    Free-form user prompts are intentionally not token-matched here. Callers that
    want a learned skill to influence routing must pass IDs selected by a typed
    UI action, command, runtime plan, or another verified structured signal.
    """
    if not skill_ids:
        return None
    stored_skills = getattr(store, "skills", None)
    if not isinstance(stored_skills, dict):
        return None
    selected = []
    seen: set[str] = set()
    for skill_id in skill_ids:
        normalized_id = str(skill_id or "").strip()
        if not normalized_id or normalized_id in seen:
            continue
        skill = stored_skills.get(normalized_id)
        if skill is None:
            continue
        if not _skill_usage_decision(normalized_id):
            continue
        selected.append(skill)
        seen.add(normalized_id)
        if limit is not None and len(selected) >= limit:
            break
    if not selected:
        return None
    prompt_sections: list[str] = ["Relevant learned skills:"]
    for skill_index, skill in enumerate(selected, start=1):
        steps_text = "\n".join(f"    {index + 1}. {step}" for index, step in enumerate(skill.steps))
        prompt_sections.append(
            f"{skill_index}. {skill.title}\n"
            f"   Trigger: {skill.trigger}\n"
            f"   Follow these steps:\n{steps_text}"
        )
    prompt_sections.append(f"Consent guard: {SKILL_WRITE_DELETE_CONSENT_STEP}")
    titles = tuple(skill.title for skill in selected)
    return LearnedSkillUsageHint(
        title=titles[0],
        titles=titles,
        prompt=(
            "\n".join(prompt_sections)
            + "\n"
            f"Adapt as needed for the user's specific request."
        ),
    )


def recent_browser_skills(store, *, owner: str) -> tuple[SkillRecord, ...]:
    records = getattr(store, "skills", {})
    return tuple(nlargest(
        8,
        (skill for skill in records.copy().values() if skill.browser_source and skill.browser_source.owner == owner),
        key=lambda skill: skill.updated_at.timestamp() if skill.updated_at else 0,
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
    "DEFAULT_LEARNED_SKILL_USAGE_LIMIT",
    "LEARNED_SKILL_INJECT_MIN_SCORE",
    "LearnedSkillUsageHint",
    "build_learned_skill_usage_hint",
    "recent_browser_skills",
    "browser_skills_for_principal",
    "fresh_browser_receipt",
    "selected_browser_skill",
]

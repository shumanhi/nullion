"""The lasting rules on found links stand with the instructions, and only the list of links at the end."""

from __future__ import annotations

import pytest

from nullion.agent_turn.prepare import _state_link_rules_once
from nullion.agent_turn.request import _ModelPrompt, _SourceContext
from nullion.reasoning_guidance import DISCOVERED_SOURCE_GUIDANCE, RESEARCH_STOPPING_GUIDANCE

RULES = (DISCOVERED_SOURCE_GUIDANCE, RESEARCH_STOPPING_GUIDANCE)


def system_after(system, *, message={"role": "user", "content": []}, description="", tools=True):
    prompt = _ModelPrompt(options={"system": system, "tools": [{"name": "read", "description": description}] if tools else []})
    _state_link_rules_once(_SourceContext(discovery_message=message), prompt)
    return prompt.options["system"]


def test_each_rule_stands_once_however_often_it_is_prepared():
    first = system_after("Antworte kurz.")
    assert first.startswith("Antworte kurz.") and all(first.count(rule) == 1 for rule in RULES)
    assert system_after(first) == first


def test_a_rule_that_a_tool_already_states_is_not_repeated():
    assert RESEARCH_STOPPING_GUIDANCE not in system_after("", description=RESEARCH_STOPPING_GUIDANCE)


@pytest.mark.parametrize("options", [{"message": None}, {"tools": False}])
def test_without_found_links_or_tools_nothing_is_added(options):
    assert system_after("Antworte kurz.", **options) == "Antworte kurz."

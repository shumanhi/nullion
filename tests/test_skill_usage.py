from __future__ import annotations

from types import SimpleNamespace

from nullion.skills import SKILL_WRITE_DELETE_CONSENT_STEP, SkillRecord


def test_browser_skill_catalogue_keeps_other_workspace_skills_out_of_scope() -> None:
    from nullion.skill_usage import recent_browser_skills, selected_browser_skill
    from nullion.skills import BrowserSkillSource, SiteStep

    first = SkillRecord("mine", "Turnos", "Buscar turnos", "Seleccionar Ari", ["Elige Ari."],
                        browser_source=BrowserSkillSource("workspace:one", "https://example.test/public/1",
                                                          steps=(SiteStep("button", "Ari", "click"),)))
    second = SkillRecord("theirs", "Rendez-vous", "Consulter", "Choisir un créneau", ["Choisis Ari."],
                         browser_source=BrowserSkillSource("workspace:two", "https://example.test/public/2"))
    legacy = SkillRecord("legacy", "Check availability", "Find slots", "Find slots", ["Open calendar."])
    # Written from an answer, without one step that was taken on the website.
    described = SkillRecord("described", "Trenes", "Horarios", "Ver horarios", ["Lee la página."],
                            browser_source=BrowserSkillSource("workspace:one", "https://example.test/public/3"))
    store = SimpleNamespace(skills={record.skill_id: record for record in (first, second, legacy, described)})

    available = recent_browser_skills(store, owner="workspace:one")
    assert available == (first,)
    assert selected_browser_skill(available, "theirs") == {}
    assert selected_browser_skill(available, "legacy") == {}
    selected = selected_browser_skill(available, "mine")
    assert selected["start_url"] == first.browser_source.start_url
    assert SKILL_WRITE_DELETE_CONSENT_STEP in selected["guidance"]

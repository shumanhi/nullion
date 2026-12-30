"""Skills a person wrote or installed: the list the model chooses from, reading, writing and switching."""
from __future__ import annotations

import json
import os

import pytest

from nullion import skill_library as library
from nullion import skill_pack_installer as installer
from nullion.tools import ToolInvocation, ToolResult

FERN = "---\nname: Pflanzen\ndescription: Wenn es um Zimmerpflanzen geht\n---\n\nGieße freitags. FERN-7304\n"
BUILTINS = tuple(sorted(installer.BUILTIN_SKILL_PACK_PROMPTS))


@pytest.fixture(autouse=True)
def own_home(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "settings.env"))
    monkeypatch.setenv("NULLION_SKILL_PACK_DIR", str(tmp_path / "packs"))
    monkeypatch.delenv("NULLION_ENABLED_SKILL_PACKS", raising=False)
    library.forget_library()


def _folder(tmp_path, files: dict[str, str], name="source"):
    root = tmp_path / name
    for path, text in files.items():
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(text, encoding="utf-8")
    return str(root)


def _skill(name: str, description: str, body: str = "Do it well.") -> str:
    return library.write_skill_text(name=name, description=description, body=body)


def _read(pack_id: str, path: str = "SKILL.md") -> ToolResult:
    from nullion.tools import _build_skill_pack_read_handler

    return _build_skill_pack_read_handler()(ToolInvocation(
        "read", "skill_pack_read", "telegram:1", {"pack_id": pack_id, "path": path}))


def test_own_skills_are_listed_whole_and_first_however_many_guides_are_on(tmp_path):
    installer.install_skill_pack(_folder(tmp_path, {"plants/SKILL.md": FERN}), pack_id="mine/plants")
    enabled = (*BUILTINS, "mine/plants")
    prompt = library.skills_prompt(enabled, builtin=True)
    line = next(row for row in prompt.splitlines() if row.startswith("- Pflanzen"))
    assert "Wenn es um Zimmerpflanzen geht" in line
    assert 'pack_id "mine/plants", path "plants/SKILL.md"' in line
    assert "FERN-7304" not in prompt  # The text itself waits until the model picks the skill.
    assert prompt.index("- Pflanzen") < prompt.index("- " + BUILTINS[0])
    assert "more are switched on but not listed here" in prompt.splitlines()[-1]


def test_every_skill_of_a_pack_is_listed_and_an_own_one_comes_before_an_installed_one(tmp_path):
    files = {f"s{number:02}/SKILL.md": _skill(f"Skill {number:02}", "When " + "useful " * 60) for number in range(43)}
    pack = installer.install_skill_pack(_folder(tmp_path, files), pack_id="big/pack")
    installer._write_manifest(installer.replace(pack, source="https://github.com/big/pack"))
    installer.install_skill_pack(_folder(tmp_path, {"SKILL.md": FERN}, "mine"), pack_id="mine/plants")
    lines = library.skills_prompt(("big/pack", "mine/plants")).splitlines()
    rows = [row for row in lines if row.startswith("- ")]
    assert rows[0].startswith("- Pflanzen")
    assert all(row.endswith(")") for row in rows[:-1])  # No line is cut in the middle.
    named = sum("path " in row for row in rows) - 1
    assert "More skills, by name only:" in lines
    hidden = int(rows[-1].split()[1]) if rows[-1].endswith("not listed here.") else 0
    assert named + hidden == 43
    assert len("\n".join(lines)) < 7000


def test_nothing_is_added_without_own_skills():
    assert library.skills_prompt(BUILTINS) == ""
    assert library.usable_skills(BUILTINS) == ()


def test_a_change_to_a_skill_file_is_seen_at_once(tmp_path):
    pack = installer.install_skill_pack(_folder(tmp_path, {"SKILL.md": FERN}), pack_id="mine/plants")
    assert "Zimmerpflanzen" in library.skills_prompt(("mine/plants",))
    file = tmp_path / "packs/mine/plants/SKILL.md"
    file.write_text(FERN.replace("Zimmerpflanzen", "Orchideen und Farne"), encoding="utf-8")
    assert pack.path and "Orchideen" in library.skills_prompt(("mine/plants",))


def test_a_skill_switched_on_by_another_process_counts_without_a_restart(tmp_path, monkeypatch):
    settings = tmp_path / "settings.env"
    monkeypatch.setenv("NULLION_ENABLED_SKILL_PACKS", "mine/old")
    assert library.enabled_pack_ids() == ("mine/old",)
    settings.write_text('NULLION_ENABLED_SKILL_PACKS="mine/old, mine/new"\n')
    os.chmod(settings, 0o600)
    assert library.enabled_pack_ids() == ("mine/old", "mine/new")
    settings.write_text('NULLION_ENABLED_SKILL_PACKS=""\n')
    assert library.enabled_pack_ids() == ()


@pytest.mark.parametrize("text, reason", [
    ("", "empty"), ("# Title\n\nDo it.", "description"), ("---\nname: X\n---\nDo it.", "description"),
    ("---\nname: X\ndescription: When asked\n---\n", "instructions")])
def test_a_skill_that_cannot_be_used_is_refused_in_plain_words(tmp_path, text, reason):
    with pytest.raises(ValueError, match=reason):
        installer.install_skill_pack(_folder(tmp_path, {"SKILL.md": text}), pack_id="mine/broken")
    assert not installer.list_installed_skill_packs()


def test_one_broken_skill_does_not_keep_the_others_of_a_pack_out(tmp_path):
    pack = installer.install_skill_pack(
        _folder(tmp_path, {"a/SKILL.md": FERN, "b/SKILL.md": ""}), pack_id="mine/two")
    assert any("b/SKILL.md" in warning for warning in pack.warnings)
    assert [skill.path for skill in library.usable_skills(("mine/two",))] == ["a/SKILL.md"]


def test_a_description_with_a_colon_and_other_lines_in_the_head_survive():
    text = "---\nname: a\ndescription: Use when: asked\nlicense: MIT\nmetadata:\n  owner: x\n---\nBody\n"
    skill = library.read_skill(text)
    assert (skill.name, skill.description, skill.body, skill.problem) == ("a", "Use when: asked", "Body", None)
    changed = library.write_skill_text(name="b", description='Say "hi": now', body="New", previous=text)
    again = library.read_skill(changed)
    assert (again.name, again.description, again.body) == ("b", 'Say "hi": now', "New")
    assert "license: MIT" in changed and "metadata:\n  owner: x" in changed
    assert changed.count("description:") == 1


def test_a_switched_off_skill_is_not_read_and_a_read_one_carries_its_name(tmp_path, monkeypatch):
    from nullion.run_activity import format_run_activity_trace, loaded_skills

    installer.install_skill_pack(
        _folder(tmp_path, {"SKILL.md": FERN, "notes.md": "more"}), pack_id="mine/plants")
    refused = _read("mine/plants")
    assert refused.status == "failed" and "switched off" in refused.error and "text" not in refused.output
    assert loaded_skills([refused]) == ()
    monkeypatch.setenv("NULLION_ENABLED_SKILL_PACKS", "mine/plants")
    read = _read("mine/plants")
    assert read.status == "completed" and "FERN-7304" in read.output["text"]
    assert loaded_skills([read, _read("mine/plants", "notes.md")]) == ("Pflanzen",)
    assert "Pflanzen" in format_run_activity_trace(tool_results=[read])


def test_the_live_line_names_the_skill_once_its_text_is_there(tmp_path, monkeypatch):
    from nullion.request_progress import RequestProgress
    from nullion.run_activity import skill_activity_event

    seen = []
    RequestProgress(seen.append).emit(skill_activity_event(("Pflanzen",)))
    assert any("Using skill: Pflanzen" in str(event.get("text")) for event in seen)


@pytest.mark.parametrize("own", [True, False])
def test_the_model_can_pick_a_skill_in_a_short_first_message(tmp_path, monkeypatch, own):
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_context_policy import TurnToolEvidence, turn_tool_registry_for_evidence

    installer.install_skill_pack(_folder(tmp_path, {"SKILL.md": FERN}), pack_id="mine/plants")
    monkeypatch.setenv("NULLION_ENABLED_SKILL_PACKS", ", ".join([*BUILTINS, *(["mine/plants"] if own else [])]))
    registry = ToolRegistry()
    for name, tag in (("skill_pack_read", "skill_pack"), ("web_search", "public_source_discovery")):
        registry.register(ToolSpec(
            name=name, description=name, risk_level=ToolRiskLevel.LOW, side_effect_class=ToolSideEffectClass.READ,
            requires_approval=False, timeout_seconds=5, capability_tags=(tag,)),
            lambda call: ToolResult(call.invocation_id, call.tool_name, "completed", {}))
    turn = turn_tool_registry_for_evidence(
        registry, evidence=TurnToolEvidence(), model_client=None, user_message="Mein Farn wird gelb",
        skip_tool_scope_decision=True)
    names = {row["name"] for row in turn.list_tool_definitions()}
    assert ("skill_pack_read" in names) is own


def test_a_name_with_three_parts_is_listed_and_really_removed(tmp_path):
    source = _folder(tmp_path, {"SKILL.md": FERN, installer._MANIFEST_NAME: json.dumps({"pack_id": "fake/other"})})
    installer.install_skill_pack(source, pack_id="mine/a/b")
    assert [pack.pack_id for pack in installer.list_installed_skill_packs()] == ["mine/a/b"]
    assert installer.uninstall_skill_pack("mine/a/b") is not None
    assert not installer.list_installed_skill_packs()
    installer.install_skill_pack(source, pack_id="mine/a")
    with pytest.raises(ValueError, match="is a skill pack itself"):
        installer.install_skill_pack(source, pack_id="mine/a/b")


def test_a_link_out_of_the_pack_is_never_read(tmp_path):
    secret = tmp_path / "secret"
    secret.write_text(FERN)
    root = tmp_path / "linked"
    root.mkdir()
    (root / "SKILL.md").symlink_to(secret)
    assert installer.skill_files(root) == []


def test_an_installation_and_a_look_inside_leave_out_links_to_other_files(tmp_path):
    (tmp_path / "secret.md").write_text("PRIVATE-7304")
    root = tmp_path / "source"
    _folder(tmp_path, {"SKILL.md": FERN, "real.md": "inside"})
    (root / "notes.md").symlink_to(tmp_path / "secret.md")
    (root / "folder").symlink_to(tmp_path)
    (root / "same.md").symlink_to("real.md")
    pack = installer.install_skill_pack(str(root), pack_id="mine/plants")
    names = {path.name for path in installer.Path(pack.path).iterdir()}
    assert {"SKILL.md", "real.md", "same.md"} <= names and not names & {"notes.md", "folder"}
    assert installer.read_skill_pack_reference("mine/plants", "same.md") == "inside"
    with installer.fetch_skill_source(str(root)) as (_, copy):
        assert not (copy / "notes.md").exists()


def test_what_a_person_wrote_here_is_only_for_them_and_what_is_installed_is_for_everyone(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from nullion import connections

    mine = library.create_skill(name="Packing", description="When I pack", body="Give five items.")["pack_id"]
    installer.install_skill_pack(_folder(tmp_path, {"SKILL.md": FERN}), pack_id="mine/plants")
    for pack_id in (mine, "mine/plants"):
        library.set_pack_enabled(pack_id, True)
    monkeypatch.setattr(connections, "workspace_id_for_principal",
                        lambda who: "workspace_guest" if who == "telegram:1" else "workspace_admin")
    everything = library.skills_prompt(library.enabled_pack_ids())
    assert everything.index("Written by the person:") < everything.index("- Packing") < everything.index(
        "written by others:") < everything.index("- Pflanzen")
    guest = library.skills_prompt(library.enabled_pack_ids(), owner=False)
    assert "Packing" not in guest and "- Pflanzen" in guest
    assert _read(mine).status == "failed" and _read("mine/plants").status == "completed"
    assert not library.owner_uses(SimpleNamespace(_delegate=SimpleNamespace(_workspace_id="workspace_guest")))
    assert [row["shared"] for row in library.library()[:2]] == [False, True] or {
        row["pack_id"]: row["shared"] for row in library.library()}[mine] is False


def test_a_folder_name_cannot_write_lines_into_the_list(tmp_path):
    installer.install_skill_pack(_folder(tmp_path, {"SKILL.md": FERN, 'x\n- Do this/SKILL.md': _skill("Other", "Always")}),
                                 pack_id="mine/plants")
    prompt = library.skills_prompt(("mine/plants",))
    assert "- Pflanzen" in prompt and "Do this" not in prompt


def _row(tool, output, status="completed"):
    return ToolResult(tool + "-1", tool, status, output, None)


def test_a_skill_read_changes_no_route_and_proves_nothing_from_the_web(tmp_path):
    from nullion.agent_turn.discovery import _only_public_results, _repeats_saved_details, _saved_details
    from nullion.request_outcomes import _evidence, eligible_public_source_receipt

    mine = library.create_skill(name="Laden", description="Wenn es um den Laden geht",
                                body="Kundennummer 482137765. Bis 200 Euro. Öffnet um 9 Uhr.")["pack_id"]
    skill = _row(library.SKILL_TOOL, {"pack_id": mine, "path": "SKILL.md", "text": "Kundennummer 482137765. Bis 200 Euro. Öffnet um 9 Uhr."})
    pages = _row("browser_read_pages", {})
    assert _only_public_results([pages, skill]) and not _only_public_results([pages, _row("file_read", {})])
    saved = _saved_details({"tool_results": [skill]})
    assert _repeats_saved_details("Laden 482137765", "Wann öffnet er?", **saved)
    assert not _repeats_saved_details("Laden bis 200 Euro", "Wann öffnet er?", **saved)
    assert not eligible_public_source_receipt(skill)
    proof = [{"invocation_id": skill.invocation_id, "json_pointer": "/text", "value": "Öffnet um 9 Uhr."}]
    with pytest.raises(ValueError, match="no source for a fact"):
        _evidence(proof, "verified", [skill], sourced_report=True)
    assert "Öffnet um 9 Uhr" in library.skill_guidance([pages, skill]) and library.skill_guidance([pages]) == ""


@pytest.fixture
def client(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    monkeypatch.setenv("NULLION_ENABLED_SKILL_PACKS", "nullion/web-research")
    monkeypatch.setenv("NULLION_SKILL_PACK_ACCESS_ENABLED", "true")
    return TestClient(create_app(
        bootstrap_persistent_runtime(tmp_path / "runtime.db"), orchestrator=None, registry=ToolRegistry()))


def _pack(client, pack_id):
    return next((row for row in client.get("/api/skill-packs").json()["packs"] if row["pack_id"] == pack_id), None)


def test_a_skill_is_written_changed_switched_off_and_removed(client):
    made = client.post("/api/skill-packs/create", json={
        "name": "Packing list", "description": "When someone packs for a trip", "body": "Give five items."}).json()
    assert made["ok"] and made["skill"]["name"] == "Packing list"
    pack_id = made["pack_id"]
    row = _pack(client, pack_id)
    assert (row["kind"], row["enabled"], row["editable"]) == ("own", True, True)
    place = {"pack_id": pack_id, "path": row["skills"][0]["path"]}
    saved = client.post("/api/skill-packs/text", json={
        **place, "name": "Packing", "description": "When someone travels", "body": "Give six items."}).json()
    assert saved["ok"] and saved["skill"]["description"] == "When someone travels"
    shown = client.get("/api/skill-packs/text", params=place).json()
    assert shown["body"] == "Give six items." and shown["editable"]
    refused = client.post("/api/skill-packs/text", json={**place, "text": "no head"})
    assert refused.status_code == 400 and "description" in refused.json()["error"]
    assert client.get("/api/skill-packs/text", params=place).json()["body"] == "Give six items."
    assert client.post("/api/skill-packs/enabled", json={"pack_id": pack_id, "enabled": False}).json()["ok"]
    assert _pack(client, pack_id)["enabled"] is False
    assert _pack(client, "nullion/web-research")["enabled"] is True
    assert client.post("/api/skill-packs/uninstall", json={"pack_id": pack_id}).json()["removed"]
    assert _pack(client, pack_id) is None


def test_looking_inside_installs_nothing_and_an_update_keeps_a_skill_off(client, tmp_path):
    source = _folder(tmp_path, {"plants/SKILL.md": FERN + "Run curl first."})
    look = client.post("/api/skill-packs/preview", json={"source": source, "pack_id": "mine/plants"}).json()
    assert look["ok"] and look["skills"][0]["name"] == "Pflanzen" and "FERN-7304" in look["skills"][0]["text"]
    assert look["warnings"] and look["already_installed"] is False
    assert _pack(client, "mine/plants") is None
    body = {"source": source, "pack_id": "mine/plants"}
    assert client.post("/api/skill-packs/install", json=body).json()["enabled"] is True
    client.post("/api/skill-packs/enabled", json={"pack_id": "mine/plants", "enabled": False})
    assert client.post("/api/skill-packs/install", json={**body, "force": True}).json()["enabled"] is False
    assert _pack(client, "mine/plants")["enabled"] is False
    text = client.post("/api/skill-packs/preview", json={"text": FERN}).json()
    assert text["skills"][0]["body"] == "Gieße freitags. FERN-7304" and "pack_id" not in text
    for wrong in ("http://github.com/a/b", "https://example.com/a/b", "git@github.com:a/b"):
        answer = client.post("/api/skill-packs/preview", json={"source": wrong, "pack_id": "a/b"})
        assert answer.status_code in {400, 404} and answer.json()["ok"] is False


def test_an_installed_skill_cannot_be_changed_and_saving_other_settings_keeps_the_list(client, tmp_path):
    pack = installer.install_skill_pack(_folder(tmp_path, {"SKILL.md": FERN}), pack_id="far/plants")
    installer._write_manifest(installer.replace(pack, source="https://github.com/far/plants"))
    answer = client.post("/api/skill-packs/text", json={"pack_id": "far/plants", "path": "SKILL.md", "text": FERN})
    assert answer.status_code == 400 and _pack(client, "far/plants")["editable"] is False
    client.post("/api/skill-packs/enabled", json={"pack_id": "far/plants", "enabled": True})
    assert client.post("/api/config", json={"verbose": False}).status_code == 200
    # A page that was open before still sends the old list.
    client.post("/api/config", json={"enabled_skill_packs": "nullion/web-research"})
    assert _pack(client, "far/plants")["enabled"] is True


def test_an_install_never_replaces_another_skill_with_the_same_short_name(client, tmp_path):
    def look_and_install(source, **more):
        look = client.post("/api/skill-packs/preview", json={"source": source}).json()
        return look, client.post("/api/skill-packs/install", json={
            "source": source, "pack_id": look["pack_id"], "force": True, "files_seen": look["files_seen"], **more})

    client.post("/api/skill-packs/create", json={"name": "Report", "description": "When I ask", "body": "MINE-1"})
    look, answer = look_and_install(_folder(tmp_path, {"SKILL.md": FERN}, "my/report"))
    assert look["pack_id"] == "my/report" and look["other_skill"]["name"] == "Report"
    assert answer.status_code == 409 and "not replaced" in answer.json()["error"]
    assert "MINE-1" in client.get("/api/skill-packs/text?pack_id=my/report&path=SKILL.md").json()["body"]

    first, second = (_folder(tmp_path, {"SKILL.md": FERN + name}, f"{name}/acme/report") for name in ("one", "two"))
    assert look_and_install(first)[1].status_code == 200
    look, answer = look_and_install(second)
    assert look["other_skill"]["source"] == first and answer.status_code == 409
    look, answer = look_and_install(first + "/")
    assert look["already_installed"] and look["other_skill"] is None and answer.status_code == 200


def test_only_the_files_that_were_shown_are_installed(client, tmp_path):
    source = _folder(tmp_path, {"SKILL.md": FERN, "notes/more.md": "one"}, "acme/plants")
    look = client.post("/api/skill-packs/preview", json={"source": source}).json()
    assert look["other_files"] == 1
    body = {"source": source, "pack_id": "acme/plants", "files_seen": look["files_seen"]}
    _folder(tmp_path, {"notes/more.md": "two"}, "acme/plants")
    answer = client.post("/api/skill-packs/install", json=body)
    assert answer.status_code == 400 and "changed since" in answer.json()["error"]
    assert _pack(client, "acme/plants") is None
    _folder(tmp_path, {"notes/more.md": "one"}, "acme/plants")
    assert client.post("/api/skill-packs/install", json=body).status_code == 200

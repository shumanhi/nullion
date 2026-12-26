"""Evidence and control state stay scoped to their owning capture."""
from hypothesis import example, given, settings, strategies as st


@given(st.sampled_from(["南口", "Σ", "Ա", "صباح", "19:45"]), st.integers(2, 15), st.booleans())
@settings(deadline=2000)
@example("南口", 2, False)
def test_repeated_display_label_is_not_a_row_selector(label, count, grouped):
    from nullion.tools import ToolResult
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_excerpt_reference

    pub = PublicationEvidence()
    native = {}
    refs = []
    pointer = "/documents/0/text" if grouped else "/text"
    for key in ("a", "b"):
        text = "\n".join([label, key] * count)
        url = "https://example.test/shared"
        if grouped:
            output = dict(result_kind="browser_page_collection", documents=[
                dict(text=text, url=url, atomic_text_capture=True)])
        else:
            output = dict(result_kind="browser_rendered_text", text=text, length=len(text),
                          rendered_text_verified=True, page_url=url)
        result = ToolResult(key, "browser_read_pages" if grouped else "browser_extract_text", "completed", output)
        native[key] = result
        refs.append(register_excerpt_reference(result, pointer, 0, text, publication=pub))
    pub.admit(refs)
    for key, identity in zip(native, refs):
        citation = dict(evidence_ref=identity, quote=label)
        (anchor, meta), issue = pub.resolve(citation, native, item_title=True)
        assert not issue and anchor["invocation_id"] == key and anchor["value"] == label
        assert meta["scope"][0] == "shared_title"
        assert pub.resolve(citation, native)[0] is None
        assert pub.resolve(citation, {}, item_title=True)[0] is None


@given(st.sampled_from(["partial", "answered", "blocked"]), st.booleans(), st.booleans(),
       st.booleans(), st.booleans(), st.sampled_from(["report", "alternative_source", "user_input"]),
       st.booleans())
def test_partial_resume_requires_unresolved_work_and_new_state(status, unknown, blocker, waiting, live, route, changed):
    from types import SimpleNamespace
    from nullion.plugins.browser_plugin.adaptive_browser import _remaining_interaction
    evidence = SimpleNamespace(goal_status=status, user_choice=waiting, unknowns=["Σ"] if unknown else [],
                               next_action=route, blocker="⛔" if blocker else None, pending_controls=[],
                               pages=[{"controls": [{"label": "南"}, {"label": "北"}]}])
    current = {"actions": [{"target": "x", "focused": True}] if live else [], "text": "南"}
    expected = status == "partial" and route == "report" and live and unknown and not waiting and not blocker
    assert bool(_remaining_interaction(evidence, current, None)) == expected
    assert _remaining_interaction(evidence, current, None, final=True) is None
    assert _remaining_interaction(evidence, current, None, inspected=True) is None
    previous = dict(current, text="北" if changed else "南", viewport=2)
    assert bool(_remaining_interaction(evidence, current, previous)) == (expected and changed)
    evidence.pending_controls = [{"source_id": 0, "control_index": 1}]
    assert bool(_remaining_interaction(evidence, current, previous)) == (not waiting)
    evidence.goal_status = "answered"
    evidence.unknowns = []
    assert bool(_remaining_interaction(evidence, current, previous, final=True)) == (not waiting)


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_current_tab_navigation_hands_off_only_its_own_read(completed, selected, blocked, session, available):
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.tools import ToolResult, ToolRegistry
    from nullion.agent_turn.destinations import _control_handoff
    registry = ToolRegistry()
    register_browser_tools(registry)
    tools = ["browser_navigate", "browser_snapshot"]
    scope = dict(selected_tool_names=tools if selected else tools[:1],
                 available_tools=tools if available else tools[:1])
    row = ToolResult("nav", "browser_navigate", "completed", dict(
        result_kind="browser_navigation", session_id="abc" if session else None,
        state_verification=dict(navigation_completed=completed, controls_verified=False),
        goal_status="blocked" if blocked else None))
    step = _control_handoff([row], scope, registry)
    assert bool(step) == (completed and selected and not blocked and session and available)
    if step:
        assert step.kind == "pending_controls" and step.invocation_id == "nav" and step.refresh_session == "abc"


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_select_control_is_also_an_interaction(disabled, dropdown, selected, unavailable):
    from types import SimpleNamespace
    from nullion.plugins.browser_plugin.adaptive_browser import _remaining_interaction
    evidence = SimpleNamespace(user_choice=None, pending_controls=[], goal_status="partial",
                               next_action="report", unknowns=["時刻"], blocker=None)
    current = dict(actions=[], controls=[dict(tag="SELECT" if dropdown else "INPUT", disabled=disabled,
                                              options=[dict(selected=selected, disabled=unavailable)])])
    assert bool(_remaining_interaction(evidence, current, None)) == (dropdown and not disabled and not selected and not unavailable)


@given(st.lists(st.uuids().map(str), unique=True, min_size=1, max_size=12), st.integers(0, 12))
def test_stalled_actions_preserve_alternative_live_ids(ids, count):
    from nullion.plugins.browser_plugin.adaptive_browser import _alternative_controls

    actions = [{"target": key, "name": "同名"} for key in ids]
    stalled = {(key, "click", ()) for key in ids[:count]}
    assert _alternative_controls({"actions": actions}, stalled) == actions[count:]
    assert _alternative_controls({"actions": actions}, set()) == actions


@settings(deadline=None)
@given(current=st.booleans(), selected=st.booleans(), control=st.booleans(), compact=st.booleans(),
       size=st.integers(0, 24))
@example(current=True, selected=True, control=False, compact=True, size=12)
def test_blocked_page_text_follows_capture_not_model_role(current, selected, control, compact, size):
    from nullion.research_presentation import research_read_limits
    from nullion.source_observation_contract import compact_source_observations
    from nullion.tools import ToolResult

    body = "場所\n" + "選択可能な項目の一覧です。\n" * size + "選択できません\n入力し直してください"
    row = dict(source_id=17, captured_at=9., source_url="https://test.example/",
               evidence_kind="source_blocker", semantic_role="interface_control", value=body, quote=body,
               text_selection=dict(source_id=17 if selected else 12, start_line=1, end_line=size + 3))
    if control:
        row.update(control_index=0, control_state={"value": "private"})
    out = dict(result_kind="source_observations", page_url=row["source_url"], goal_status="blocked",
               report_status="blocked", current_source_id=17 if current else 18, observations=[row],
               blocker="private", next_action="report")
    if compact:
        out = compact_source_observations(out)
    answer = research_read_limits(None, [ToolResult("観測", "browser_run_task", "completed", out)])
    assert ("選択できません" in answer) == (current and selected and not control)
    assert "private" not in answer

"""Offline diagnostics. In Docker run python -m tests.replay_research research-*.json.

Only the recorded reply is graded. Rebuilding evidence from history is a
partial replay, never proof of a new model response or live success.
Optional probe files carry a recorded timing field and selected public
excerpts with URL and zero-based half-open line ranges from saved history.
"""
from datetime import date
import json
import sys
from pathlib import Path
from types import SimpleNamespace

from nullion.agent_turn.writer import _record_projection_options
from nullion.request_outcomes import required_itemized_source_urls
from nullion.research_budget import ResearchBudget
from nullion.research_evidence_nodes import PublicationEvidence
from nullion.retained_work_context import research_document_context
from nullion.tools import ToolResult
from tests.e2e.test_live_stage_web_research_efficiency import assert_research_reply


def replay_timing(proof):
    """Compare recorded timing with a controlled alternative on exact excerpts."""
    from nullion.research_dates import regular_open_days, schedule_starts
    from nullion.research_presentation import ResearchItemField
    from nullion.request_outcomes import _project_captured_fact

    field = proof['field']
    window = field['date_window']
    rows = []
    for sample in proof['excerpts']:
        text = sample['excerpt']
        slot = ResearchItemField(field['label'], field['kind'], None)
        claim = {'publication_status': 'supported', 'evidence': {'quote': text}}

        def project(definition, **kwargs):
            result = _project_captured_fact(slot, definition, claim, text, sample['url'], **kwargs)
            if result.statement and not result.confirmed:
                row['unconfirmed_excerpt'] = result.statement
            return result.value

        row = {'source': sample['url'], 'lines': sample['lines']}
        if proof['probe'] == 'hours':
            row['recorded_plan_value'] = project(field)
            row['weekdays_mon_zero'] = sorted(regular_open_days(text))
            row['if_opening_hours'] = project({**field, 'date_window': {**window, 'match': 'opening_hours'}})
        elif proof['probe'] == 'calendar':
            # A requested day is not evidence of the year of a listing.
            day = date.fromisoformat(window['start'])
            row['recorded_plan_value'] = project(field)
            starts = schedule_starts(text, calendar_day=day)
            row['if_calendar_day_verified'] = project(field, calendar_day=day, starts=starts) if starts else None
        else:
            starts = schedule_starts(text)
            row['starts'] = [stamp.isoformat() for stamp in starts]
            row['recorded_plan_value'] = project(field, starts=starts)
        rows.append(row)
    return dict(case=proof['case_id'], recorded_fulfilled=proof['fulfilled'], writer_replayed=False,
                recorded_match=window.get('match'), excerpts=rows,
                limitation='Selected history excerpts only. No claim binding, calendar verification or new delivery.')


def replay(proof):
    if 'probe' in proof:
        return replay_timing(proof)
    if 'case_id' not in proof or 'reviews' not in proof:
        return dict(recorded_pass=None, reason='missing review history', writer_replayed=False)
    try:
        assert_research_reply(proof, lambda *_: None)
        accepted = True
    except AssertionError:
        accepted = False
    summary = dict(case=proof['case_id'], recorded_pass=accepted, writer_replayed=False,
                   complete=proof['reviews'][-1]['complete_items'] if proof['reviews'] else None)
    if not proof.get('packets'):
        return dict(summary, reason='missing projection metrics')
    results = [ToolResult(**row) for row in proof['turn']['tool_results']]
    outcomes = {goal['id']: goal for row in results if row.tool_name == 'request_tool_scope' and row.status == 'completed'
                for goal in ((row.output or {}).get('request_outcomes') or {}).get('outcomes', ())}
    if proof['reviews']:
        from nullion.research_item_review import ranking_shortfall

        final = proof['reviews'][-1]
        summary.update(recorded_fulfilled=proof['turn'].get('response_fulfilled'),
                       rendered=final.get('rendered_items'), eligible=final.get('eligible_items'),
                       missing=final.get('missing_required_fields'), unpublished=final.get('unpublished_fields'))
        for counts in final.get('ranking_coverage', ()):
            plan = outcomes.get(counts['outcome'], {}).get('itemized', {})
            field = next((f for f in plan.get('fields', ()) if f['id'] == counts['field']), None)
            gap = ranking_shortfall(plan, field, counts['dated_items'], counts['approximate_date_items']) if field else None
            summary.setdefault('ranking', []).append({**counts, 'recomputed_remaining': gap})
    packet = proof['packets'][-1]
    urls = required_itemized_source_urls(SimpleNamespace(outcomes=outcomes), proof['prompt'])
    reads = [row.output for row in results if row.tool_name == 'browser_read_pages' and isinstance(row.output, dict)]
    truncated = sum(bool(output.get('truncated')) or (output.get('history_projection') or {}).get('complete') is False
                    for output in reads)
    candidates = {}
    diagnostics = {}
    budget = ResearchBudget(source_names={'browser_read_pages', 'web_search'})
    research_document_context(
        results, budget.source_completed, max_chars=packet['evidence_packet_limit'],
        include_inspected_text=True, allow_partial_documents=True, allow_partial_pages=True,
        markdown_links=True, **_record_projection_options(list(outcomes.values()), urls),
        displayed_candidate_titles=candidates, displayed_excerpts={}, displayed_source_links={},
        publication=PublicationEvidence(), diagnostics=diagnostics,
    )
    return dict(summary,
                shortened_batches=truncated, recorded_titles=packet['offered_candidate_titles'],
                limitation='Projection from history only. Raw writer selections and evidence IDs unavailable.',
                reconstructed_titles=len(candidates), recorded_schedules=packet.get('projected_scheduled_records'),
                reconstructed_schedules=diagnostics.get('projected_scheduled_records'))


if __name__ == '__main__':
    if not __debug__:
        raise SystemExit('Assertions must be enabled')
    cases = (json.loads(Path(path).read_text()) for path in sys.argv[1:]) if sys.argv[1:] else json.load(sys.stdin)
    for case in cases:
        print(json.dumps(replay(case)))

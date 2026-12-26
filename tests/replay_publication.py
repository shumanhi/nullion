"""Offline only. python -m tests.replay_publication RECORDING_DIRECTORY EXECUTION_ID"""
from pathlib import Path
import sys

from pydantic import TypeAdapter

from nullion.research_item_review import _VerifiedResearchItem
from nullion.research_recording import read_recording

_RETAINED_ITEMS = TypeAdapter(list[_VerifiedResearchItem])


def _restore_evidence(entry):
    """Rehydrate the original graph from its native references, never from chat history."""
    from nullion.research_evidence_nodes import PublicationEvidence, EvidenceReference
    from nullion.tools import ToolResult

    results = [ToolResult(**row) for row in entry['results']]
    native = {r.invocation_id: r for r in results}
    # Ordinary factual answers use the citation catalog without an item graph.
    if not any(key in entry for key in ('captures', 'admitted', 'opened')):
        return results, None
    pub = PublicationEvidence()
    for invocation, identity, pointer, value, receipt, offset in entry['captures']:
        if pub.capture(native[invocation], identity, pointer, value, receipt, offset) != identity:
            raise ValueError('A recorded node could not be restored')
    pub.admit([EvidenceReference(x) for x in entry['admitted']])
    pub.opened_refs = tuple(EvidenceReference(x) for x in entry['opened'])
    return results, pub


def replay_submission(entry):
    from nullion.request_outcomes import apply_research_answer
    from nullion.workflow_recovery import WorkflowCheckpoint

    results, pub = _restore_evidence(entry)
    saved = entry['checkpoint']
    checkpoint = WorkflowCheckpoint.restore(saved, **{key: saved[key] for key in (
        'workflow_id', 'conversation_id', 'goal_digest')})
    if checkpoint.outcomes != saved['outcomes']:
        raise ValueError('Checkpoint lost its original plan')
    retained = _RETAINED_ITEMS.validate_python(entry['retained'])
    items = []
    diagnostics = {}
    answer = apply_research_answer(entry['proposal'], checkpoint, results, None,
        lambda result: result.invocation_id in entry['completed'], publication=pub,
        citation_catalog=entry['catalog'], displayed_excerpts=entry['displayed'],
        request_text=entry['request'], request_day=(entry['time_context'] or {}).get('accepted_local_date'),
        request_zone=(entry['time_context'] or {}).get('timezone'),
        retained_items=retained, verified_items=items, item_diagnostics=diagnostics, ranking_reviews=[])
    return answer, items, diagnostics


def check(entries):
    from jsonschema import ValidationError
    pending = None
    completed = 0
    exchanges = set()
    for entry in entries:
        if entry['event'] == 'exchange' and entry.get('payload') and 'response' in entry:
            exchanges.add(entry['iteration'])
        if entry['event'] == 'submit':
            if pending is not None:
                raise ValueError('Unpaired submission')
            if entry['iteration'] not in exchanges:
                raise ValueError('Missing original writer exchange')
            pending = entry
        elif entry['event'] in ('review', 'rejected'):
            if pending is None or entry['iteration'] != pending['iteration']:
                raise ValueError('Unpaired review')
            try:
                answer, items, _ = replay_submission(pending)
            except (TypeError, KeyError, ValueError, ValidationError) as error:
                if entry.get('error') != type(error).__name__:
                    raise
            else:
                if entry['event'] != 'review' or answer != entry['answer'] or len(items) != len(entry['items']):
                    raise ValueError(f"Different publication at iteration {entry['iteration']}")
            completed += 1
            pending = None
    if pending is not None or not completed or entries[-1]['event'] != 'terminal':
        raise ValueError('Incomplete publication recording')
    return completed


class CaptureIndex:
    """Search one offline replay by native ID, keeping each writer view separate."""

    def __init__(self, entries):
        from nullion.research_ranking import PassageIndex

        self.rows = []
        def passages():
            for entry in entries:
                if entry["event"] != "submit":
                    continue
                shown = set(entry.get("admitted", ()))
                for invocation, identity, pointer, value, _, offset in entry.get("captures", ()):
                    self.rows.append(dict(iteration=entry["iteration"], invocation=invocation, evidence_id=identity,
                                          pointer=pointer, offset=offset, displayed=identity in shown))
                    yield value

        self.index = PassageIndex(passages())

    def search(self, query, limit=20):
        """Use Tantivy query syntax. A match is a diagnostic lead, never a citation."""
        return [self.rows[i] for i in self.index.search(query, limit)]


if __name__ == '__main__':
    events = list(read_recording(Path(sys.argv[1]), sys.argv[2]))
    if len(sys.argv) > 3:
        import json

        index = CaptureIndex(events)
        for query in sys.argv[3:]:
            print(json.dumps(index.search(query), ensure_ascii=False))
    else:
        print(check(events), 'matching publications')


def replay_writer(exchange, submission, outcomes, views):
    """Replay a recorded public document answer from the raw provider return, offline."""
    from copy import deepcopy
    from types import SimpleNamespace
    from tests.writer_rounds import write_research
    from nullion.request_outcomes import research_answer_definition
    from nullion.retained_work_context import index_displayed_candidates
    from nullion.source_context_projection import native_detail_title

    if exchange['iteration'] != submission['iteration'] or exchange['execution'] != submission['execution']:
        raise ValueError('Wrong exchange')
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    options = deepcopy(exchange['payload'])
    options['tools'] = [definition]
    candidates = {}
    results, publication = _restore_evidence(submission)
    if publication is not None:
        views = deepcopy(views)
        native = {r.invocation_id: r.output.get('documents', ()) for r in results}
        detail = set()
        for view in views:
            for doc in view.get('documents', ()):
                if ref := doc.get('title_evidence_ref'):
                    # The compact prompt can omit the title text while retaining its node.
                    node = publication.store.get_node(ref)
                    doc.setdefault('title', node.text)
                    if any(native_detail_title(d) == node.text and d.get('url') == doc.get('source_url')
                           for d in native[node.ref_doc_id]):
                        detail.add(ref)
        plans = [o['itemized'] for o in outcomes.values() if o.get('itemized')]
        index_displayed_candidates(views, candidates, publication=publication, detail_titles=detail,
                                   articles_as_items=bool(plans) and all(p.get('articles_as_items') for p in plans))
    response = write_research(lambda **_: deepcopy(exchange['response']), options, definition,
                              outcomes=outcomes, candidates=candidates, opened_refs=submission.get('opened', ()))
    call, = [b for b in response['content'] if b.get('name') == definition['name']]
    return call['input']

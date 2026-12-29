"""Replay kept real answers offline, without a model. Run it for every change that touches an answer.

python -m tests.replay_publication ANSWERS             show each kept answer that comes out differently, and fail
python -m tests.replay_publication ANSWERS --accept    take what comes out now, after reading every difference
python -m tests.replay_publication ANSWERS --keep RECORDINGS RUN NAME

ANSWERS is a private, encrypted folder outside of the repository. RECORDINGS is the .research-replay folder of an
installation, and RUN the beginning of a folder name in it.
"""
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


def replay_answer(entries):
    """What the person reads, from the model's recorded return and the recorded pages, through the code of a real turn."""
    from nullion.page_answer import PageEvidence, prepare_prose
    from nullion.request_outcomes import apply_research_answer, name_unopened_pages_once
    from nullion.tools import ToolResult
    from nullion.workflow_recovery import WorkflowCheckpoint

    entry = next((row for row in reversed(entries) if row['event'] == 'submit'), entries[-1])
    exchange = next((row for row in reversed(entries) if row['event'] == 'exchange' and row.get('response')
                     and row['timestamp'] < entry['timestamp']), None)
    results = [ToolResult(**row) for row in entry['results']]
    done = set(entry.get('completed') or [row.invocation_id for row in results if row.status == 'completed'])
    if saved := entry.get('checkpoint'):
        checkpoint = WorkflowCheckpoint.restore(saved, **{key: saved[key] for key in ('workflow_id', 'conversation_id', 'goal_digest')})
    else:
        # A turn that ended without a submission kept only its plan.
        plan = next(row.output['request_outcomes']['outcomes'] for row in reversed(results)
                    if row.tool_name == 'request_tool_scope' and (row.output or {}).get('request_outcomes'))
        checkpoint = WorkflowCheckpoint('replay', 'replay', 'replay', outcomes={
            row['id']: {**row, 'status': 'pending', 'evidence': []} for row in plan})
    request = entry.get('request') or ''
    pages = PageEvidence(results, lambda row: row.invocation_id in done,
                         request=' '.join((request, *(row['description'] for row in checkpoint.outcomes.values()))))
    proposal, itemized = entry.get('proposal'), bool((entry.get('proposal') or {}).get('items'))
    if not itemized:
        form = {'name': 'present_research_answer', 'input_schema': {'type': 'object', 'properties': {}}}
        response = prepare_prose({'tools': [form], 'messages': []}, form, outcomes=checkpoint.outcomes, evidence=pages,
                                 native={row.invocation_id: row for row in results}).decode(exchange['response'])
        proposal = next((block['input'] for block in response['content'] if block.get('type') == 'tool_use'), None)
        if proposal is None:
            return ''.join(block.get('text') or '' for block in response['content'])
    # Recordings from before 2026-12-28 hold the menu below the answer under its old name. It is no part of this text.
    proposal = {key: value for key, value in proposal.items() if key != 'follow_up'}
    # Recordings from before 2026-12-28 hold the menu below the answer under its old name. It is no part of this text.
    proposal = {key: value for key, value in proposal.items() if key != 'follow_up'}
    clock = entry.get('time_context') or {}
    lists = dict(verified_items=[], item_diagnostics={}, ranking_reviews=[], headline=proposal.get('headline')) if itemized else {}
    answer = apply_research_answer(
        proposal, checkpoint, results, None, lambda row: row.invocation_id in done, read_attempts=results,
        citation_catalog=pages.addresses, displayed_excerpts=entry.get('displayed') or {}, request_text=request,
        request_day=clock.get('accepted_local_date'), request_zone=clock.get('timezone'), pages=pages, **lists)
    checks = {key: value for key in ('unknown_prices', 'split_values', 'search_only', 'still_open') if (value := getattr(pages, key, None))}
    return name_unopened_pages_once(answer) + (f'\n\nChecks: {checks}' if checks else '') + '\n'


def keep(answers, recordings, run, name):
    """Copy one recorded run into the kept set, because recordings expire after a week."""
    import json
    import zlib

    from nullion.research_recording import _cipher

    found, = [folder for folder in recordings.iterdir() if folder.is_dir() and folder.name.startswith(run)]
    answers.mkdir(mode=0o700, parents=True, exist_ok=True)
    reader, writer = _cipher(recordings), _cipher(answers)
    (answers / name).mkdir(mode=0o700)
    for path in sorted(found.glob('*.enc')):
        entry = json.loads(zlib.decompress(reader.decrypt(path.read_bytes())))
        # The model's instructions hold saved memory, and no replay needs them.
        entry.pop('payload', None)
        (answers / name / path.name).write_bytes(writer.encrypt(zlib.compress(json.dumps(entry).encode())))


def replay_kept(answers, accept=False):
    """The names of the kept answers that come out differently."""
    import difflib
    import json
    import zlib

    from nullion.research_recording import _cipher

    cipher, different = _cipher(answers), []
    for folder in sorted(row for row in answers.iterdir() if row.is_dir()):
        entries = [json.loads(zlib.decompress(cipher.decrypt(path.read_bytes()))) for path in sorted(folder.glob('*.enc'))]
        wanted = folder / 'answer'
        before = cipher.decrypt(wanted.read_bytes()).decode() if wanted.exists() else ''
        now = replay_answer(entries)
        if now != before:
            different.append(folder.name)
            print(f'\n=== {folder.name}', *difflib.unified_diff(before.splitlines(), now.splitlines(), 'before', 'now', lineterm=''), sep='\n')
            if accept:
                wanted.write_bytes(cipher.encrypt(now.encode()))
    return different


if __name__ == '__main__':
    import os
    import tempfile

    folder, options = Path(sys.argv[1]).absolute(), sys.argv[2:]
    if options[:1] == ['--keep']:
        keep(folder, Path(options[1]), *options[2:])
    else:
        # Neither this Mac's settings nor its other files belong to the replay.
        os.environ.update(NULLION_HOME=tempfile.mkdtemp(), NULLION_BROWSER_SEARCH_ENGINES=' '.join(
            f'https://{engine}?q={{searchTerms}}' for engine in (
                'search.brave.com/search', 'www.google.com/search', 'www.bing.com/search', 'html.duckduckgo.com/html/')))
        changed = replay_kept(folder, accept='--accept' in options)
        print(f'{len(changed)} of {sum(row.is_dir() for row in folder.iterdir())} kept answers differ')
        sys.exit(bool(changed) and '--accept' not in options)

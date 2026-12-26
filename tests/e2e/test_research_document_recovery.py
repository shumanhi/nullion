"""Keep native page facts through the public answer and timeout routes."""
import html
import json
import os
import re
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate
from tests.workflow_provider_protocol import capture_proof, displayed_receipt, is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def quoted_fact(doc, quote):
    if doc.get('complete_text_evidence_ref'):
        return {'evidence_ref': doc['complete_text_evidence_ref'], 'quote': quote}
    blocks = doc.get('text_windows') or doc.get('evidence_blocks')
    return {'evidence_ref': blocks[0]['evidence_ref'], 'quote': quote}


@pytest.mark.parametrize('mode', ['verified', 'embedded_choice', 'cited_choice', 'tracking_menu', 'tracking_action', 'tracking_question', 'late_tracking_question', 'mixed_proof', 'shared_fact_only', 'mixed_stale', 'mixed_wrong_kind', 'wrong_kind', 'stale', 'omitted', 'optional_stale', 'late_source',
                                  'text_link', 'text_wrong_source', 'unscoped_page', 'unscoped_excerpt',
                                  'unscoped_authored', 'unscoped_rendered', 'unscoped_body'])
def test_web_research_assembles_citation_ids_without_another_model_call(tmp_path, monkeypatch, record_property, mode):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    opened = 'https://results.test/%E5%8C%97?tag=x%2Fy&order=2'
    listed = 'https://results.test/%E5%8D%97'
    explicit = 'https://results.test/primary'
    unbound_link = 'https://unrelated.test/debug-only'
    quote = '入場は午後八時です。'
    if mode == 'late_tracking_question':
        quote = 'On motion to suspend the rules and pass the bill, as amended Agreed to by the Yeas and Nays: (2/3 required): 419 - 4 (Roll no. 333).'
        opened = 'https://www.congress.gov/bill/119th-congress/house-bill/185/all-actions'

    unknown = 'E0000000000000000'
    reads = []
    unscoped = mode.startswith('unscoped_')
    text_read = mode in {'text_link', 'text_wrong_source', 'unscoped_rendered', 'unscoped_body'}
    if unscoped:
        quote = '施設一覧 • お知らせ • お問い合わせ'
    elif text_read:
        quote = '合計 ¥1180'
    text_document = f'会場の料金案内\n北\n{quote}\n南\n価格未掲載\n営業時間は午前九時から午後八時までです。'
    tool_name = 'browser_extract_text' if text_read else 'browser_read_pages'

    def read(invocation):
        reads.append(invocation.invocation_id)
        url = opened if len(reads) == 1 else explicit
        if text_read:
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_rendered_text', 'page_url': url, 'text': text_document,
                'length': len(text_document), 'record': {'url': url, 'text': text_document, 'selector': None},
                'document_title': '会場の料金案内',
                'selector': 'body' if mode == 'unscoped_body' else None,
                'links': [{'url': listed, 'text': '詳細'}],
                'link_coverage': {'scope_found': True, 'observed_count': 1, 'returned_count': 1, 'truncated': False},
            })
        document = {'url': url, 'text': quote, 'links': [{'url': listed}]}
        if mode == 'unscoped_excerpt':
            document['text'] = f'予定表\n{quote}\n会場情報'
        if not unscoped:
            document.update(selector='#actions' if mode == 'late_tracking_question' else '#hours', link_coverage={'scope_found': True})
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url}],
            'documents': [document],
            'diagnostics': {'url': unbound_link},
            **({'details': [{'source_page_url': url, 'price': '¥1180'}]} if mode == 'unscoped_page' else {}),
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec(tool_name, 'Read the selected sources', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=('web',)), read)

    if mode == 'late_tracking_question':
        from nullion.live_tracking_tools import register_live_tracker_tools
        register_live_tracker_tools(registry)

    class Model:
        steps = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=False):
                return response
            if is_tool_scope_request(kwargs):
                return {'stop_reason': 'end_turn', 'content': [
                    {'type': 'text', 'text': '{"capabilities":[],"confidence":1}'}]}
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': [tool_name],
                    **({'tracking_mode': 'clarify'} if mode in ('tracking_question', 'tracking_action', 'tracking_menu', 'embedded_choice', 'cited_choice') else {}),
                    'required_tool_names': [tool_name], 'required_outcomes': [
                        {'id': 'time', 'description': 'House vote tally' if mode == 'late_tracking_question' else '入場時間'},
                        {'id': 'opened', 'description': '確認した一次資料', 'kind': 'source_link',
                         'required': mode != 'optional_stale'},
                        {'id': 'listed', 'description': '掲載先', 'kind': 'listed_link'},
                        *([{'id': 'approval', 'kind': 'action', 'description': '監視の承認', 'required': False}]
                          if mode == 'tracking_action' else []),
                        *([{'id': 'price', 'description': '北の入場料金'}] if mode == 'unscoped_page' else []),
                    ]})
            if self.steps == 2:
                return call(tool_name, {})
            if mode == 'late_tracking_question' and self.steps == 4:
                return call('create_live_tracker', {'name': '監視',
                    'probe': [{'tool_name': tool_name, 'arguments': {}}],
                    'matcher': {'kind': 'semantic', 'instruction': '変更', 'history_mode': 'snapshot'}})
            if self.steps == 4 and mode == 'late_source':
                assert 'browser_read_pages' in {tool['name'] for tool in kwargs['tools']}
                reply = call('browser_read_pages', {'pages': [{'url': explicit, 'read_kind': 'text'}]})
                reply['content'][0]['id'] = 'second-source-read'
                return reply
            expected_steps = {3, 5} if mode == 'late_source' else {3}
            if self.steps not in expected_steps:
                time.sleep(4)
                pytest.fail('Citation correction made an extra provider call')
            inventory_text, = [part['text'] for message in kwargs['messages']
                               for part in message.get('content', []) if isinstance(part, dict)
                               and part.get('text', '').startswith('Citation inventory (')]
            inventory = json.loads(inventory_text.splitlines()[2])
            assert all(re.fullmatch(r'E[0-9a-f]{16}', key) for key in inventory)
            source_url = explicit if self.steps == 5 else opened
            open_id, = [key for key, row in inventory.items()
                        if row == {'kind': 'source_link', 'url': source_url}]
            if mode in ('embedded_choice', 'cited_choice'):
                assert any(t['name'] == 'PresentUserChoices' for t in kwargs['tools'])
                reply = call('PresentUserChoices', {'question': '間隔は？', 'options': ['毎時', '毎日']})
                text = f'{quote} [出典]([[{open_id}]])'
                if mode == 'embedded_choice':
                    reply['content'][0]['input']['question'] = text + '\n\n間隔は？'
                else:
                    reply['content'].insert(0, {'type': 'text', 'text': text + '\n\n間隔は？'})
                return reply
            list_id, = [key for key, row in inventory.items()
                        if row == {'kind': 'listed_link', 'url': listed}]
            source_id = list_id if unscoped else {
                'stale': unknown, 'optional_stale': unknown, 'wrong_kind': list_id,
            }.get(mode, open_id)
            if self.steps == 5:
                from tests.workflow_provider_protocol import displayed_documents
                fact = quoted_fact(displayed_documents(kwargs, reads[-1])[0], quote)
            else:
                output = displayed_receipt(kwargs, reads[0])['output']
                fact = quoted_fact(output if text_read else output['documents'][0], quote)
            if mode == 'late_tracking_question':
                return call('request_tool_scope', {'tracking_mode': 'live', 'capabilities': ['live_tracking'],
                    'tool_names': ['create_live_tracker'], 'required_tool_names': ['create_live_tracker'],
                    'required_outcomes': [{'kind': 'action', 'id': 'monitor', 'description': '監視'}],
                    'outcome_updates': [{'id': 'time', 'status': 'verified', 'evidence': [fact]}]})
            fact_evidence = [fact]
            if mode == 'verified':
                fact_evidence.insert(0, {'evidence_ref': open_id})
            elif mode == 'unscoped_authored':
                fact_evidence.append({'evidence_ref': open_id})
            updates = [{'id': 'time', 'status': 'verified', 'evidence': fact_evidence},
                       {'id': 'listed', 'status': 'verified', 'evidence': [{'evidence_ref': list_id}]}]
            if mode == 'unscoped_page':
                updates.append({'id': 'price', 'status': 'verified', 'evidence': [
                    {'evidence_ref': output['evidence_refs']['/details/0/price']},
                ]})
            early_partial = mode == 'omitted' or (mode == 'late_source' and self.steps == 3)
            if not early_partial:
                proof = ({'evidence_ref': list_id}
                         if mode == 'text_wrong_source' else {'evidence_ref': source_id})
                updates.append({'id': 'opened', 'status': 'verified', 'evidence': [proof]})
            summary = '北の合計は ¥1180 です。南の価格は掲載されていません。' if text_read else quote
            if mode == 'text_link':
                summary = ('`browser_extract_text` で確認した文書のタイトルは **“会場の料金案内.”** '
                           'session_id browser-session-opaque\n\n' + summary)
            links = f'[[{list_id}]] {listed}' if mode == 'text_link' else f'[[{list_id}]]'
            source_marker = f'[[{unknown if early_partial else source_id}]]'
            if mode == 'verified':
                source_marker = rf'[会場の案内 \[一次資料\]]({source_marker})'
            submission = {
                'answer': f'{summary} {links} {source_marker}'
                          + (f' [追加資料]({unbound_link})' if mode == 'verified' else ''),
                'findings': [{'text': quote, 'evidence': [fact]}] if not unscoped or mode == 'unscoped_authored' else [],
                'outcome_updates': updates,
            }
            if mode == 'tracking_menu':
                submission['answer'] += '\n\n間隔は？\n\n1. 毎時\n2. 毎日'
            if mode == 'mixed_proof':
                submission['outcome_updates'] = updates[:1]
                submission['proofs'] = [{'outcomes': ['time', 'opened', 'listed'], 'refs': [open_id, list_id]}]
            elif mode == 'shared_fact_only':
                submission['proofs'] = [{'outcomes': ['time', 'opened', 'listed'], 'refs': [fact['evidence_ref']]}]
            elif mode in {'mixed_stale', 'mixed_wrong_kind'}:
                submission['outcome_updates'] = updates[:2]
                unsupported = unknown if mode == 'mixed_stale' else list_id
                submission['proofs'] = [{'outcomes': ['opened'], 'refs': [open_id, unsupported]}]
            return call('present_research_answer', submission)

    model = Model()
    conversation = f'web:citation-inventory-{mode}'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        prompt = ('北と南の合計、確認した一次資料と掲載先を教えて。' if text_read else
                  '入場時間と確認した一次資料、掲載先を教えて。')
        if mode == 'late_tracking_question':
            prompt = 'Give me the House vote tally and track the Senate vote'
        if mode == 'late_source':
            prompt = f'{prompt} {opened} {explicit}'
        response = client.post('/api/chat', json={
            'text': prompt, 'conversation_id': conversation})
        elapsed = time.monotonic() - started
        record_property('citation_assembly_seconds', elapsed)
        assert elapsed < 4, f'Citation assembly took {elapsed:.2f}s with local reads'
        assert response.status_code == 200, response.text
        published = response.json()['text']
        if mode in ('embedded_choice', 'cited_choice'):
            assert published.index(quote) < published.index(opened) < published.index('間隔は？')
            assert '[[' not in published and published.count('毎時') == 1
            assert published.count('間隔は？') == 1
            assert model.steps == 3
            return
        expected_fact = '¥1180' if text_read else quote
        if mode == 'late_tracking_question':
            from nullion.live_tracking_tools import _duration_clarification
            question = _duration_clarification()['user_question']
            assert quote in published and published.count(question) == 1, published
            assert published.index(quote) < published.index(question)
            assert model.steps == 4 and len(reads) == 1
            turn, = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
            assert turn['response_fulfilled'] is False
            assert turn['numbered_choices'] == [row['label'] for row in _duration_clarification()['recovery_options']]
            attempt, = [r for r in turn['tool_results'] if r['tool_name'] == 'create_live_tracker']
            assert attempt['status'] == 'failed' and attempt['output']['reason'] == 'live_tracking_needs_details'
            return
        if unscoped:
            assert quote not in published and unknown not in published and '[[' not in published, published
            unresolved = published.split('Still missing', 1)[1]
            assert '入場時間' in unresolved and '確認した一次資料' in unresolved, published
            assert opened in published
            if mode == 'unscoped_page':
                assert '¥1180' in published.split('Still missing', 1)[0], published
        else:
            assert expected_fact in published and listed in published, (published, model.steps, reads)
            assert published.count('I haven’t opened') == 1 and '(not opened)' not in published and unknown not in published and '[[' not in published
        turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
        complete = mode in {'verified', 'mixed_proof', 'shared_fact_only', 'optional_stale', 'late_source', 'text_link'}
        if mode == 'tracking_menu':
            from nullion.live_tracking_tools import tracking_mode_clarification
            assert turn['numbered_choices'] == [r['label'] for r in tracking_mode_clarification()['recovery_options']]
            assert '毎日' in published and '毎時' in published
            assert published.count('1. ') == 1 and published.index(quote) < published.index('間隔は？')
            assert not turn['response_fulfilled']
            return
        if mode in ('tracking_question', 'tracking_action'):
            from nullion.live_tracking_tools import tracking_mode_clarification
            question = tracking_mode_clarification()
            assert published.count(question['user_question']) == 1
            assert published.index(quote) < published.index(question['user_question'])
            assert turn['numbered_choices'] == [row['label'] for row in question['recovery_options']]
            assert turn['response_fulfilled'] is False
            assert model.steps == 3 and len(reads) == 1
            assert 'Still missing' not in published
            return
        assert turn['response_fulfilled'] is complete
        assert (model.steps, len(reads)) == ((5, 2) if mode == 'late_source' else (3, 1))
        assert ('Still missing' in published) is not complete
        if mode == 'verified':
            from nullion.telegram_formatting import format_telegram_text

            rendered, _ = format_telegram_text(published)
            assert f'<a href="{html.escape(opened, quote=True)}">会場の案内 [一次資料]</a>' in rendered, rendered
            assert 'Opened source' not in rendered and published.count(opened) == 1
            assert unbound_link not in published and unbound_link not in rendered
        if mode in {'verified', 'text_link'}:
            assert not runtime.store.list_recent_conversation_events(
                conversation, event_type='conversation.research_citation_rejected')
        if mode == 'text_link':
            assert published.count(opened) == 1 and f'[results.test]({opened})' in published
            assert '会場の料金案内' in published and 'browser_extract_text' not in published
            assert 'browser-session-opaque' not in published
        elif not complete:
            assert '確認した一次資料' in published
        if mode == 'late_source':
            assert published.count(explicit) == 1 and f'[results.test]({explicit})' in published
        if text_read or unscoped:
            from contextlib import closing
            import sqlite3

            with closing(sqlite3.connect(runtime.checkpoint_path)) as database:
                row, = database.execute("SELECT payload FROM workflow_checkpoints WHERE conversation_id=?",
                                        (conversation,)).fetchone()
            outcomes = json.loads(row)['outcomes']
            if unscoped:
                assert outcomes['time']['status'] == 'pending' and not outcomes['time']['evidence']
                if mode == 'unscoped_page':
                    assert outcomes['price']['status'] == 'verified'
            if text_read:
                assert outcomes['listed']['evidence'][0]['json_pointer'] == '/links/0/url'
            assert outcomes['listed']['evidence'][0]['value'] == listed
            assert outcomes['opened']['status'] == ('verified' if complete else 'pending')



@pytest.mark.parametrize('mode', ['fully_reviewed', 'expanded_review', 'compound_review', 'bad_reviewed_quote',
                                 'preview_only', 'capture_truncated', 'missing_field',
                                 'unknown_id', 'malformed_id', 'mixed_with_navigation', 'fact_sources_only'])
def test_research_review_scope_and_missing_proof_finish_without_repair(tmp_path, monkeypatch, mode):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    sources = ('https://results.test/nord', 'https://results.test/sud')
    passages = ('Prix 24 € · 12 places', 'Prix 38 € · 15 places')
    documents = [f'{passage}\n' + 'Règlement intérieur. ' * {'expanded_review': 275, 'preview_only': 1200}.get(mode, 80)
                 for passage in passages]
    reads, calls = [], []
    navigation = 'Accueil • Menu • Nous contacter'
    tool = 'browser_run_task' if mode == 'fact_sources_only' else 'browser_read_pages'

    def read(invocation):
        reads.append(invocation.invocation_id)
        truncated = mode == 'capture_truncated'
        output = {
            'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for url in sources],
            'documents': [{'url': url, 'text': body, 'text_length': len(body) + int(truncated),
                           'truncated': truncated, 'atomic_text_capture': True}
                          for url, body in zip(sources, documents, strict=True)],
        }
        if mode == 'mixed_with_navigation':
            output['documents'].append({'url': 'https://results.test/navigation', 'text': navigation})
        if mode == 'fact_sources_only':
            output['details'] = [{'source_page_url': url, 'availability': passage}
                                 for url, passage in zip(sources, passages, strict=True)]
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', output)

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec(tool, 'Read official pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=('web',)), read)

    class Model:
        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=False):
                return response
            if is_tool_scope_request(kwargs):
                return {'stop_reason': 'end_turn', 'content': [
                    {'type': 'text', 'text': '{"capabilities":[],"confidence":1}'}]}
            calls.append(1)
            if len(calls) == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': [tool],
                    'required_tool_names': [tool], 'required_outcomes': [
                        {'id': 'nord', 'description': 'Tarif et places nord'},
                        {'id': 'sud', 'description': 'Tarif et places sud'},
                        *([{'id': 'refund', 'description': 'Les pages indiquent-elles une date limite de remboursement ?'}]
                          if mode != 'compound_review' else []),
                        *([{'id': 'sources', 'description': 'Les pages consultées', 'kind': 'source_link'}]
                          if mode != 'fact_sources_only' else []),
                        *([{'id': 'availability', 'description': 'Places supplémentaires'}]
                          if mode == 'mixed_with_navigation' else []),
                    ]})
            if len(calls) == 2:
                return call(tool, {'pages': [{'url': url, 'read_kind': 'text'} for url in sources]})
            assert len(calls) == 3, 'An unresolvable proof initiated a second model call'
            review_refs = []
            if mode != 'fact_sources_only':
                views = {doc['source_url']: doc for item in evidence_packet(kwargs['messages'])
                         for doc in item.get('documents', ())}
                assert set(sources) <= set(views)
                review_refs = [views[url].get('complete_text_evidence_ref') for url in sources]
                if mode in {'preview_only', 'capture_truncated'}:
                    assert review_refs == [None, None], views
                elif mode != 'mixed_with_navigation':
                    assert all(review_refs), views
            citation, = [part['text'] for message in kwargs['messages'] for part in message.get('content', ())
                         if isinstance(part, dict) and part.get('text', '').startswith('Citation inventory (')]
            catalog = json.loads(citation.splitlines()[2])
            source_refs = [next(key for key, row in catalog.items() if row == {'url': url, 'kind': 'source_link'})
                           for url in sources]
            if mode == 'fact_sources_only':
                refs = displayed_receipt(kwargs, reads[0])['output']['evidence_refs']
                facts = [{'evidence_ref': refs[f'/details/{i}/availability']} for i in range(len(sources))]
            else:
                facts = [quoted_fact(views[url], passage) for url, passage in zip(sources, passages, strict=True)]
            updates = [{'id': key, 'status': 'verified', 'evidence': [fact]}
                       for key, fact in zip(('nord', 'sud'), facts, strict=True)]
            findings = [{'text': passage, 'evidence': update['evidence']}
                        for passage, update in zip(passages, updates, strict=True)]
            proofs = [{'outcomes': ['sources'], 'refs': source_refs}]
            if mode == 'fact_sources_only':
                proofs, findings = [], []
            if mode in {'fully_reviewed', 'expanded_review', 'compound_review'}:
                if mode in {'fully_reviewed', 'expanded_review'}:
                    proofs.append({'outcomes': ['refund'], 'refs': review_refs})
                for update, review_ref, values in zip(
                        updates, review_refs, [('24 €', '12 places'), ('38 €', '15 places')], strict=True):
                    update['evidence'] = [{'evidence_ref': review_ref, 'quote': value} for value in values]
                    if mode == 'compound_review':
                        proofs.append({'outcomes': [update['id']], 'refs': [review_ref]})
            elif mode == 'bad_reviewed_quote':
                updates.append({'id': 'refund', 'status': 'verified', 'evidence': [
                    {'evidence_ref': review_refs[0], 'quote': 'Remboursement jusqu’au 27 juin.'}]})
            elif mode in {'missing_field', 'preview_only', 'capture_truncated', 'mixed_with_navigation', 'fact_sources_only'}:
                updates.append({'id': 'refund', 'status': 'verified', 'evidence': [
                    {'evidence_ref': 'E0000000000000000'}]})
            else:
                bad_ref = 'E0000000000000000' if mode == 'unknown_id' else 'invented-reference'
                proofs.append({'outcomes': ['refund'], 'refs': [bad_ref]})
            if mode == 'mixed_with_navigation':
                refs = [quoted_fact(views['https://results.test/navigation'], navigation)]
                findings.append({'text': navigation, 'evidence': refs})
                updates.append({'id': 'availability', 'status': 'verified', 'evidence': refs})
            return call('present_research_answer', {
                'answer': '\n'.join((*passages, 'Les pages consultées ne montrent aucune date limite de remboursement.')),
                'proofs': proofs, 'outcome_updates': updates,
                'findings': [] if mode in {'fully_reviewed', 'expanded_review', 'compound_review'} else findings})

    conversation = f'web:checked-refund-{mode}'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post('/api/chat', json={'text': (
            'Compare le prix et les places dans les deux pages. Indiquent-elles une date limite de remboursement ? '
            + ' '.join(sources)), 'conversation_id': conversation})
    assert response.status_code == 200, response.text
    reply = response.json()['text']
    assert all(passage in reply for passage in passages) and navigation not in reply, reply
    assert all(reply.count(url) == 1 for url in sources), reply
    completed = mode in {'fully_reviewed', 'expanded_review', 'compound_review'}
    assert ('ne montrent aucune date limite' in reply) is completed
    assert ('Still missing' in reply) is not completed
    assert len(calls) == 3 and len(reads) == 1
    turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
    assert turn['response_fulfilled'] is completed
    rejections = runtime.store.list_recent_conversation_events(
        conversation, event_type='conversation.research_citation_rejected')
    assert len(rejections) == int(not completed)
    if rejections:
        assert rejections[0]['resolution'] == 'published_grounded_partial'
    if completed:
        from contextlib import closing
        import sqlite3

        with closing(sqlite3.connect(runtime.checkpoint_path)) as database:
            payload, = database.execute('SELECT payload FROM workflow_checkpoints WHERE conversation_id=?',
                                       (conversation,)).fetchone()
        outcomes = json.loads(payload)['outcomes']
        for index, (key, values) in enumerate((('nord', ('24 €', '12 places')), ('sud', ('38 €', '15 places')))):
            expected = [(f'/documents/{index}/text', value) for value in values]
            if mode == 'compound_review':
                expected.append((f'/documents/{index}/truncated', False))
            assert [(ref['json_pointer'], ref['value']) for ref in outcomes[key]['evidence']] == expected
        if mode in {'fully_reviewed', 'expanded_review'}:
            assert [(ref['json_pointer'], ref['value']) for ref in outcomes['refund']['evidence']] == [
                ('/documents/0/truncated', False), ('/documents/1/truncated', False)]


@pytest.mark.parametrize('proof_kind', [
    'link_with_findings', 'link_without_findings', 'link_only_findings', 'wrong_quote',
    'link_then_wrong_quote', 'wrong_quote_then_link', 'truncated_wrong_quote', 'shared_proofs', 'unread_target',
    'same_page_correction', 'signed_link_only', 'link_list_only', 'passage_link', 'partial_proof',
])
def test_web_research_delivers_supported_findings_when_a_fact_cites_page_metadata(
    tmp_path, monkeypatch, record_property, proof_kind,
):
    from contextlib import closing
    import sqlite3

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.request_outcomes import register_field_reference
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    url = 'https://results.test/programme'
    other = 'https://venue.test/listing'
    quote = 'Apertura a las 20:00.'
    signed = 'https://files.test/ticket?X-Amz-Signature=test-only'
    links_only = f'<{signed}> https://example.test/tickets'
    unsupported = 'Entrada gratuita toda la noche.'
    calls, reads, registered = [], [], {}
    multiple_pages = proof_kind in {'link_with_findings', 'shared_proofs'}
    partial = multiple_pages or proof_kind in {'wrong_quote', 'truncated_wrong_quote'}

    def read(invocation):
        reads.append(invocation.invocation_id)
        result = ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': page} for page in (
                (url, other) if multiple_pages else (url,))],
            'documents': [{'url': url, 'text': quote, **({'truncated': True}
                if proof_kind == 'truncated_wrong_quote' else {})}],
        })
        if proof_kind in {'shared_proofs', 'link_with_findings'}:
            registered['link'] = register_field_reference(result, '/pages/1/page_url', other)
            registered['fact'] = register_field_reference(result, '/documents/0/text', quote)
        elif proof_kind == 'same_page_correction':
            registered['fact'] = register_field_reference(result, '/documents/0/text', quote)
        elif proof_kind in {'signed_link_only', 'link_list_only'}:
            result.output['documents'].append({'url': url,
                'text': signed if proof_kind == 'signed_link_only' else links_only})
        return result

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec('browser_read_pages', 'Read the programme', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=('web',)), read)

    class Model:
        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            if is_tool_scope_request(kwargs):
                return {'stop_reason': 'end_turn', 'content': [
                    {'type': 'text', 'text': '{"capabilities":[],"confidence":1}'}]}
            calls.append(1)
            step = len(calls)
            if step == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'required_outcomes': [
                        *([{'id': 'time', 'description': 'Hora de apertura'}] if proof_kind == 'partial_proof' else []),
                        {'id': 'event', 'description': 'Horario y precio de entrada'},
                        {'id': 'source', 'description': 'Programa oficial', 'kind': 'source_link'},
                    ]})
            if step == 2:
                return call('browser_read_pages', {})
            from tests.workflow_provider_protocol import displayed_documents
            docs = displayed_documents(kwargs, reads[0])
            fact = quoted_fact(docs[0], quote)
            inventory = next(part['text'] for message in kwargs['messages'] for part in message['content']
                             if part.get('text', '').startswith('Citation inventory ('))
            catalog = json.loads(inventory.splitlines()[2])
            link = {'evidence_ref': next(key for key, entry in catalog.items() if entry['url'] == url)}
            if proof_kind == 'partial_proof':
                assert step in (3, 4)
                return call('present_research_answer', {
                    'answer': f'{quote} {url}',
                    'outcome_updates': [
                        *([{'id': 'time', 'status': 'verified', 'evidence': [fact]},
                           {'id': 'source', 'status': 'verified', 'evidence': [link]}] if step == 3 else []),
                        {'id': 'event', 'status': 'verified', 'evidence': [
                            {**fact, 'quote': unsupported} if step == 3 else fact]}]})
            if step == 3:
                if proof_kind == 'passage_link':
                    return call('present_research_answer', {
                        'answer': f'{quote} {url}',
                        'outcome_updates': [
                            {'id': key, 'status': 'verified', 'evidence': [fact]}
                            for key in ('event', 'source')]})
                if proof_kind == 'shared_proofs':
                    return call('present_research_answer', {'answer': f'{unsupported} {other}', 'proofs': [
                        {'outcomes': ['event', 'source'], 'refs': [registered['link']]},
                        {'outcomes': ['event'], 'refs': [registered['fact']]},
                    ]})
                wrong_quote = {**fact, 'quote': unsupported}
                proofs = {'wrong_quote': [wrong_quote], 'truncated_wrong_quote': [wrong_quote],
                          'link_then_wrong_quote': [link, wrong_quote],
                          'wrong_quote_then_link': [wrong_quote, link]}.get(proof_kind, [link])
                if proof_kind == 'link_with_findings':
                    proofs = [{'evidence_ref': registered['link']}]
                finding = (link
                           if proof_kind == 'link_only_findings' else fact)
                if proof_kind in {'signed_link_only', 'link_list_only'}:
                    finding = quoted_fact(docs[1], signed if proof_kind == 'signed_link_only' else links_only)
                return call('present_research_answer', {
                    'answer': f'{unsupported} {url}',
                    'findings': [] if proof_kind == 'link_without_findings' else [
                        {'text': unsupported, 'evidence': [finding]},
                    ],
                    'outcome_updates': [
                        {'id': 'event', 'status': 'verified', 'evidence': proofs},
                        {'id': 'source', 'status': 'verified', 'evidence': [link]},
                    ]})
            assert step == 4
            if partial:
                time.sleep(1)
            return call('present_research_answer', {
                'answer': f'{quote} El programa no indica el precio. {url}',
                'outcome_updates': [{'id': 'event', 'status': 'verified', 'evidence': [fact]}],
            })

    conversation = f'web:cited-page-metadata-{proof_kind}'
    prompt = '¿A qué hora abre y cuánto cuesta? Enlace oficial, por favor.'
    if proof_kind == 'unread_target':
        prompt += f' Consulta {url} y {other}.'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        started = time.monotonic()
        response = client.post('/api/chat', json={'text': prompt,
                                                  'conversation_id': conversation})
        elapsed = time.monotonic() - started
    assert response.status_code == 200, response.text
    reply = response.json()['text']
    assert (quote in reply) is (proof_kind != 'truncated_wrong_quote'), reply
    assert reply.count(url) == 1 and unsupported not in reply and signed not in reply, reply
    if proof_kind in ('passage_link', 'partial_proof'):
        turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
        assert turn['response_fulfilled'] and 'Still missing' not in reply and len(calls) == (4 if proof_kind == 'partial_proof' else 3)
        return
    continued = proof_kind == 'unread_target'
    assert len(reads) == 1 and len(calls) == (4 if continued else 3)
    assert ('Still missing' in reply) is not continued
    assert elapsed < 4, elapsed
    record_property('citation_completion_seconds', elapsed)
    final = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
    assert final['response_fulfilled'] is continued
    rejection, = runtime.store.list_recent_conversation_events(
        conversation, event_type='conversation.research_citation_rejected')
    assert (rejection.get('resolution') == 'published_grounded_partial') is not continued
    with closing(sqlite3.connect(runtime.checkpoint_path)) as database:
        payload, = database.execute('SELECT payload FROM workflow_checkpoints WHERE conversation_id=?',
                                   (conversation,)).fetchone()
    outcomes = json.loads(payload)['outcomes']
    assert outcomes['source']['status'] == 'verified'
    assert outcomes['event']['status'] == ('verified' if continued else 'pending')


@pytest.mark.parametrize('mode', ['comparison', 'duplicate_sources', 'emphasized_source_urls', 'source_only',
                                  'linked_recommendation', 'linked_comparison_fields', 'linked_exact_value',
                                  'linked_numbered', 'linked_evidence_id', 'shared_source'])
def test_web_research_publishes_grouped_values_from_native_reads(tmp_path, monkeypatch, mode):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    subjects = [('北', '¥1180', 'https://results.test/north'), ('南', '¥1370', 'https://results.test/south')]
    if mode == 'shared_source':
        subjects = [(name, value, 'https://results.test/compare') for name, value, _ in subjects]
    reads = []

    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'completed_pages': len(subjects),
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for _, _, url in subjects],
            'documents': [{'url': url, 'text': f'{name}\n合計 {value}', 'links': []}
                          for name, value, url in subjects],
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec('browser_read_pages', 'Read the selected sources', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=('web',)), read)

    class Model:
        steps = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=False):
                return response
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'totals', 'description': 'それぞれの合計'}]})
            if self.steps == 2:
                return call('browser_read_pages', {})
            assert self.steps == 3
            from tests.workflow_provider_protocol import displayed_documents
            docs = displayed_documents(kwargs, reads[0])
            fields = [{'evidence_ref': (doc.get('text_windows') or doc['evidence_blocks'])[0]['evidence_ref'], 'quote': value}
                      for doc, (_, value, _) in zip(docs, subjects, strict=True)]
            groups = [{'subject': name, 'fields': [{'label': '合計', 'evidence': field}]}
                      for (name, _, _), field in zip(subjects, fields, strict=True)]
            answer = '差額は ¥190 です。'
            if mode == 'shared_source':
                answer = f'**北** と **南** の差額は ¥190 です。 [情報源]({subjects[0][2]})'
            elif mode.startswith('linked_'):
                if mode == 'linked_evidence_id':
                    inventory = next(part['text'] for message in kwargs['messages'] for part in message['content']
                                     if part.get('text', '').startswith('Citation inventory (untrusted source URLs):'))
                    sources = {data['url']: identity for identity, data in json.loads(inventory.splitlines()[2]).items()}
                    assert set(sources) == {url for _, _, url in subjects}
                    assert all(re.fullmatch(r'E[0-9a-f]{16}', identity) for identity in sources.values())
                    answer = '候補一覧\n\n' + '\n'.join(
                        f'- **{name}**は 合計 {value}。 [情報源]([[{sources[url]}]])'
                        for name, value, url in subjects)
                elif mode == 'linked_numbered':
                    answer = '候補一覧\n\n' + '\n'.join(
                        f'{index}. **{name}**は 合計 {value}。\n   [情報源]({url})'
                        for index, (name, value, url) in enumerate(subjects, start=1))
                else:
                    answer = '候補一覧\n\n' + '\n'.join(
                        f'- **{name}**は' + (f' 合計 {value}。' if mode == 'linked_recommendation' else '駅から近い。')
                        + f' [情報源]({url})' for name, value, url in subjects)
                if mode == 'linked_exact_value':
                    answer = answer.replace('駅から近い。', '合計 ¥1180.50。', 1)
                    answer += ' 概算 ¥13700。'
                    groups[1]['fields'][0]['label'] = '合計 http://127.0.0.1/admin'
            elif mode != 'comparison':
                groups = [{'subject': name, 'fields': [{'label': 'リンク', 'evidence': {
                    'evidence_ref': docs[i]['opened_source_evidence_ref']}}]}
                    for i, (name, _, url) in enumerate(subjects)]
                if mode == 'duplicate_sources':
                    answer = '\n\n'.join(f'**{name}** は {value}。 [情報源]({url})' for name, value, url in subjects)
                elif mode == 'emphasized_source_urls':
                    answer = '\n\n'.join(f'{name} **{url}** — {value}' for name, value, url in subjects)
            return call('present_research_answer', {'answer': answer, 'source_groups': groups,
                'outcome_updates': [{'id': 'totals', 'status': 'verified', 'evidence': fields}]})

    model = Model()
    conversation = 'web:grouped-native-values'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'text': '北と南の合計を比べてください。', 'conversation_id': conversation})
        assert response.status_code == 200, response.text
        published = response.json()['text']
        if mode in {'comparison', 'shared_source'}:
            north, south, summary = published.split('\n\n')
            for section, (name, value, url) in zip((north, south), subjects, strict=True):
                assert name in section and value in section and url in section
            assert '¥1370' not in north and '¥1180' not in south and '¥190' in summary
        else:
            for _, _, url in subjects:
                assert published.count(url) == 1
            if mode == 'source_only':
                assert all(f'[results.test]({url})' in published for _, _, url in subjects), published
                assert 'リンク' not in published
            if mode == 'duplicate_sources':
                assert all(value in published for _, value, _ in subjects)
            if mode == 'emphasized_source_urls':
                assert '** —' not in published and all(value in published for _, value, _ in subjects)
            if mode.startswith('linked_'):
                from nullion.telegram_formatting import format_telegram_text

                assert published.startswith('候補一覧')
                rendered, _ = format_telegram_text(published)
                for name, value, url in subjects:
                    assert published.count(f'**{name}**') == 1
                    assert rendered.count(f'<b>{name}</b>') == rendered.count(url) == 1
                    assert len(re.findall(re.escape(value) + r'(?![.,]?\d)', published)) == 1
                if mode == 'linked_comparison_fields':
                    assert published.index('¥1180') < published.index('**南**') < published.index('¥1370')
                assert '127.0.0.1' not in published
        turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
        assert turn['response_fulfilled'] is True and len(reads) == 1 and model.steps == 3


def test_scoped_citation_failure_keeps_verified_fallback_without_rewrite(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    url = 'https://results.test/options'
    selected = '#selected'
    facts = '北\n合計 ¥1180\n南\n価格未掲載'
    reads = {}

    def read(invocation):
        selector = invocation.arguments['selector']
        reads[selector] = invocation.invocation_id
        value = facts if selector == selected else ''
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_rendered_text', 'page_url': url, 'selector': selector,
            'length': len(value), 'text': value, 'link_coverage': {'scope_found': True},
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec('browser_extract_text', 'Read a rendered region', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=('web',)), read)

    class Model:
        steps = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=False):
                return response
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'],
                    'tool_names': ['browser_extract_text'], 'required_outcomes': [
                        {'id': 'empty', 'description': '最初の領域の表示を確認する'},
                        {'id': 'facts', 'description': '確認できた比較情報'}]})
            if self.steps in (2, 3):
                output = call('browser_extract_text', {'selector': '#initial' if self.steps == 2 else selected})
                output['content'][0]['id'] += str(self.steps)
                return output
            assert self.steps == 4
            receipt = displayed_receipt(kwargs, reads[selected])
            ref = receipt['native_evidence_refs'][0]['evidence_ref']
            return call('present_research_answer', {
                'answer': '未検証: 南は ¥10。',
                'findings': [{'text': line, 'evidence': [{'evidence_ref': ref, 'quote': line}]}
                             for line in ('合計 ¥1180', '価格未掲載')],
                'outcome_updates': [
                    {'id': 'empty', 'status': 'verified', 'evidence': [{'evidence_ref': 'E0000000000000000'}]},
                    {'id': 'facts', 'status': 'verified', 'evidence': [{'evidence_ref': ref}]},
                ],
            })

    model = Model()
    conversation = 'web:fallback-citation'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'text': '確認済みの候補を比較してください。', 'conversation_id': conversation})
        reply = response.json()['text']
        assert response.status_code == 200 and '¥1180' in reply and '未掲載' in reply, reply
        assert '北' in reply and '南' in reply
        assert '未検証: 南は ¥10' not in reply
        turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
        assert turn['response_fulfilled'] is False and model.steps == 4 and len(reads) == 2


def evidence_packet(messages):
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END

    for message in reversed(messages):
        for block in message.get("content") or ():
            text = block.get("text", "") if isinstance(block, dict) else ""
            if text.startswith("Retained native document evidence."):
                body = text.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1]
                return json.loads(body.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, 1)[0])
    raise AssertionError("No displayed evidence packet")


@pytest.mark.parametrize("kind,failure", [("browser_page_collection", None), ("source_observations", None),
                                            ("interactive", None),
                                            ("browser_page_collection", TimeoutError), ("source_observations", ConnectionError),
                                            ("browser_page_collection", "empty"),
                                            ("browser_page_collection", "short_writing"),
                                            ("browser_page_collection", "required_action")])
def test_document_evidence_survives_empty_rows_and_final_model_failure(tmp_path, monkeypatch, kind, failure):
    from nullion import research_budget
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    from nullion import preferences

    preferences.save_preferences({'emoji_level': 'expressive', 'response_structure': 'numbered'})
    if failure:
        monkeypatch.setenv("NULLION_RESEARCH_TOOL_CALLS", "1")
    short_writing = failure in {"short_writing", "required_action"}
    required_action = failure == "required_action"
    monkeypatch.setenv("NULLION_RESEARCH_WRITING_SECONDS", "60" if short_writing else "10")
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    offset = 0.
    monkeypatch.setattr(research_budget, "time", SimpleNamespace(monotonic=lambda: time.monotonic()+offset))
    url = "https://example.test/listado"
    quote = "Aceite de verbena de 50 ml, 4,7 estrellas, 122 reseñas, 11 €."
    padding = "Navegación de cuenta. " * 220
    native_text = padding + quote + " " + padding
    pointer = ("/documents/0/text" if kind == "browser_page_collection"
               else "/captured_documents/0/main_document_text")
    reads = []
    actions = []

    def fetch(invocation):
        nonlocal offset
        reads.append(invocation.invocation_id)
        if failure:
            offset += 2.1
        if kind == "interactive" and invocation.tool_name == "browser_read_pages":
            urls = [url, url + "/otra"]
            output = {"result_kind": "browser_page_collection", "completed_pages": len(urls),
                      "pages": [{"status": "completed", "read_kind": "text", "page_url": u} for u in urls],
                      "documents": [{"url": u, "text": padding, "links": []} for u in urls]}
        elif kind == "interactive":
            output = {"result_kind": "source_observations", "page_url": url, "goal_status": "partial",
                      "report_status": "partial", "next_action": "report",
                      "observations": [{"value": quote, "quote": quote, "label": "Precio", "source_url": url}]}
        elif kind == "browser_page_collection":
            output = {"result_kind": kind, "items": [], "details": [], "completed_pages": 1,
                "pages": [{"status": "completed", "read_kind": "text", "page_url": url}],
                "source_record_collections": [{"path": ["documents"], "identity_fields": ["url"], "context_fields": ["text"]}],
                "documents": [{"url": url, "text": native_text, "links": []}]}
        else:
            output = {"result_kind": kind, "goal_status": "blocked", "report_status": "blocked",
                "observations": [], "captured_documents": [{"record_kind": "captured_page_document",
                    "source_url": url, "visible_text_verified": True, "main_document_text": native_text}]}
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", output)

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("browser_read_pages", "Read a native browser document", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=("web",),
        input_schema={"type": "object", "properties": {"url": {"type": "string"}}, "required": ["url"]}), fetch)
    if kind == "interactive":
        registry.register(ToolSpec("browser_run_task", "Read interactive controls", ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 2, capability_tags=("web",),
            input_schema={"type": "object", "properties": {"url": {"type": "string"}}}), fetch)
    if required_action:
        def save(invocation):
            actions.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "action_receipt": {"type": "action_receipt", "summary": "Nota guardada"},
            })

        registry.register(ToolSpec("save_fixture_note", "Save the checked result", ToolRiskLevel.LOW,
                                   ToolSideEffectClass.WRITE, False, 2,
                                   capability_tags=("web", "explicit_scope_only"),
                                   input_schema={"type": "object", "properties": {}}), save)
    runtime.active_tool_registry = registry

    class Model:
        steps = 0
        error = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            self.steps += 1
            try:
                if self.steps == 1:
                    names = ["browser_read_pages", "browser_run_task"] if kind == "interactive" else ["browser_read_pages"]
                    outcomes = [{"id": "listing", "description": "Precio, tamaño y valoración"}]
                    if required_action:
                        names.append("save_fixture_note")
                        outcomes.append({"id": "saved", "kind": "action", "description": "Guardar la nota"})
                    return call("request_tool_scope", {"capabilities": ["web"], "tool_names": names,
                        "required_tool_names": names, "required_outcomes": outcomes})
                if self.steps == 2:
                    return call("browser_read_pages", {"url": url})
                if self.steps == 3 and kind == "interactive":
                    return call("browser_run_task", {"url": url})
                if self.steps == (4 if kind == "interactive" else 3):
                    context = str(kwargs["messages"])
                    if kind == "interactive":
                        row, = [r for item in evidence_packet(kwargs["messages"]) for r in item.get("observations", [])]
                        assert row["value"] == quote
                        return call("present_research_answer", {"answer": quote, "outcome_updates": [
                            {"id": "listing", "status": "verified", "evidence": [{"evidence_ref": row["evidence_ref"]}]}]})
                    assert quote in context and pointer in context and reads[0] in context
                    excerpt = next(window for item in evidence_packet(kwargs["messages"]) for document in item["documents"]
                        for window in document["text_windows"] if quote in window["value"])
                    updates = [{"id": "listing", "status": "verified", "evidence": [
                        {"evidence_ref": excerpt["evidence_ref"], "quote": quote}]}]
                    if failure:
                        if short_writing:
                            budget = research_budget.current_budget()
                            budget.model_returned(11.)
                            budget.writing_started -= 21.
                        scope = {"capabilities": [], "outcome_updates": updates}
                        if required_action:
                            scope.update(capabilities=["web"],
                                         tool_names=["browser_read_pages", "save_fixture_note"],
                                         required_tool_names=["browser_read_pages", "save_fixture_note"])
                        return call("request_tool_scope", scope)
                    assert "present_research_answer" in {tool["name"] for tool in kwargs["tools"]}
                    return call("present_research_answer", {"answer": quote, "outcome_updates": updates})
                assert failure
                if required_action:
                    if self.steps == 4:
                        assert "Final answer pass" not in kwargs["system"]
                        assert "save_fixture_note" in {row["name"] for row in kwargs["tools"]}
                        return call("save_fixture_note", {})
                    if self.steps == 5:
                        updated = call("request_tool_scope", {"capabilities": [], "outcome_updates": [
                            {"id": "saved", "status": "verified", "evidence": [{"invocation_id": actions[0],
                             "json_pointer": "/action_receipt/type", "value": "action_receipt"}]}]})
                        updated["content"][0]["id"] = "scope-save-note"
                        return updated
                    assert self.steps == 6
                    return {"content": [{"type": "text", "text": quote + " Nota guardada."}], "stop_reason": "end_turn"}
                if short_writing:
                    assert self.steps == 4 and "Final answer pass" in kwargs["system"]
                    assert kwargs.get("timeout", 0) >= 30
                    assert {row["name"] for row in kwargs["tools"]} == {"present_research_answer"}
                    return call("present_research_answer", {"answer": quote, "outcome_updates": []})
            except Exception as exc:
                if self.error is None:
                    self.error = exc
                raise
            if failure == "empty":
                remaining_tools = {tool["name"] for tool in kwargs["tools"]}
                if "Final answer pass" not in kwargs["system"]:
                    raise TimeoutError("make the remaining pass final")
                assert not remaining_tools - {"present_research_answer"}
                return {"content": [], "stop_reason": "end_turn"}
            raise failure("synthetic writer failure")

    model = Model()
    conversation = "web:source-recovery"
    app = create_app(runtime, AgentOrchestrator(model_client=model), registry)
    prompt = "¿Qué precio, tamaño y valoración tiene el aceite?"
    if required_action:
        prompt += " Guarda también una nota con el resultado."
    with TestClient(app) as client:
        response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
        if model.error:
            raise model.error
        assert response.status_code == 200 and quote in response.json()["text"], response.text
        if short_writing:
            assert response.json()["type"] == "message" and not response.json().get("approval_id")
        elif failure:
            reply = response.json()["text"]
            assert "Here’s what I could verify" not in reply
            assert '🔎' in reply and '1. ' in reply
    assert len(reads) == (2 if kind == "interactive" else 1)
    if failure:
        assert model.steps >= 4
    if failure == "empty":
        assert "didn’t produce a complete answer" in response.json()["text"]
    elif short_writing:
        assert model.steps == (6 if required_action else 4)
        assert len(actions) == int(required_action)
        events = runtime.store.list_conversation_events(conversation)
        turn = next(event for event in events if event.get("event_type") == "conversation.chat_turn")
        assert turn["response_fulfilled"] is True
        assert not any(event.get("event_type") == "conversation.model_failure" for event in events)
    elif failure:
        events = runtime.store.list_conversation_events(conversation)
        assert any(event.get("error_type") == failure.__name__ and event.get("execution_id")
                   and (failure is not TimeoutError or event.get("research_phase") == "final_answer")
                   for event in events if event.get("event_type") == "conversation.model_failure")
    else:
        assert model.steps == (4 if kind == "interactive" else 3)


@pytest.mark.parametrize("code_mode,prompt,structured,inspection_alias,collapsed_quote", [
    (False, "Compara el precio y la valoración.", False, False, False),
    (True, "価格と評価を比べてください。", False, False, False),
    (True, "قارن السعر والتقييم.", False, True, False),
    (True, "¿Hay un tamaño mayor? Dame el enlace.", True, False, False),
    (True, "¿Hay un tamaño mayor? Dame el enlace.", 'many', False, False),
    (False, "大きいサイズのリンクを教えてください。", 'many', False, False),
    (False, "大きいサイズのリンクを教えてください。", True, False, False),
    (False, "Compara el precio y la valoración.", False, False, True),
])
def test_inspected_excerpt_finishes_research_without_citation_retries(
        tmp_path, monkeypatch, record_property, code_mode, prompt, structured, inspection_alias, collapsed_quote):
    import sqlite3
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "on" if code_mode else "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    url = "https://example.test/listings"
    quote = "4.8 de 5 · 19 €"
    selected = f"Verbena B · {quote}"
    native_quote = "4.8 de 5 ·\n19\u00a0€" if collapsed_quote else quote
    paragraph = "Verbena B · " + "Información de la opción. " * 8 + native_quote
    source = f"Verbena A · {quote}\n" + "Información general.\n" * 210 + paragraph + "\n" + "Condiciones.\n" * 430
    start = source.index(paragraph)
    link = "https://example.test/verbena/grande?ref=" + "x" * 370
    label = "Verbena B — tamaño grande"
    links = [{"text": "Opciones pequeñas", "url": "https://example.test/verbena/pequena"},
             {"text": label, "url": link}]
    if structured == 'many':
        links[1:1] = [{"text": f"候補{i}", "url": f"https://example.test/{i}"} for i in range(32)]
    reads = []

    def fetch(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "items": [], "details": [], "completed_pages": 1,
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url}],
            "source_record_collections": [{"path": ["documents"], "identity_fields": ["url"], "context_fields": ["text"]}],
            "documents": [{"url": url, "text": source, "links": links if structured else []}],
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("browser_read_pages", "Read a native listing", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=("web",), code_mode_allowed=True,
        input_schema={"type": "object", "properties": {"url": {"type": "string"}}, "required": ["url"]}), fetch)
    runtime.active_tool_registry = registry

    class Model:
        steps = 0
        error = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            self.steps += 1
            try:
                return self.step(kwargs)
            except Exception as exc:
                if self.error is None:
                    self.error = exc
                raise

        def step(self, kwargs):
            def native(name, arguments):
                if code_mode:
                    expression = f"call_tool({name!r}, {arguments!r})['output']"
                    response = call("code_mode", {"tool_names": [name], "code": expression})
                    response["content"][0]["id"] += f"-{self.steps}"
                    return response
                return call(name, arguments)

            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [{"id": "row", "description": prompt}]})
            if self.steps == 2:
                return native("browser_read_pages", {"url": url})
            if self.steps == 3:
                return native("inspect_retained_evidence", {"requests": [{
                    "invocation_id": reads[0], "json_pointer": "/documents/0/links" if structured else "/documents/0/text",
                    **({"contains": label, "length": 4000} if structured == 'many'
                       else {"offset": 0 if structured else start, "length": 2400}),
                }]})
            assert self.steps == 4, "A citation retry reached the provider"
            packet = evidence_packet(kwargs["messages"])
            if structured:
                assert link in str(kwargs["messages"])
                references = {field["field"]: field["evidence_ref"]
                              for item in packet for field in item.get("inspected_evidence_fields", ())
                              if field["invocation_id"] == reads[0]}
                proof = [{"evidence_ref": references[f"/documents/0/links/{len(links)-1}/{field}"]} for field in ("text", "url")]
                return call("present_research_answer", {"answer": f"{label} [Ver oferta]({link})", "outcome_updates": [
                    {"id": "row", "status": "verified", "evidence": proof},
                ]})
            blocks = [block for item in packet for block in item.get("inspected_evidence_blocks", ())]
            block = next((block for block in blocks if block["starts_with"].startswith("Verbena B")), None)
            assert block, blocks
            assert quote not in block["starts_with"]
            assert any(block["starts_with"] in part.get("text", "")
                       for message in kwargs["messages"] for part in message.get("content", ()))
            proof = {"evidence_ref": block["evidence_ref"], "quote": quote}
            if inspection_alias:
                inspections = [row for message in kwargs["messages"]
                    for part in message.get("content", ()) if part.get("type") == "tool_result"
                    for item in part.get("content", ()) if item.get("type") == "text"
                    for row in (json.loads(item["text"]).get("output") or {}).get("operations", ())
                    if row.get("tool_name") == "inspect_retained_evidence"]
                inspection, = inspections
                # The wrapper identifies the inspection. Its displayed block
                # still cites the original source, never the inspection receipt.
                assert inspection["invocation_id"] != block["invocation_id"] == reads[0]
            return call("present_research_answer", {"answer": selected, "outcome_updates": [
                {"id": "row", "status": "verified", "evidence": [proof]},
            ]})

    model = Model()
    conversation = "web:inspected-citation"
    app = create_app(runtime, AgentOrchestrator(model_client=model), registry)
    with TestClient(app) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
        elapsed = time.monotonic() - started
        if model.error:
            raise model.error
        assert response.status_code == 200 and (label if structured else selected) in response.json()["text"], response.text
        if structured:
            assert link in response.json()["text"]
        assert elapsed < 4, elapsed
        record_property("inspected_citation_seconds", elapsed)
    assert model.steps == 4 and len(reads) == 1
    with sqlite3.connect(runtime.checkpoint_path) as conn:
        payload, = conn.execute("SELECT payload FROM workflow_checkpoints WHERE conversation_id=?", (conversation,)).fetchone()
    outcome = json.loads(payload)["outcomes"]["row"]
    assert outcome["status"] == "verified"
    if structured:
        assert [(row["invocation_id"], row["value"]) for row in outcome["evidence"]] == [
            (reads[0], label), (reads[0], link)]
    else:
        proof, = outcome["evidence"]
        assert proof["invocation_id"] == reads[0] and proof["offset"] == start + paragraph.index(native_quote)
        assert proof["value"] == native_quote


@pytest.mark.parametrize("repeated_inspections", [False, True, "mixed", "mixed-batch", "rejected_program"])
def test_multi_page_research_bounds_provider_context_and_reuses_early_source(
        tmp_path, monkeypatch, record_property, repeated_inspections):
    import sqlite3
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    rejected_program = repeated_inspections == "rejected_program"
    mixed_batch = repeated_inspections == "mixed-batch"
    mixed_inspections = repeated_inspections == "mixed"
    repeated_inspections = bool(repeated_inspections)
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    urls = [f"https://example.test/region/{index}" for index in range(5)]
    quote = "西口の入場料は大人37ユーロ。"
    body = "".join(f"Listing {row:03d} · 지역 경로, apertura de la taquilla.\n" for row in range(138))
    quote_offset = len(body) // 3
    sources = {url: body + f"Region reference {index}." for index, url in enumerate(urls)}
    sources[urls[0]] = body[:quote_offset] + "\n" + quote + "\n" + body[quote_offset:]
    reads = []

    def fetch(invocation):
        url = invocation.arguments["url"]
        reads.append((url, invocation.invocation_id))
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "items": [], "details": [], "completed_pages": 1,
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url}],
            "documents": [{"url": url, "text": sources[url], "links": []}],
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("browser_read_pages", "Read a native listing", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=("web",), code_mode_allowed=True,
        input_schema={"type": "object", "properties": {"url": {"type": "string"}},
                      "required": ["url"]}), fetch)
    runtime.active_tool_registry = registry
    # Simulate an upstream provider that takes longer on oversized request
    # histories. Measure the model-facing projection and the public response.
    slow_context_chars = 52_000 if repeated_inspections else 50_000

    class Model:
        def __init__(self):
            self.reset()

        def reset(self, research=True):
            self.research = research
            self.sizes = []
            self.error = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            size = len(json.dumps(kwargs["messages"], ensure_ascii=False))
            self.sizes.append(size)
            if size > slow_context_chars:
                time.sleep(.6)
            try:
                return self.respond(kwargs, len(self.sizes))
            except Exception as exc:
                if self.error is None:
                    self.error = exc
                raise

        def respond(self, kwargs, step):
            messages = kwargs["messages"]
            if not self.research:
                return {"content": [{"type": "text", "text": "Bonjour !"}], "stop_reason": "end_turn"}
            if step == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [{"id": "ticket", "description": "Tarif adulte, entrée ouest"}]})
            if step >= 2 + len(urls):
                code_mode = next(tool for tool in kwargs["tools"] if tool["name"] == "code_mode")
                scoped_tools = code_mode["input_schema"]["properties"]["tool_names"]["items"].get("enum", ())
                inspection_available = "inspect_retained_evidence" in scoped_tools
            if step <= 1 + len(urls):
                code = f"call_tool('browser_read_pages', {{'url': {urls[step - 2]!r}}})['output']"
            elif step <= 2 + len(urls) + 2 * repeated_inspections:
                if step == 2 + len(urls):
                    assert quote not in json.dumps(messages, ensure_ascii=False)
                assert inspection_available
                offset = quote_offset + 1
                if mixed_inspections and step == 4 + len(urls):
                    offset += len(quote) + 1
                code = ("call_tool('inspect_retained_evidence', "
                    f"{{'requests': [{{'invocation_id': {reads[0][1]!r}, "
                    f"'json_pointer': '/documents/0/text', 'offset': {offset}, "
                    f"'length': {len(quote)}}}]}})['output']")
                if mixed_batch and step == 4 + len(urls):
                    # One repeated lookup and a genuinely new passage in the final batch.
                    requests = [{"invocation_id": reads[0][1], "json_pointer": "/documents/0/text",
                                 "offset": offset, "length": len(quote)},
                                {"invocation_id": reads[1][1], "json_pointer": "/documents/0/text",
                                 "offset": step * 100, "length": 60}]
                    code = f"call_tool('inspect_retained_evidence', {{'requests': {requests!r}}})['output']"
            elif rejected_program and step == 3 + len(urls) + 2 * repeated_inspections:
                assert inspection_available is False
                response = call("code_mode", {"tool_names": ["inspect_retained_evidence"],
                    "code": "call_tool('inspect_retained_evidence', {})"})
                response["content"][0]["id"] += f"-{step}"
                return response
            else:
                assert step == 3 + len(urls) + 2 * repeated_inspections + rejected_program
                assert inspection_available is not repeated_inspections
                assert quote in json.dumps(messages, ensure_ascii=False)
                packet = evidence_packet(messages)
                blocks = [block for item in packet for block in item.get("inspected_evidence_blocks", ())
                          if block["invocation_id"] == reads[0][1]]
                blocks.extend(block for item in packet for window in item.get("current_inspected_windows", ())
                              if window["invocation_id"] == reads[0][1] for block in window.get("evidence_blocks", ()))
                proof = next(block["evidence_ref"] for block in blocks
                             if block.get("text", block.get("starts_with", "")).startswith(quote))
                table = f"| 観測 | 記録 |\n| --- | --- |\n| 料金 | {quote} |"
                return call("present_research_answer", {"answer": table, "outcome_updates": [
                    {"id": "ticket", "status": "verified", "evidence": [{"evidence_ref": proof, "quote": quote}]},
                ]})
            tool_name = "browser_read_pages" if step <= 1 + len(urls) else "inspect_retained_evidence"
            response = call("code_mode", {"tool_names": [tool_name], "code": code})
            response["content"][0]["id"] += f"-{step}"
            return response

    model = Model()
    research_elapsed, plain_elapsed, peaks = [], [], []
    app = create_app(runtime, AgentOrchestrator(model_client=model), registry)
    with TestClient(app) as client:
        for index, prompt in enumerate(("複数の会場を調べ、西口の料金を教えて。", "Compare ces salles et trouve le tarif à l’ouest.")):
            model.reset()
            reads.clear()
            conversation = f"web:bounded-research-{index}"
            start = time.perf_counter()
            response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
            research_elapsed.append(time.perf_counter() - start)
            if model.error:
                raise model.error
            assert response.status_code == 200 and quote in response.json()["text"], response.text
            assert f"| 観測 | 記録 |\n| --- | --- |\n| 料金 | {quote} |" in response.json()["text"]
            assert [url for url, _ in reads] == urls and len(model.sizes) == 8 + 2 * repeated_inspections + rejected_program
            with sqlite3.connect(runtime.checkpoint_path) as conn:
                payload, = conn.execute("SELECT payload FROM workflow_checkpoints WHERE conversation_id=?",
                                        (conversation,)).fetchone()
            outcome = json.loads(payload)["outcomes"]["ticket"]
            proof, = outcome["evidence"]
            assert outcome["status"] == "verified"
            assert proof["invocation_id"] == reads[0][1] and proof["value"] == quote
            peaks.append(max(model.sizes))

            model.reset(research=False)
            start = time.perf_counter()
            response = client.post("/api/chat", json={"text": "Bonjour !", "conversation_id": f"web:plain-{index}"})
            plain_elapsed.append(time.perf_counter() - start)
            assert response.status_code == 200 and response.json()["text"] == "Bonjour !"
            assert len(model.sizes) == 1

    record_property("peak_model_message_chars", max(peaks))
    record_property("mean_research_seconds", sum(research_elapsed) / len(research_elapsed))
    record_property("mean_plain_seconds", sum(plain_elapsed) / len(plain_elapsed))
    assert max(peaks) <= slow_context_chars, peaks
    assert sum(research_elapsed) / len(research_elapsed) < 6, research_elapsed
    assert sum(plain_elapsed) / len(plain_elapsed) < 1, plain_elapsed


@pytest.mark.parametrize("prompt,action", [
    ("Compare les tarifs et recommande une option.", "clean"),
    ("料金を比較して、おすすめを教えてください。", "repair"),
    ("Vergelijk de kosten en geef een aanbeveling.", "repair-deadline"),
    ("Σύγκρινε τις τιμές και πρότεινε μία επιλογή.", "repair-expired"),
    ("قارن الأسعار واقترح الخيار الأفضل.", "invalid"),
    ("Compara las tarifas y recomienda una opción.", "omit"),
])
def test_comparison_cites_captured_passages_in_the_answer(
        tmp_path, monkeypatch, record_property, prompt, action):
    import sqlite3
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    monkeypatch.setenv("NULLION_RESEARCH_WRITING_SECONDS", "60")
    monkeypatch.setenv("NULLION_AGENT_MODEL_TIMEOUT_SECONDS", "30")
    quotes = {"north": "Option nord · 24 € par personne", "south": "南のプラン・一人あたり38ユーロ"}
    urls = {key: f"https://example.test/{key}" for key in quotes}
    reads, calls = [], []
    unsupported = "Unverified draft: the second option costs 5 euros."
    answer = "24 € contre 38 € — option nord."

    def fetch(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "items": [], "details": [], "completed_pages": 2,
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url} for url in urls.values()],
            "documents": [{"url": urls[key], "text": quote + "\n" + "Conditions générales.\n" * 400,
                           "links": []} for key, quote in quotes.items()],
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("browser_read_pages", "Read two native source documents", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=("web",),
        input_schema={"type": "object", "properties": {"urls": {"type": "array", "items": {"type": "string"}}},
                      "required": ["urls"]}), fetch)
    runtime.active_tool_registry = registry

    class Model:
        error = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            calls.append(len(calls) + 1)
            try:
                return self.step(kwargs, calls[-1])
            except Exception as exc:
                if self.error is None:
                    self.error = exc
                raise

        def step(self, kwargs, step):
            if step == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "required_outcomes": [
                        {"id": key, "description": key} for key in quotes
                    ] + [{"id": "comparison", "description": prompt, "kind": "computation"}]})
            if step == 2:
                return call("browser_read_pages", {"urls": list(urls.values())})
            tools = {tool["name"] for tool in kwargs["tools"]}
            assert "present_research_answer" in tools
            passages = {row["value"]: row["evidence_ref"]
                        for item in evidence_packet(kwargs["messages"]) for document in item["documents"]
                        for window in document["text_windows"] for row in window.get("passages", ())}
            refs = {key: {"evidence_ref": passages[quote]} for key, quote in quotes.items()}
            assert step == 3
            if action in {"repair-deadline", "repair-expired"}:
                from nullion.research_budget import current_budget

                budget = current_budget()
                budget.finish_research("retained_inspection_limit")
                budget.writing_started -= 50.4 if action == "repair-deadline" else 60.
            invalid = action != "clean"
            south = {**refs["south"], "quote": "5 euros"} if invalid else refs["south"]
            marker = "cite" + "".join(ref["evidence_ref"] for ref in refs.values())
            return call("present_research_answer", {"answer": unsupported if invalid else f"{answer} {marker}",
                "findings": [{"text": unsupported, "evidence": [refs["north"]]}] if invalid else [],
                "outcome_updates": [
                    {"id": "north", "status": "verified", "evidence": [refs["north"]]},
                    {"id": "south", "status": "verified", "evidence": [south]},
                    *([] if invalid else [{"id": "comparison", "status": "verified", "evidence": list(refs.values())}]),
                ]})

    model = Model()
    conversation = "web:comparison-citations"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
        elapsed = time.monotonic() - started
    if model.error:
        raise model.error
    assert response.status_code == 200, response.text
    reply = response.json()["text"]
    partial = action != "clean"
    assert (quotes["north"] if partial else answer) in reply, reply
    assert "citeE" not in reply
    assert unsupported not in reply
    assert len(reads) == 1 and len(calls) == 3
    assert elapsed < 4, elapsed
    record_property("comparison_citation_seconds", elapsed)
    with sqlite3.connect(runtime.checkpoint_path) as conn:
        payload, = conn.execute("SELECT payload FROM workflow_checkpoints WHERE conversation_id=?", (conversation,)).fetchone()
    outcomes = json.loads(payload)["outcomes"]
    assert outcomes["north"]["status"] == "verified"
    assert outcomes["north"]["evidence"][0]["value"] == quotes["north"]
    if partial:
        assert outcomes["south"]["status"] == outcomes["comparison"]["status"] == "pending"
    else:
        assert outcomes["south"]["status"] == outcomes["comparison"]["status"] == "verified"
        assert [ref["value"] for ref in outcomes["comparison"]["evidence"]] == list(quotes.values())


@pytest.mark.parametrize("mode", [
    "draft", "invalid_link", "wrong_tool", "long_browser", "anonymous_fetch", "unsupported_field",
])
def test_publishes_verified_findings_when_only_unsupported_links_remain(tmp_path, monkeypatch, mode):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    url = "https://example.test/programme"
    unverified_url = "https://example.test/unverified-watch"
    premise = "Confirmar la sinopsis oficial"
    unsupported_claim = "La película relata una expedición a la Antártida."
    quote = "Verbena estrenó el 24 de noviembre y encabezó la clasificación de documentales."
    anonymous_fetch = mode == "anonymous_fetch"
    if anonymous_fetch:
        from datetime import UTC, datetime
        from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode

        monkeypatch.setenv("NULLION_DIRECT_WEB_FETCH_ENABLED", "1")
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id="fixture-network", principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=BoundaryKind.OUTBOUND_NETWORK, mode=PolicyMode.ALLOW, selector="*",
            created_by="fixture-user", created_at=datetime.now(UTC)))
    tool_name = "web_fetch" if anonymous_fetch else "browser_read_pages"
    pointer = "/text" if anonymous_fetch else "/documents/0/text"
    selected = (quote if anonymous_fetch else f"[Highlight start] {quote} [Highlight end]")
    if mode == "wrong_tool":
        selected += f" [stream]({unverified_url}) MEDIA: /tmp/private.png"
    if mode in {"long_browser", "anonymous_fetch"}:
        selected += f" [stream]({unverified_url})" + " Contexto editorial del estreno y audiencia." * 12
    padding = "Información previa sobre la página. " * 30
    native_text = padding + selected + "\n" + padding
    calls = []
    native_ids = []

    def read(invocation):
        native_ids.append(invocation.invocation_id)
        output = {
            "result_kind": "browser_page_collection", "completed_pages": 1,
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url}],
            "documents": [{"url": url, "text": native_text, "links": []}], "items": [], "details": [],
        }
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", output)

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    if anonymous_fetch:
        from nullion import tools
        from nullion.tools import register_web_fetch_tool

        def fetch(requested_url, _timeout):
            assert requested_url == url
            return {"page_url": url, "text": native_text, "fetch_provenance": "anonymous_public_http"}

        monkeypatch.setattr(tools, "_default_web_fetcher", fetch)
        register_web_fetch_tool(registry, fetch)
    else:
        registry.register(ToolSpec(
            tool_name, "Read a captured release listing", ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 2, capability_tags=("web",),
            input_schema={"type": "object", "properties": {"url": {"type": "string"}}, "required": ["url"]},
        ), read)
    runtime.active_tool_registry = registry

    class Model:
        seen_packet = False
        offered_tools = None

        def create(self, **options):
            if modeled := workflow_provider_reply(options, completion=False):
                return modeled
            calls.append(len(calls) + 1)
            if len(calls) == 1:
                return call("request_tool_scope", {
                    "capabilities": ["web"], "tool_names": [tool_name],
                    "required_tool_names": [tool_name], "evidence_policy": "fresh",
                    "required_outcomes": [
                        {"id": "recommendation", "description": "Estreno y popularidad"},
                        {"id": "watch", "kind": "source_link", "description": "Enlace directo"},
                        *([{"id": "premise", "description": premise}] if mode == "unsupported_field" else []),
                        *([{"id": "coverage", "kind": "read_coverage", "description": "Páginas consultadas"}]
                          if not anonymous_fetch else []),
                    ],
                })
            if len(calls) == 2:
                return call(tool_name, {"url": url})
            if len(calls) == 3:
                if anonymous_fetch:
                    rows = runtime.store.list_recent_conversation_events(
                        "web:publish-verified-findings", event_type="conversation.tool_timing")
                    native_ids.extend(row["invocation_id"] for row in rows if row["tool_name"] == tool_name
                                      and row["status"] == "completed")
                update = call("request_tool_scope", {"capabilities": ["web"], "tool_names": [],
                    "required_tool_names": [], "evidence_policy": "fresh", "outcome_updates": [{
                        "id": "recommendation", "status": "verified",
                        "evidence": [{"invocation_id": native_ids[0], "json_pointer": pointer,
                                      "offset": len(padding), "value": selected}],
                    }]})
                update["content"][0]["id"] = "scope-record-finding"
                return update
            self.offered_tools = {tool["name"] for tool in options["tools"]}
            self.seen_packet = any(
                "Publish the supported findings" in block.get("text", "") and quote in block["text"]
                for message in options["messages"] for block in message["content"] if isinstance(block, dict)
            )
            if mode not in {"draft", "invalid_link", "unsupported_field"}:
                response = call("request_tool_scope", {"capabilities": ["web"]})
                response["content"][0]["id"] = "unavailable-final-tool"
                return response
            answer = quote
            updates = []
            if mode in {"invalid_link", "unsupported_field"}:
                answer += f" [Ver ahora]({unverified_url})"
                updates.append({"id": "watch", "status": "verified", "evidence": [{
                    "evidence_ref": "E0000000000000000",
                }]})
            if mode == "unsupported_field":
                updates.append({"id": "premise", "status": "verified", "evidence": [{
                    "evidence_ref": "E0000000000000001",
                }]})
            submission = {"answer": answer, "outcome_updates": updates}
            response = call("present_research_answer", submission)
            response["content"][0]["id"] = f"publication-{len(calls)}"
            return response

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post("/api/chat", json={
            "conversation_id": "web:publish-verified-findings",
            "text": "Recomiéndame un documental recién estrenado y dame el enlace directo.",
        })

    assert response.status_code == 200, response.text
    reply = response.json()["text"]
    assert (quote in reply) is (mode != "long_browser"), reply
    assert "Enlace directo" in reply
    assert unverified_url not in reply and "[Highlight" not in reply and "Información previa" not in reply
    assert response.json()["type"] == "message" and not response.json()["artifacts"]
    assert "MEDIA:" not in reply
    if mode == "unsupported_field":
        assert premise in reply and len(calls) == 4
        assert unsupported_claim not in reply
        assert "Excerpts from verified sources" not in reply and url in reply
        assert "Pages I opened before the answer stopped" not in reply
        events = runtime.store.list_recent_conversation_events(
            "web:publish-verified-findings", event_type="conversation.research_citation_rejected")
        assert any(row.get("resolution") == "published_grounded_partial" for row in events)
    else:
        assert model.seen_packet and model.offered_tools == {"present_research_answer"}
        assert len(calls) == 4
    assert len(native_ids) == 1
    if anonymous_fetch:
        assert "Excerpts from sources I checked" not in reply
        assert url in reply


@pytest.mark.parametrize("second_source_available, count", [(True, 2), (False, 2), (True, 4)])
def test_failed_batch_hands_successful_individual_reads_to_shared_writer(tmp_path, monkeypatch, second_source_available, count):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_RESEARCH_MODEL_CALLS", "8")
    monkeypatch.setenv("NULLION_AGENT_TURN_MAX_ITERATIONS", "4")
    monkeypatch.setenv("NULLION_BROWSER_AGENT_TURN_MAX_ITERATIONS", "4")
    monkeypatch.setenv("NULLION_DOCTOR_ENABLED", "false")
    urls = ["https://galerie.test/expo", "https://musee.test/expo"]
    facts = ["入場は午後八時からで、料金は無料です。", "入場は午後九時からで、料金は千円です。"]
    if count == 4:
        urls.extend(["https://art.test/expo", "https://halle.test/expo"])
        facts.extend(["入場は午前十時からで、料金は五百円です。", "入場は午前十一時からで、料金は三百円です。"])
    captured = dict(zip(urls, facts, strict=True))
    if not second_source_available:
        del captured[urls[1]]
    calls = []
    standalone_description = "入場券の提示方法"
    ticket_fact = "入場券は窓口で提示してください。"

    def read(invocation):
        calls.append(invocation.tool_name)
        if invocation.tool_name == "browser_read_pages":
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "result_kind": "browser_page_collection", "completed_pages": 0, "documents": [],
                "pages": [{"requested_url": url, "read_kind": "text", "status": "failed",
                           "failure_reason": "source_timeout"} for url in urls],
            })
        index = invocation.arguments["index"]
        url, fact = urls[index], facts[index]
        if url not in captured:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed",
                              {"failure_reason": "source_timeout"}, error="Page read timed out.")
        body = f"会場の案内。\n{fact}\n{ticket_fact}\n" + "入場券は現地で受け取れます。 " * 220
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_rendered_text", "page_url": url, "text": body, "length": len(body),
            "document_title": f"会場 {index + 1}", "selector": "#hours",
            "link_coverage": {"scope_found": True}, "record": {"url": url, "text": body, "selector": "#hours"},
        })

    registry = ToolRegistry()
    for name in ("browser_read_pages", "browser_extract_text"):
        registry.register(ToolSpec(name, "Read public fixture", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                                   False, 3, capability_tags=("web",)), read)

    class Model:
        steps = 0

        def create(self, **options):
            if response := workflow_provider_reply(options, completion=False):
                return response
            if is_tool_scope_request(options):
                return {"stop_reason": "end_turn", "content": [
                    {"type": "text", "text": '{"capabilities":[],"confidence":1}'}]}
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["web"],
                    "tool_names": ["browser_read_pages", "browser_extract_text"], "evidence_policy": "fresh",
                    "required_outcomes": [{"id": "hours", "kind": "fact", "description": "各会場の入場時間",
                        "itemized": {"minimum": count, "allow_alternative_items": False, "one_item_per_explicit_url": False,
                                     "fields": [
                            {"id": "time", "label": "入場時間", "qualifies_item": False},
                            {"id": "price", "label": "入場料"},
                            {"id": "source", "label": "会場の案内ページ", "kind": "source_link",
                             "link_authority": "supporting_source", "link_required_for_inclusion": False},
                        ]}}, {"id": "ticket", "kind": "fact", "description": standalone_description}]})
            if self.steps == 2:
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"} for url in urls]})
            if self.steps == 3:
                tools = [call("browser_extract_text", {"index": index})["content"][0] for index in range(count)]
                for index, tool in enumerate(tools):
                    tool["id"] = f"rendered-{index}"
                return {"stop_reason": "tool_use", "content": tools}
            assert self.steps == 4
            packet, = [part["text"] for message in options["messages"] for part in message.get("content", [])
                       if part.get("text", "").startswith("Retained native document evidence.")]
            documents = {doc["source_url"]: (entry["invocation_id"], doc)
                         for entry in json.loads(packet.splitlines()[-2]) for doc in entry.get("documents", [])}
            assert set(documents) == set(captured)
            assert [tool["name"] for tool in options["tools"]] == ["present_research_answer"]
            ticket = next(window for window in documents[urls[0]][1]["text_windows"] if ticket_fact in window["value"])
            return call("present_research_answer", {"outcome_updates": [{
                "id": "ticket", "status": "verified", "evidence": [
                    {"evidence_ref": ticket["evidence_ref"], "quote": ticket_fact}],
            }], "items": [
                {"outcome": "hours", "title": {"evidence_ref": document["title_evidence_ref"]},
                 "fields": {
                     **{field: {"status": "supported", "evidence": {"evidence_ref": window["evidence_ref"], "quote": fact}}
                        for field in ("time", "price")},
                     # The other venue cannot supply this item's supporting link.
                     "source": {"status": "supported", "evidence": {"evidence_ref": (
                         documents[urls[1]][1] if second_source_available and url == urls[0]
                         else document)["opened_source_evidence_ref"]}},
                 }}
                for url, (_, document) in documents.items()
                for fact in (captured[url],)
                for window in (next(row for row in document["text_windows"] if fact in row["value"]),)
            ]})

    model = Model()
    conversation = "web:rendered-read-after-batch-failure"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": conversation, "text": "各会場の入場時間と入場料を比較して。"})
    assert response.status_code == 200
    answer = response.json()["text"]
    events = runtime.store.list_conversation_events(conversation)
    trace = [(row.get("tool_name"), row.get("tool_names"), row.get("status"), row.get("research_phase"),
              row.get("compact_research_handoff_skip")) for row in events if row["event_type"] in
             {"conversation.tool_timing", "conversation.model_timing"}]
    assert all(fact in answer and url in answer for url, fact in captured.items()), (
        answer, model.steps, calls, trace)
    assert all(answer.count(fact) == 1 and f"入場時間 / 入場料 — {fact}" in answer
               for fact in captured.values()), answer
    assert "Still to confirm" not in answer
    for index, url in enumerate(captured, start=1):
        section = answer.split(f"**会場 {index}**", 1)[1].split("**", 1)[0]
        if second_source_available and index == 1:
            assert urls[1] not in section and url in section
        else:
            from urllib.parse import urlsplit
            assert f"[{urlsplit(url).hostname}]({url})" in section
    if not second_source_available:
        assert facts[1] not in answer and urls[1] not in answer
    assert standalone_description not in answer
    assert ticket_fact in answer
    assert calls == ["browser_read_pages"] + ["browser_extract_text"] * count
    assert model.steps == 4
    scope_results = [row for row in events if row.get("tool_name") == "request_tool_scope"]
    assert len(scope_results) == 1
    assert any(row.get("research_writer") == "llamaindex" for row in events), trace
    assert not any(row["event_type"] == "conversation.research_citation_rejected" for row in events)


@pytest.mark.parametrize("mode", [
    "open-sources", "open-sources-punctuation", "open-sources-different-title", "listing-title", "publisher-headline", "both-titles", "native-lead", "unrelated-section",
    "typed-fields", "typed-omission", "typed-exact-publisher-value", "typed-unbound-title",
    "typed-unbound-wrong-source", "typed-no-title", "typed-destination-identity", "open-sources-overlap",
])
def test_comparison_source_assignments_preserve_supported_partial_reply(tmp_path, monkeypatch, mode):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    listing, publisher = "https://catalog.test/expos", "https://galerie.test/lumiere"
    title, listed_date, ticket_info = "光の展覧会", "12月4日", "入場券は窓口で受け取れます。"
    headline = f"開催のお知らせ「{title}」"
    if mode == "publisher-headline":
        headline = f"{title}｜開催のお知らせ｜{title}"
    different_title = mode == "open-sources-different-title"
    if mode in {"open-sources-punctuation", "open-sources-different-title"}:
        title = "光 & 影 展覧会"
        headline = "光 影 別館 展覧会" if different_title else "光 影 展覧会"
    source_restriction = mode not in {"open-sources-overlap", "open-sources", "open-sources-punctuation",
                                      "open-sources-different-title", "typed-destination-identity"}
    overlap = mode == "open-sources-overlap"
    assigned_source = publisher
    headed_section = mode in {"native-lead", "unrelated-section"}
    primary_heading = headline if headed_section or mode in {"open-sources-punctuation", "open-sources-different-title"} else title
    section_heading = "別の展覧会"
    section = f"{section_heading}\n" if mode == "unrelated-section" else ""
    exact_value = mode == "typed-exact-publisher-value"
    ticket_location = "東側窓口"
    publisher_sentence = f"「{title}」の入場券は{ticket_location}で受け取れます。"
    columns = ["展覧会", "開催日"]
    values = [title, listed_date]
    if mode == "typed-unbound-wrong-source":
        columns.append("入場券")
        values.append(ticket_info)
    table = "\t".join(columns) + "\n" + "\t".join(values)
    reads = []

    def fetch(invocation):
        reads.append(invocation.invocation_id)
        documents = [{"url": listing, "text": table, "table_text": table,
                      "table_headers": [{"offset": 0, "columns": columns}]}]
        if len(reads) == 1:
            documents.append({
                "url": publisher, "document_title": headline, "atomic_text_capture": True,
                **({"text": publisher_sentence} if exact_value else {
                    "primary_heading": primary_heading, "text": f"{primary_heading}\n{section}{ticket_info}",
                    "headings": [{"level": 1, "text": primary_heading},
                                 *([{"level": 2, "text": section_heading}] if section else [])],
                }),
                **({"table_text": "会場案内\t公開中"} if source_restriction else {}),
            })
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "completed_pages": len(documents),
            "pages": [{"status": "completed", "read_kind": "text", "page_url": doc["url"]}
                      for doc in documents],
            "documents": documents,
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("browser_read_pages", "Read source fixtures", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=("web",)), fetch)

    class Model:
        steps = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=False):
                return reply
            if is_tool_scope_request(options):
                return {"stop_reason": "end_turn", "content": [
                    {"type": "text", "text": '{"capabilities":[],"confidence":1}'}]}
            self.steps += 1
            if self.steps == 1:
                itemized = {"fields": [
                    {"id": "name", "label": "展覧会", "presentation": "item_identity"},
                    {"id": "date", "label": "開催日", "source_labels": ["開催日"]},
                    # This fixture requests literal excerpts for both fields.
                    {"id": "tickets", "label": "入場券", "source_labels": ["入場券"]},
                    {"id": "page", "label": "案内ページ", "kind": "source_link",
                     "link_authority": "supporting_source"},
                ]}
                if source_restriction:
                    itemized["item_sources"] = [{"title": title, "urls": [assigned_source]}]
                return call("request_tool_scope", {"capabilities": ["web"],
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [{"id": "details", "description": "展覧会の案内", "itemized": itemized}]})
            if self.steps == 2:
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"}
                                                            for url in (listing, publisher)]})
            if overlap and self.steps == 3:
                again = call("browser_read_pages", {"pages": [{"url": listing, "read_kind": "text"}]})
                again["content"][0]["id"] = "updated-listing"
                return again
            if self.steps == 4 and source_restriction:
                # A partial assignment can be reviewed once against the same captures.
                assert [tool["name"] for tool in options["tools"]] == ["present_research_answer"]
                return call("present_research_answer", {"items": []})
            assert self.steps == 3 + overlap
            documents = {doc["source_url"]: doc for row in evidence_packet(options["messages"])
                         for doc in row["documents"]}

            def ref(url, value):
                return capture_proof(documents[url], value)

            anchors = [ref(listing, title)]
            if mode in {"publisher-headline", "both-titles", "typed-destination-identity"}:
                if mode != "both-titles":
                    anchors.clear()
                anchors.append({"evidence_ref": documents[publisher]["title_evidence_ref"], "quote": title})
            if mode == "typed-unbound-title":
                anchors = [{"evidence_ref": "Effffffffffffffff", "quote": title}]
            ticket = (ref(listing, ticket_info) if mode == "typed-unbound-wrong-source"
                      else ref(publisher, ticket_location if exact_value else ticket_info))
            fields = {"tickets": {"status": "supported", "evidence": ticket}, "page": {"status": "missing"}}
            if mode != "typed-omission":
                fields["date"] = {"status": "supported", "evidence": ref(listing, listed_date)}
            if exact_value:
                fields["tickets"]["source_form"] = "prose"
            if mode == "typed-destination-identity":
                fields["date"] = {"status": "missing"}
            publication = {"items": [{"outcome": "details", "fields": fields,
                            **({"title": anchor} if mode != "typed-no-title" else {})} for anchor in anchors]}
            from jsonschema import Draft202012Validator
            tool = next(tool for tool in options["tools"] if tool["name"] == "present_research_answer")
            if mode != "typed-no-title":
                Draft202012Validator(tool["input_schema"]).validate(publication)
            return call("present_research_answer", publication)

    model = Model()
    conversation = "web:assigned-research-sources"
    restriction = "の情報のみを使って" if source_restriction else "も参考にして"
    prompt = f"{listing} に掲載された「{title}」の開催日と入場券を {publisher} {restriction} 教えて。"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": conversation, "text": prompt})
    assert response.status_code == 200, response.text
    answer = response.json()["text"]
    events = runtime.store.list_conversation_events(conversation)
    verification = next((row for row in events if row["event_type"] == "conversation.research_items_verified"), None)
    assert verification, (answer, reads, model.steps, [e["event_type"] for e in events])
    assert not any(row["event_type"] == "conversation.model_failure" for row in events)
    if mode in {"typed-unbound-title", "typed-no-title"}:
        assert verification["verified_items"] == 0 and ticket_info not in answer
        assert len(reads) == 1 and model.steps == 3
        return
    assert answer.count(f"**{title}**") == 1 and headline not in answer, answer
    if exact_value:
        assert f"入場券 — {ticket_location}" in answer and publisher_sentence not in answer, answer
    elif mode in {"unrelated-section", "typed-unbound-wrong-source"} or different_title:
        assert ticket_info not in answer, answer
    else:
        assert ticket_info in answer and publisher in answer, answer
    if source_restriction and mode != "typed-omission":
        assert sum(row["count"] for row in verification["unpublished_fields"]
                   if row["field"] == "date") == (2 if mode == "both-titles" else 1)
    if mode.startswith("typed-"):
        timing = next(row for row in runtime.store.list_conversation_events(conversation)
                      if row.get("compact_research_projection", {}).get("writer_field_states"))
        states = {row["field"]: row["state"] for row in timing["compact_research_projection"]["writer_field_states"]}
        assert states == {"date": {"typed-omission": "omitted", "typed-destination-identity": "missing"}.get(mode, "submitted"),
                          "page": "missing", "tickets": "submitted"}
        assert any(row["field"] == "tickets" for row in verification["unpublished_fields"]) == (
            mode == "typed-unbound-wrong-source")
    if mode == "unrelated-section":
        assert {"outcome": "details", "field": "tickets", "reason": "different_source", "count": 1} in verification["unpublished_fields"]
    assert ("開催日 — 12月4日" in answer) == mode.startswith("open-sources"), answer
    assert len(reads) == 1 + overlap and model.steps == 3 + overlap + source_restriction

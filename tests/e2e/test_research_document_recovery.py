"""Keep native page facts through the public answer and timeout routes."""
import json
import os
import re
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize('mode', ['verified', 'wrong_kind', 'stale', 'omitted', 'optional_stale', 'late_source',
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
    quote = '入場は午後八時です。'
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
            document.update(selector='#hours', link_coverage={'scope_found': True})
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url}],
            'documents': [document],
            **({'details': [{'source_page_url': url, 'price': '¥1180'}]} if mode == 'unscoped_page' else {}),
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec(tool_name, 'Read the selected sources', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=('web',)), read)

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
                    'required_tool_names': [tool_name], 'required_outcomes': [
                        {'id': 'time', 'description': '入場時間'},
                        {'id': 'opened', 'description': '確認した一次資料', 'kind': 'source_link',
                         'required': mode != 'optional_stale'},
                        {'id': 'listed', 'description': '掲載先', 'kind': 'listed_link'},
                        *([{'id': 'price', 'description': '北の入場料金'}] if mode == 'unscoped_page' else []),
                    ]})
            if self.steps == 2:
                return call(tool_name, {})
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
            source_url = explicit if self.steps == 5 else opened
            open_id, = [key for key, row in inventory.items()
                        if row == {'kind': 'source_link', 'url': source_url}]
            list_id, = [key for key, row in inventory.items()
                        if row == {'kind': 'listed_link', 'url': listed}]
            source_id = list_id if unscoped else {
                'stale': unknown, 'optional_stale': unknown, 'wrong_kind': list_id,
            }.get(mode, open_id)
            fact = {'invocation_id': reads[0], 'json_pointer': '/text' if text_read else '/documents/0/text',
                    'value': quote}
            if text_read or mode == 'unscoped_excerpt':
                fact['text_match'] = 'unique_substring'
            fact_evidence = [fact]
            if mode == 'verified':
                fact_evidence.insert(0, {'evidence_ref': open_id})
            elif mode == 'unscoped_authored':
                fact_evidence.append({'invocation_id': reads[0], 'json_pointer': '/documents/0/url', 'value': opened})
            updates = [{'id': 'time', 'status': 'verified', 'evidence': fact_evidence},
                       {'id': 'listed', 'status': 'verified', 'evidence': [{'evidence_ref': list_id}]}]
            if mode == 'unscoped_page':
                updates.append({'id': 'price', 'status': 'verified', 'evidence': [
                    {'invocation_id': reads[0], 'json_pointer': '/details/0/price', 'value': '¥1180'},
                ]})
            early_partial = mode == 'omitted' or (mode == 'late_source' and self.steps == 3)
            if not early_partial:
                proof = ({'invocation_id': reads[0], 'json_pointer': '/links/0/url', 'value': listed}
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
            return call('present_research_answer', {
                'answer': f'{summary} {links} {source_marker}',
                'findings': [{'text': quote, 'evidence': [fact]}] if not unscoped or mode == 'unscoped_authored' else [],
                'outcome_updates': updates,
            })

    model = Model()
    conversation = f'web:citation-inventory-{mode}'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        prompt = ('北と南の合計、確認した一次資料と掲載先を教えて。' if text_read else
                  '入場時間と確認した一次資料、掲載先を教えて。')
        if mode == 'late_source':
            prompt = f'{prompt} {opened} {explicit}'
        response = client.post('/api/chat', json={
            'text': prompt, 'conversation_id': conversation})
        elapsed = time.monotonic() - started
        record_property('citation_assembly_seconds', elapsed)
        assert elapsed < 4, f'Citation assembly took {elapsed:.2f}s with local reads'
        assert response.status_code == 200, response.text
        published = response.json()['text']
        expected_fact = '¥1180' if text_read else quote
        if unscoped:
            assert quote not in published and unknown not in published and '[[' not in published, published
            unresolved = published.split('What I couldn’t verify', 1)[1]
            assert '入場時間' in unresolved and '確認した一次資料' in unresolved, published
            assert opened in published
            if mode == 'unscoped_page':
                assert '¥1180' in published.split('What I couldn’t verify', 1)[0], published
        else:
            assert expected_fact in published and published.count(listed) == 1, (published, model.steps, reads)
            assert 'destination unchecked' in published and unknown not in published and '[[' not in published
        turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
        complete = mode in {'verified', 'optional_stale', 'late_source', 'text_link'}
        assert turn['response_fulfilled'] is complete
        assert (model.steps, len(reads)) == ((5, 2) if mode == 'late_source' else (3, 1))
        assert ('What I couldn’t verify' in published) is not complete
        if mode == 'verified':
            assert r'会場の案内 \[一次資料\]' in published and ']([Opened source]' not in published
        if mode in {'verified', 'text_link'}:
            assert published.count(opened) == 1 and f'[Opened source]({opened})' in published
            assert not runtime.store.list_recent_conversation_events(
                conversation, event_type='conversation.research_citation_rejected')
        if mode == 'text_link':
            assert '会場の料金案内' in published and 'browser_extract_text' not in published
            assert 'browser-session-opaque' not in published
        elif not complete:
            assert '確認した一次資料' in published
        if mode == 'late_source':
            assert published.count(explicit) == 1 and f'[Opened source]({explicit})' in published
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



@pytest.mark.parametrize('mode', ['fully_reviewed', 'compound_review', 'bad_reviewed_quote',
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
    documents = [f'{passage}\n' + 'Règlement intérieur. ' * (80 if mode != 'preview_only' else 275)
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
            updates = [{'id': key, 'status': 'verified', 'evidence': [
                {'invocation_id': reads[0], 'json_pointer': f'/documents/{i}/text',
                 'value': passage, 'text_match': 'unique_substring'}]}
                for i, (key, passage) in enumerate(zip(('nord', 'sud'), passages, strict=True))]
            findings = [{'text': passage, 'evidence': update['evidence']}
                        for passage, update in zip(passages, updates, strict=True)]
            proofs = [{'outcomes': ['sources'], 'refs': source_refs}]
            if mode == 'fact_sources_only':
                proofs, findings = [], []
                for i, update in enumerate(updates):
                    ref = update['evidence'][0]
                    ref['json_pointer'] = f'/details/{i}/availability'
                    ref.pop('text_match')
            if mode in {'fully_reviewed', 'compound_review'}:
                if mode == 'fully_reviewed':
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
                    {'invocation_id': reads[0], 'json_pointer': '/documents/0/refund_date',
                     'value': None}]})
            else:
                bad_ref = 'E0000000000000000' if mode == 'unknown_id' else 'invented-reference'
                proofs.append({'outcomes': ['refund'], 'refs': [bad_ref]})
            if mode == 'mixed_with_navigation':
                refs = [{'invocation_id': reads[0], 'json_pointer': '/documents/2/text', 'value': navigation}]
                findings.append({'text': navigation, 'evidence': refs})
                updates.append({'id': 'availability', 'status': 'verified', 'evidence': refs})
            return call('present_research_answer', {
                'answer': '\n'.join((*passages, 'Les pages consultées ne montrent aucune date limite de remboursement.')),
                'proofs': proofs, 'outcome_updates': updates,
                'findings': [] if mode in {'fully_reviewed', 'compound_review'} else findings})

    conversation = f'web:checked-refund-{mode}'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post('/api/chat', json={'text': (
            'Compare le prix et les places dans les deux pages. Indiquent-elles une date limite de remboursement ? '
            + ' '.join(sources)), 'conversation_id': conversation})
    assert response.status_code == 200, response.text
    reply = response.json()['text']
    assert all(passage in reply for passage in passages) and navigation not in reply, reply
    assert all(reply.count(url) == 1 for url in sources), reply
    completed = mode in {'fully_reviewed', 'compound_review'}
    assert ('ne montrent aucune date limite' in reply) is completed
    assert ('What I couldn’t verify' in reply) is not completed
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
        if mode == 'fully_reviewed':
            assert [(ref['json_pointer'], ref['value']) for ref in outcomes['refund']['evidence']] == [
                ('/documents/0/truncated', False), ('/documents/1/truncated', False)]


@pytest.mark.parametrize('proof_kind', [
    'link_with_findings', 'link_without_findings', 'link_only_findings', 'wrong_quote',
    'link_then_wrong_quote', 'wrong_quote_then_link', 'shared_proofs', 'unread_target',
    'same_page_correction', 'signed_link_only', 'link_list_only',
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
    partial = proof_kind in {'link_with_findings', 'shared_proofs'}

    def read(invocation):
        reads.append(invocation.invocation_id)
        result = ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': page} for page in (
                (url, other) if partial else (url,))],
            'documents': [{'url': url, 'text': quote}],
        })
        if proof_kind == 'shared_proofs':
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
                        {'id': 'event', 'description': 'Horario y precio de entrada'},
                        {'id': 'source', 'description': 'Programa oficial', 'kind': 'source_link'},
                    ]})
            if step == 2:
                return call('browser_read_pages', {})
            fact = {'invocation_id': reads[0], 'json_pointer': '/documents/0/text', 'value': quote}
            link = {'invocation_id': reads[0], 'json_pointer': '/pages/0/page_url', 'value': url}
            if step == 3:
                if proof_kind == 'shared_proofs':
                    return call('present_research_answer', {'answer': f'{unsupported} {other}', 'proofs': [
                        {'outcomes': ['event', 'source'], 'refs': [registered['link']]},
                        {'outcomes': ['event'], 'refs': [registered['fact']]},
                    ]})
                wrong_quote = {**fact, 'value': unsupported}
                proofs = {'wrong_quote': [wrong_quote], 'link_then_wrong_quote': [link, wrong_quote],
                          'wrong_quote_then_link': [wrong_quote, link]}.get(proof_kind, [link])
                if proof_kind == 'link_with_findings':
                    proofs = [{**link, 'json_pointer': '/pages/1/page_url', 'value': other}]
                finding = ({**fact, 'json_pointer': '/documents/0/url', 'value': url}
                           if proof_kind == 'link_only_findings' else fact)
                if proof_kind in {'signed_link_only', 'link_list_only'}:
                    finding = {**fact, 'json_pointer': '/documents/1/text',
                               'value': signed if proof_kind == 'signed_link_only' else links_only}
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
    assert quote in reply and reply.count(url) == 1 and unsupported not in reply and signed not in reply, reply
    assert len(reads) == 1 and len(calls) == (3 if partial else 4)
    assert ('What I couldn’t verify' in reply) is partial
    assert elapsed < 4, elapsed
    record_property('citation_completion_seconds', elapsed)
    final = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
    assert final['response_fulfilled'] is (not partial)
    rejection, = runtime.store.list_recent_conversation_events(
        conversation, event_type='conversation.research_citation_rejected')
    assert (rejection.get('resolution') == 'published_grounded_partial') is partial
    with closing(sqlite3.connect(runtime.checkpoint_path)) as database:
        payload, = database.execute('SELECT payload FROM workflow_checkpoints WHERE conversation_id=?',
                                   (conversation,)).fetchone()
    outcomes = json.loads(payload)['outcomes']
    assert outcomes['source']['status'] == 'verified'
    assert outcomes['event']['status'] == ('pending' if partial else 'verified')


@pytest.mark.parametrize('mode', ['comparison', 'duplicate_sources', 'emphasized_source_urls', 'source_only',
                                  'linked_recommendation', 'linked_comparison_fields', 'linked_exact_value',
                                  'linked_numbered', 'shared_source'])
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
            fields = [{'invocation_id': reads[0], 'json_pointer': f'/documents/{index}/text',
                       'text_match': 'unique_substring', 'value': value}
                      for index, (_, value, _) in enumerate(subjects)]
            groups = [{'subject': name, 'fields': [{'label': '合計', 'evidence': field}]}
                      for (name, _, _), field in zip(subjects, fields, strict=True)]
            answer = '差額は ¥190 です。'
            if mode == 'shared_source':
                answer = f'**北** と **南** の差額は ¥190 です。 [情報源]({subjects[0][2]})'
            elif mode.startswith('linked_'):
                if mode == 'linked_numbered':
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
                    'invocation_id': reads[0], 'json_pointer': f'/documents/{i}/url', 'value': url}}]}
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
            assert ('リンク' in published) is (mode == 'source_only')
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


@pytest.mark.parametrize('repair_succeeds', [False, True])
def test_scoped_empty_citation_repair_keeps_the_successful_fallback(tmp_path, monkeypatch, repair_succeeds):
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
            assert self.steps in (4, 5)
            packet = json.dumps(kwargs['messages'], ensure_ascii=False)
            assert reads['#initial'] in packet and '/text' in packet
            if self.steps == 5:
                assert 'verified_empty_regions' in packet
            corrected = self.steps == 5 and repair_succeeds
            return call('present_research_answer', {
                'answer': '北は ¥1180。南の価格は未掲載です。' if corrected else '未検証: 南は ¥10。',
                'findings': [{'text': line, 'evidence': [{'invocation_id': reads[selected],
                    'json_pointer': '/text', 'value': line, 'text_match': 'unique_substring'}]}
                    for line in ('合計 ¥1180', '価格未掲載')],
                'outcome_updates': [
                    {'id': 'empty', 'status': 'verified', 'evidence': [{'invocation_id': reads['#initial'],
                        'json_pointer': '/text' if corrected else '/missing', 'value': ''}]},
                    {'id': 'facts', 'status': 'verified', 'evidence': [{'invocation_id': reads[selected],
                        'json_pointer': '/text', 'value': facts}]},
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
        assert turn['response_fulfilled'] is repair_succeeds and model.steps == 5 and len(reads) == 2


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
        if kind == "browser_page_collection":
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
                    names = ["browser_read_pages"]
                    outcomes = [{"id": "listing", "description": "Precio, tamaño y valoración"}]
                    if required_action:
                        names.append("save_fixture_note")
                        outcomes.append({"id": "saved", "kind": "action", "description": "Guardar la nota"})
                    return call("request_tool_scope", {"capabilities": ["web"], "tool_names": names,
                        "required_tool_names": names, "required_outcomes": outcomes})
                if self.steps == 2:
                    return call("browser_read_pages", {"url": url})
                if self.steps == 3:
                    context = str(kwargs["messages"])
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
            assert "Here’s what I could verify" in reply
            assert '📊' in reply and '\n1. ' in reply
    assert len(reads) == 1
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
        assert model.steps == 3


@pytest.mark.parametrize("code_mode,prompt,structured,inspection_alias", [
    (False, "Compara el precio y la valoración.", False, False),
    (True, "価格と評価を比べてください。", False, False),
    (True, "قارن السعر والتقييم.", False, True),
    (True, "¿Hay un tamaño mayor? Dame el enlace.", True, False),
    (False, "大きいサイズのリンクを教えてください。", True, False),
])
def test_inspected_excerpt_finishes_research_without_citation_retries(
        tmp_path, monkeypatch, record_property, code_mode, prompt, structured, inspection_alias):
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
    paragraph = "Verbena B · " + "Información de la opción. " * 8 + quote
    source = f"Verbena A · {quote}\n" + "Información general.\n" * 210 + paragraph + "\n" + "Condiciones.\n" * 430
    start = source.index(paragraph)
    link = "https://example.test/verbena/grande?ref=" + "x" * 370
    label = "Verbena B — tamaño grande"
    links = [{"text": "Opciones pequeñas", "url": "https://example.test/verbena/pequena"},
             {"text": label, "url": link}]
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
                    "offset": 0 if structured else start, "length": 2400,
                }]})
            assert self.steps == 4, "A citation retry reached the provider"
            packet = evidence_packet(kwargs["messages"])
            if structured:
                assert link in str(kwargs["messages"])
                references = {field["field"]: field["evidence_ref"]
                              for item in packet for field in item.get("inspected_evidence_fields", ())
                              if field["invocation_id"] == reads[0]}
                proof = [{"evidence_ref": references[f"/documents/0/links/1/{field}"]} for field in ("text", "url")]
                return call("present_research_answer", {"answer": f"{label} [Ver oferta]({link})", "outcome_updates": [
                    {"id": "row", "status": "verified", "evidence": proof},
                ]})
            blocks = [block for item in packet for block in item.get("inspected_evidence_blocks", ())]
            block = next((block for block in blocks if block["starts_with"].startswith("Verbena B")), None)
            assert block, blocks
            assert quote not in block["starts_with"] and paragraph in str(kwargs["messages"])
            proof = {"evidence_ref": block["evidence_ref"], "quote": quote}
            if inspection_alias:
                inspections = [row for message in kwargs["messages"]
                    for part in message.get("content", ()) if part.get("type") == "tool_result"
                    for item in part.get("content", ()) if item.get("type") == "text"
                    for row in (json.loads(item["text"]).get("output") or {}).get("operations", ())
                    if row.get("tool_name") == "inspect_retained_evidence"]
                inspection, = inspections
                proof = {"invocation_id": inspection["invocation_id"],
                         "json_pointer": "/windows/0/content", "text_match": "unique_substring", "value": quote}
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
        assert proof["invocation_id"] == reads[0] and proof["offset"] == start + paragraph.index(quote)


@pytest.mark.parametrize("repeated_inspections", [False, True, "rejected_program"])
def test_multi_page_research_bounds_provider_context_and_reuses_early_source(
        tmp_path, monkeypatch, record_property, repeated_inspections):
    import sqlite3
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    rejected_program = repeated_inspections == "rejected_program"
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
                code = ("call_tool('inspect_retained_evidence', "
                    f"{{'requests': [{{'invocation_id': {reads[0][1]!r}, "
                    f"'json_pointer': '/documents/0/text', 'offset': {quote_offset + 1}, "
                    f"'length': {len(quote)}}}]}})['output']")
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
                proof = next(block["evidence_ref"] for item in evidence_packet(messages)
                    for block in item.get("inspected_evidence_blocks", ())
                    if block["invocation_id"] == reads[0][1])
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


@pytest.mark.parametrize("prompt,action,expected_calls", [
    ("Compare les tarifs et recommande une option.", "clean", 3),
    ("料金を比較して、おすすめを教えてください。", "repair", 4),
    ("Vergelijk de kosten en geef een aanbeveling.", "repair-deadline", 4),
    ("Σύγκρινε τις τιμές και πρότεινε μία επιλογή.", "repair-expired", 4),
    ("قارن الأسعار واقترح الخيار الأفضل.", "invalid", 4),
    ("Compara las tarifas y recomienda una opción.", "omit", 4),
])
def test_comparison_cites_captured_passages_in_the_answer(
        tmp_path, monkeypatch, record_property, prompt, action, expected_calls):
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
            if step == 4:
                assert tools == {"present_research_answer"}
                if action in {"repair-deadline", "repair-expired"}:
                    assert kwargs["timeout"] == 30
                if action == "repair-deadline":
                    time.sleep(8)
                correction = kwargs["messages"][-1]["content"][0]["text"]
                assert refs["south"]["evidence_ref"] in correction and quotes["south"] in correction
                assert quotes["south"] not in kwargs["system"]
            else:
                assert step == 3
                if action in {"repair-deadline", "repair-expired"}:
                    from nullion.research_budget import current_budget

                    budget = current_budget()
                    budget.finish_research("retained_inspection_limit")
                    budget.writing_started -= 50.4 if action == "repair-deadline" else 60.
            if action == "omit" and step == 4:
                return call("present_research_answer", {"answer": unsupported, "outcome_updates": []})
            invalid = action in {"invalid", "omit"} or action.startswith("repair") and step == 3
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
    partial = action in {"invalid", "omit"}
    assert (quotes["north"] if partial else answer) in reply, reply
    assert "citeE" not in reply
    assert unsupported not in reply
    assert len(reads) == 1 and len(calls) == expected_calls
    if action == "repair-deadline":
        assert 8 <= elapsed < 12, elapsed
    else:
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

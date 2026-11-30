"""Opt-in real-model Web UI fallback acceptance using an explicit controlled source."""
import json
import os
import time
from pathlib import Path

import pytest
from tests.e2e.test_live_stage_web_matrix import live_web, _submit, _turns

pytestmark = pytest.mark.skipif(
    os.environ.get('NULLION_LIVE_STAGE_E2E') != '1'
    or not os.environ.get('NULLION_LIVE_FALLBACK_SOURCE_URL')
    or not os.environ.get('NULLION_LIVE_FALLBACK_EXPECTED_TEXT'),
    reason='Explicit authorized stage fallback fixture required')


@pytest.mark.parametrize('prompt,followup', [
    ('Compara los candidatos de esta página. Primero intenta extraer el registro de #empty; '
     'si no contiene datos, lee #observations y continúa con la evidencia disponible. '
     'Distingue lo confirmado de la comparación que no pudiste completar. No realices compras.',
     'Conserva lo confirmado y explica qué sigue sin comprobarse, sin repetir las consultas.'),
    ('このページの候補を比較してください。最初に #empty の詳細レコードを取得し、データがなければ '
     '#observations の本文を読んで続けてください。確認した内容と未完了の比較を区別してください。購入しないでください。',
     '情報源を再取得せず、確認済みの内容と残っている不確実性を説明してください。'),
], ids=['spanish', 'japanese'])
def test_live_fallback_keeps_confirmed_findings_and_current_uncertainty(live_web, prompt, followup):
    from playwright.sync_api import expect
    page, frames, errors, database, conversation, base = live_web
    url = os.environ['NULLION_LIVE_FALLBACK_SOURCE_URL']
    expected = os.environ['NULLION_LIVE_FALLBACK_EXPECTED_TEXT']
    response, turn, elapsed = _submit(live_web, prompt + ' ' + url, timeout=300)
    results = turn['tool_results']
    failed = [r for r in results if r['tool_name'] == 'browser_extract_detail' and r['status'] == 'failed']
    empty = [r for r in results if r['tool_name']=='browser_extract_text' and r['status']=='completed'
        and r.get('output',{}).get('selector')=='#empty' and r['output'].get('length')==0]
    reads = [r for r in results if r['tool_name'] in {'browser_extract_text', 'browser_extract_items'}
        and r['status'] == 'completed']
    # Native batched reads expose the same unsuccessful detail and subsequent
    # text evidence as their individual-tool equivalents.
    batches = [r for r in results if r['tool_name'] == 'browser_read_pages']
    failed.extend(r for r in batches if any(
        receipt.get('read_kind') == 'detail' and receipt.get('status') == 'failed'
        and receipt.get('requested_url') == url.split('#', 1)[0] + '#empty'
        and receipt.get('page_url') == receipt['requested_url']
        and receipt.get('failure_reason') == 'expected_detail_heading_missing'
        for receipt in r.get('output', {}).get('pages', [])))
    failed.extend(r for r in batches if any(
        detail.get('selector') == '#empty' and detail.get('ok') is False
        for detail in r.get('output', {}).get('details', [])))
    reads.extend(r for r in batches if any(
        isinstance(document.get('text'), str) and document['text']
        for document in r.get('output', {}).get('documents', [])))
    # A native snapshot can already contain the requested region and its
    # visible facts. Requiring a second extraction would discard that read.
    for receipt in results:
        output = receipt.get('output') or {}
        snapshot = output.get('snapshot') or {}
        if (receipt['tool_name'] == 'browser_snapshot' and receipt['status'] == 'completed'
                and output.get('page_url') == url.split('#', 1)[0]
                and any(region.get('selector') == '#observations' for region in snapshot.get('regions', ()))
                and all(value in snapshot.get('page_text_excerpt', '')
                        for value in (expected, '100', '9.00', '0.09', 'Sample B'))):
            reads.append(receipt)
    empty.extend(r for r in batches if any(
        document.get('selector') == '#empty' and document.get('text') == ''
        and document.get('text_length') == 0
        for document in r.get('output', {}).get('documents', [])))
    assert (failed or empty) and reads, turn
    assert any(results.index(attempt) <= results.index(read)
               for attempt in failed + empty for read in reads), turn
    assert expected in json.dumps([r['output'] for r in reads], ensure_ascii=False)
    assert expected in response['text']
    assert "The browser operation failed. The requested result wasn't confirmed." not in response['text']
    page.reload(wait_until='domcontentloaded')
    expect(page.locator('#messages')).to_contain_text(expected, timeout=10000)
    continued, continued_turn, continued_elapsed = _submit(live_web, followup, timeout=240)
    # Plain-text turns defer their secondary audit checkpoint and do not
    # manufacture an action-fulfillment flag. Require their actual saved
    # lineage and observations instead of treating an absent flag as failure.
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        saved = next((row for row in _turns(database, conversation)
                      if row.get('turn_id') == continued_turn.get('turn_id')), None)
        if saved:
            continued_turn = saved
            break
        page.wait_for_timeout(250)
    assert saved and continued_turn.get('conversation_id') == conversation, continued_turn
    assert continued_turn.get('turn_id') != turn['turn_id'], continued_turn
    # Completed task frames may start a new branch in the same conversation.
    # A present parent must still be the exact source turn; retained facts and
    # the no-new-read assertions below verify continuity in either case.
    assert continued_turn.get('parent_turn_id') in (None, turn['turn_id']), continued_turn
    assert expected in continued['text']
    assert all(value in continued['text'] for value in ('100', '9', '0.09', 'Sample B')), continued
    assert "The browser operation failed. The requested result wasn't confirmed." not in continued['text']
    assert not any((r['tool_name'].startswith('browser_') or r['tool_name'] in {'web_search','web_fetch'})
                   and not r.get('invocation_id','').startswith('continuation:')
                   for r in continued_turn.get('tool_results',[])), continued_turn
    assert continued_turn.get('response_fulfilled') is not False,continued_turn
    assert not errors, errors
    evidence = Path(os.environ['NULLION_LIVE_EVIDENCE_DIR'])
    evidence.mkdir(parents=True, exist_ok=True)
    (evidence / ('fallback-' + str(len(prompt)) + '.json')).write_text(json.dumps({
        'conversation_id': conversation, 'response': response, 'turn': turn, 'elapsed_ms': elapsed,
        'followup_response': continued, 'followup_turn': continued_turn,
        'followup_elapsed_ms': continued_elapsed}, ensure_ascii=False, indent=2))

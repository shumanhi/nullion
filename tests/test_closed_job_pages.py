"""What a scheduled run sees of the pages it opened in a step that can open nothing more."""
import pytest

from nullion.request_outcomes import _evidence
from nullion.retained_work_context import CLOSED_JOB_PAGE_CHARS, closed_job_pages
from nullion.tools import ToolResult

FACT = '第3工場の生産数は47台'


def pages_text(results, request=''):
    return closed_job_pages(results, _done, request)[0]['content'][0]['text']


def _read(identity='read-1', size=9000, urls=('https://one.example/a', 'https://two.example/b')):
    body = '段落。' * (size // 3)
    documents = [{'url': url, 'document_title': url, 'text': body + FACT + '。' + body,
                  'links': [{'url': url + '/next', 'text': '次のページを読む'}]} for url in urls]
    return ToolResult(identity, 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': documents, 'pages': [
            {'status': 'completed', 'requested_url': url, 'page_url': url, 'read_kind': 'text'} for url in urls]})


def _done(result):
    return result.status == 'completed'


def test_a_long_or_secret_link_is_left_out_and_never_cut():
    row = _read(urls=('https://one.example/a',))
    good, long = 'https://one.example/next', 'https://one.example/' + 'x' * 400
    secret = 'https://one.example/f?api_key=sk-ant-api03-' + 'A1b2C3d4' * 10
    row.output['documents'][0]['links'] = [{'url': url, 'text': f'リンク番号 {n}'} for n, url in enumerate((good, long, secret))]
    text = pages_text([row])
    assert good + ' リンク番号 0' in text and 'xxxx' not in text and 'リンク番号 1' not in text and 'リンク番号 2' not in text


def test_a_value_of_a_wide_table_is_shown_and_proven_with_its_column():
    lines = ['|'.join([name, *(str(n * 10 + k) if k % 3 else '-' for k in range(13))]) for n, name in enumerate(('駅A', '駅B', '駅C'), 1)]
    row = _read(urls=('https://one.example/a',))
    row.output['documents'][0]['text'] = '時刻表\n' + '\n'.join(lines)
    text = pages_text([row])
    assert '[1] 駅B|[3] 21|' in text

    def prove(quote):
        return _evidence([{'invocation_id': 'read-1', 'json_pointer': '/documents/0/text',
                           'text_match': 'unique_substring', 'quote': quote}], 'verified', [row])

    assert prove('[1] 駅B|[3] 21')[0]['value'] == lines[1]
    with pytest.raises(ValueError):
        prove('[1] 駅B|[4] 21')  # The value stands in another column.


def test_many_long_pages_stay_within_the_room_of_a_job():
    rows = [_read(f'read-{n}', 90_000, (f'https://site{n}.example/a',)) for n in range(6)]
    text = pages_text(rows)
    assert len(text) < CLOSED_JOB_PAGE_CHARS * 1.1 and 'cut here' in text


def test_links_behind_a_long_menu_are_shown_and_a_shortage_is_named():
    def page(number, count):
        row = _read(f'read-{number}', 300, (f'https://site{number}.example/a',))
        row.output['documents'][0]['links'] = [{'url': f'https://site{number}.example/{n}', 'text': f'項目番号{n}'} for n in range(count)]
        return row

    alone = pages_text([page(1, 170)])
    assert 'https://site1.example/169 項目番号169' in alone and 'did not fit' not in alone
    rows = [page(n, 300) for n in range(20)]
    many = pages_text(rows)
    # Texts and links share one room. Only the lines around them come on top.
    assert 'more links did not fit)' in many and len(many) < CLOSED_JOB_PAGE_CHARS + 20 * 400


def test_an_item_of_an_older_page_is_there_with_its_proof():
    old, new = _read(urls=('https://one.example/a',)), _read('read-2', urls=('https://two.example/b',))
    for result in (old, new):
        result.output['documents'][0]['truncated'] = False
    new.output['documents'][0]['text'] = 'Menü\n' * 900
    import re

    message, enough = closed_job_pages([old, new], _done, 'Termine')
    ref = re.search(r'evidence_ref (E[0-9a-f]{16}), invocation_id read-1', message['content'][0]['text'])[1]
    proof, = _evidence([{'evidence_ref': ref, 'quote': FACT}], 'verified', [old, new])
    assert proof['value'] == FACT and enough


def test_a_cut_text_gets_no_proof_id_and_keeps_its_excerpts():
    cut = _read(size=300_000, urls=('https://one.example/a',))
    cut.output['documents'][0]['truncated'] = False
    message, enough = closed_job_pages([cut], _done, '')
    assert 'proof: evidence_ref' not in message['content'][0]['text'] and not enough


def test_no_pages_no_message():
    assert closed_job_pages([ToolResult('m', 'memory_search', 'completed', {'note': 'x'})], _done, '') == (None, False)

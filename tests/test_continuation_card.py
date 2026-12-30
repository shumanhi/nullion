"""Doctor asks about a job at its limit only if the job's own message did not arrive. A delivered one says what is open."""
from types import SimpleNamespace

import pytest

from nullion.cron_delivery import CronRunDeliveryCallbacks, run_cron_delivery_workflow

OPEN = ('Kalender: Erinnerungen vergleichen', '残りのメール')


@pytest.mark.parametrize('delivery,expected', [('sent', []), ('empty', ['nothing_written']), ('fails', ['not_delivered']), ('only_a_notice', ['not_delivered']), ('job_changed', []),
                                               ('cancelled', [])])
def test_the_card_follows_the_real_delivery(delivery, expected):
    job = SimpleNamespace(id='job', name='Bericht', task='Prüfe alles.', schedule='0 9 * * *', delivery_channel='telegram',
                          delivery_target='2222', last_run=None, artifact_delivery_options=None, workspace_id='workspace_admin',
                          enabled=True)
    offered, order, texts, closed = [], [], [], []
    card = SimpleNamespace(save=lambda state: offered.append(state) or 'card-1', was_shown=lambda key: False,
                           mark_shown=lambda key: order.append('shown'), withdraw=lambda: closed.append(True), open_parts=OPEN)
    other = SimpleNamespace(**{**vars(job), 'task': 'Etwas anderes.'})

    def run(job, conversation_id):
        return {'text': '' if delivery == 'empty' else 'Zwei Rechnungen gefunden.', 'tool_results': [], 'artifacts': [], 'response_fulfilled': True,
                **({'cron_failure_notice': True, 'cron_report_failed': True} if delivery == 'only_a_notice' else {}),
                **({'cron_run_cancelled': True} if delivery == 'cancelled' else {}),
                '_offer_continuation': card}

    def send(*args, **kwargs):
        order.append('message')
        texts.append(args[3])
        return delivery in {'sent', 'only_a_notice'}

    result = run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: 'telegram', delivery_target=lambda job, channel: '2222', run_agent_turn=run,
        record_event=lambda *a, **kw: None, block_reason=lambda *a: None, save_web_delivery=lambda *a: None,
        send_platform_delivery=send, load_current_job=(lambda _: other) if delivery == 'job_changed' else None,
        notify_approval_required=lambda *a: order.append('card') or True))
    assert delivery != 'empty' or order == ['card', 'shown'] and result['approval_id'] == 'card-1'
    assert offered == expected and '_offer_continuation' not in result
    assert order.count('card') == order.count('shown') == len(expected) and (not expected or order[-2:] == ['card', 'shown'])
    assert bool(closed) is (delivery == 'sent')
    if delivery == 'sent':
        # The end names both open parts. The message itself stays as it was.
        assert texts[0].count(OPEN[0]) == texts[0].count(OPEN[1]) == 1 and 'Zwei Rechnungen gefunden.' in texts[0]


def test_the_line_stands_below_the_answer_and_above_tokens_and_files():
    from nullion.cron_delivery import _with_unchecked_parts

    path = '/tmp/bericht.html'
    state = {'job': SimpleNamespace(id='job', task='Prüfe alles.', artifact_delivery_options=None),
             'offer_continuation': SimpleNamespace(open_parts=OPEN[:1]), 'result': {'_turn_performance_footer': '12 s · 900 tokens'}}
    text = f'Zwei Rechnungen.\n\nSome checks remain incomplete.\n\n12 s · 900 tokens\n\nMEDIA:{path}'
    lines = [line for line in _with_unchecked_parts(state, text).split('\n') if line]
    assert [lines[0], *lines[-2:]] == ['Zwei Rechnungen.', '12 s · 900 tokens', f'MEDIA:{path}'] and OPEN[0] in lines[2] and len(lines) == 5
    # The caption of a partial file keeps its first sentence, and the list replaces the second.
    caption = _with_unchecked_parts(state, 'Partial report attached. Some required checks remain incomplete.\n\nEins.')
    assert caption.startswith('Partial report attached.') and 'remain incomplete' not in caption and 'Eins.' in caption and OPEN[0] in caption
    # A run without named goals says it once, in general words.
    unnamed = {**state, 'offer_continuation': SimpleNamespace(open_parts=())}
    assert _with_unchecked_parts(unnamed, text) == text and _with_unchecked_parts(unnamed, 'Eins.').count('remain incomplete') == 1
    # No limit reached: only the general sentence gives way to the names. A report that already says it stays as it is.
    ended = {**state, 'offer_continuation': None, 'result': {**state['result'], 'response_fulfilled': False, 'response_presentation': {
        'request_outcomes': {'outcomes': [{'description': OPEN[0], 'required': True, 'status': 'pending'}]}}}}
    assert _with_unchecked_parts(ended, text) == _with_unchecked_parts(state, text)
    assert _with_unchecked_parts(ended, 'Eins. Zwei fehlt.') == 'Eins. Zwei fehlt.'
    # No limit reached, or a failure notice: the text stays as it is.
    for other in ({**state, 'offer_continuation': None},
                  {**state, 'result': {'cron_failure_notice': True}}):
        assert _with_unchecked_parts(other, text) == text


@pytest.mark.parametrize('text', ['Bericht: 21 Besucher.', 'レポートです。\n\nMEDIA:/w/report.html'])
def test_a_report_never_says_that_its_own_content_was_not_checked(text):
    """An open goal says that nothing was proven, and the report can still hold the answer. An alert keeps its words."""
    from nullion.cron_delivery import _open_parts_note, _with_unchecked_parts
    job = SimpleNamespace(id='job', name='Bericht', task='Prüfe alles.', workspace_id='workspace_admin')
    message = _with_unchecked_parts({'job': job, 'result': {}, 'offer_continuation': SimpleNamespace(open_parts=OPEN)}, text)
    assert 'Couldn’t confirm' in message and 'Couldn’t check' not in message and all(part in message for part in OPEN)
    assert ('MEDIA:/w/report.html' in message) is ('MEDIA:' in text)
    assert 'Couldn’t check' in _open_parts_note(OPEN)

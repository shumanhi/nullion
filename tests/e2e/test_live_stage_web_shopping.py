"""Real shopping/profile replay; no login, purchase or profile modification."""
import json,os,re
from pathlib import Path
from urllib.parse import urlsplit
import pytest
from tests.e2e.test_live_stage_web_matrix import live_web,_submit,_submit_with_durable_tool_turn
pytestmark=pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E')!='1',reason='Opt-in stage Web')


def test_live_web_amazon_powder_comparison_uses_profile_marketplace(live_web):
 page,frames,errors,database,conversation,base=live_web
 out=Path(os.environ['NULLION_LIVE_EVIDENCE_DIR'])/'amazon_profile_comparison';out.mkdir(parents=True,exist_ok=True)
 proof={'conversation_id':conversation,'status':'running'}
 try:
  response,turn,elapsed=_submit(live_web,
   'Find me the cheapest psyllium husk powder on Amazon. Use my saved city/country to select the marketplace. '
   'Compare the displayed one-time price and price per ounce for up to three powder products, with direct product links. '
   'Use prices before unconfirmed shipping or account discounts. Do not sign in, buy, change account settings, submit my address, '
   'or create files. If Amazon blocks access, report the verified blocker without inventing live prices.',timeout=720)
  results=turn.get('tool_results',[]);reply=response['text']
  proof.update(elapsed_ms=elapsed,reply=reply,turn=turn)
  asins={value.upper() for value in re.findall(r'amazon\.com/(?:[^\s<>]*?/)?(?:dp|gp/product)/([A-Z0-9]{10})',reply,re.I)}
  reports=[r['output'] for r in results if r.get('tool_name')=='browser_run_task' and r.get('status')=='completed']
  blocks=[r for r in reports if r.get('goal_status')=='blocked' and r.get('blocker') and r.get('execution_audit',{}).get('complete') is True
          and any((urlsplit(u).hostname or '').lower()=='amazon.com' or (urlsplit(u).hostname or '').lower().endswith('.amazon.com') for u in r.get('execution_audit',{}).get('visited_urls',[]))]
  if asins and '$' in reply:
   evidence=json.dumps([r.get('output') for r in results if r.get('status')=='completed'],ensure_ascii=False).upper()
   assert asins.issubset(set(re.findall(r'[A-Z0-9]{10}',evidence))),('Product identities not in captured evidence',asins)
   def completed_read(row):
    if row.get('status')!='completed':return False
    if row.get('tool_name') in {'browser_extract_detail','browser_extract_items','browser_extract_text','browser_run_task'}:return True
    native=row.get('response_requirements',{}).get('_native_completed_reads',{})
    return (row.get('tool_name')=='browser_read_pages' and native.get('read_only') is True
        and native.get('parent_tool')==row['tool_name'] and native.get('invocation_id')==row.get('invocation_id')
        and bool(set(native.get('tool_names',[])) & {'browser_extract_detail','browser_extract_items','browser_extract_text'}))
   assert any(completed_read(r) for r in results),results
   proof['outcome_kind']='displayed_product_comparison'
  else:
   assert blocks,('No displayed comparison or verified Amazon access blocker',reply,results)
   assert len(reply)>100
   proof['outcome_kind']='verified_external_blocker'
  assert not response['artifacts'] and not errors
  proof.update(status='passed',elapsed_ms=elapsed,reply=reply,turn=turn)
 except BaseException as error:
  proof.update(status='failed',error=str(error));raise
 finally:
  try:page.screenshot(path=str(out/'web.png'),full_page=False,timeout=10000)
  except Exception as error:proof['screenshot_error']=str(error)
  (out/'result.json').write_text(json.dumps(proof,ensure_ascii=False,indent=2))


def test_live_named_cart_checks_agent_browser_when_no_connector(live_web):
    from nullion.search_coverage import observed_source_urls

    def cart_url(url):
        parsed = urlsplit(url)
        host = (parsed.hostname or '').lower()
        return (host == 'amazon.com' or host.endswith('.amazon.com')) and parsed.path.startswith(
            ('/cart', '/gp/cart/', '/gp/aw/c'))

    _, _, errors, _, conversation, _ = live_web
    reply, turn, elapsed = _submit_with_durable_tool_turn(live_web, 'Whats in my amazon cart?', timeout=180)
    reads, blockers = [], []
    captured_text = []
    for result in turn.get('tool_results') or ():
        name = result.get('tool_name', '')
        output = result.get('output')
        if (not name.startswith('browser_') or result.get('status') != 'completed'
                or not isinstance(output, dict)):
            continue
        audit = output.get('execution_audit') or {}
        if (output.get('goal_status') == 'blocked' and output.get('blocker') and audit.get('complete') is True
                and any(cart_url(url) for url in audit.get('visited_urls') or () if isinstance(url, str))):
            blockers.append(name)
        elif any(cart_url(url) for url in observed_source_urls(output, tool_name=name)):
            reads.append(name)
            for document in [*(output.get('documents') or ()), output.get('retained_result_page'), output]:
                if not isinstance(document, dict):
                    continue
                url = document.get('url') or document.get('source_url') or document.get('page_url') or ''
                if cart_url(url) and isinstance(document.get('text'), str):
                    captured_text.append(document['text'])
            for observation in output.get('observations') or ():
                if isinstance(observation, dict) and isinstance(observation.get('quote'), str):
                    captured_text.append(observation['quote'])
    answer = reply.get('text') or ''
    assert (reads or blockers) and answer and not errors, 'No completed cart observation or verified cart blocker'
    captured = '\n'.join(captured_text)
    auth = r'sign[ -]?(?:in|out)|log[ -]?(?:in|out)|signed[ -]out|guest'
    empty = r'cart (?:is (?:currently )?)?empty|empty (?:amazon |guest )?cart|0 items'
    verified_sign_in = re.search(r'hello, sign in|sign in to (?:your account|see your cart)', captured, re.IGNORECASE)
    if blockers or verified_sign_in:
        assert re.search(auth + r'|blocked|access denied|captcha', answer, re.IGNORECASE)
        outcome = 'verified_browser_blocker'
    elif re.search(empty, answer, re.IGNORECASE):
        assert re.search(empty, captured, re.IGNORECASE), 'Empty cart claim lacks a native cart observation'
        outcome = 'observed_empty_cart'
    else:
        # Visible item text should overlap the capture without exporting private item details.
        visible_words = ' '.join(re.findall(r'\w+', answer.casefold()))
        generic = {'your amazon cart', 'amazon shopping cart', 'your shopping cart'}
        assert any(phrase in visible_words for phrase in (
            ' '.join(re.findall(r'\w+', line.casefold())) for line in captured.splitlines()
        ) if len(phrase.split()) >= 3 and phrase not in generic), 'No captured cart detail appears in the visible reply'
        outcome = 'observed_cart_contents'
    assert not re.search(r"isn[’']t connected here|not connected here", answer, re.IGNORECASE)
    evidence = Path(os.environ['NULLION_LIVE_EVIDENCE_DIR']) / 'named-cart-browser.json'
    evidence.write_text(json.dumps({'conversation_id': conversation, 'elapsed_ms': elapsed,
        'cart_read_tools': reads, 'cart_blocker_tools': blockers, 'outcome_kind': outcome}, indent=2))


def test_live_amazon_followup_keeps_products_and_returns_direct_links(live_web):
    _, parent, _ = _submit_with_durable_tool_turn(
        live_web, 'Can u find top selling cologne for men on amazon?', timeout=300)
    response, followup, _ = _submit_with_durable_tool_turn(
        live_web, 'Grt me their product links', timeout=300)
    assert followup.get('parent_turn_id') == parent['turn_id']
    product = re.compile(r'amazon\.com/(?:[^\s<>]*?/)?(?:dp|gp/product)/([A-Z0-9]{10})', re.I)
    ids = set(product.findall(response['text']))
    evidence = json.dumps([row['output'] for turn in (parent, followup)
                           for row in turn.get('tool_results', []) if row.get('status') == 'completed' and 'output' in row])
    assert len(ids) >= 4 and ids <= set(product.findall(evidence)), response['text']

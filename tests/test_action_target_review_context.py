"""Compaction keeps the selected target, not an arbitrary list prefix."""
from types import SimpleNamespace

import pytest

from nullion.plugins.browser_plugin.browser_tools import BrowserTools
from nullion.tools import ToolInvocation, ToolResult


def adapter():
    return BrowserTools(backend=SimpleNamespace(BACKEND_NAME='playwright'),pool=None,policy=None)


def snapshot():
    rows=[{'element_id':f'n-{i}','role':'link','text':f'Navigation {i}'} for i in range(1,400)]
    rows.append({'element_id':'n-400','role':'link','tag':'a','text':'送信について',
        'href':'https://source.example/feedback','form_action':'','native_type':'','visible':True})
    return ToolResult('snapshot','browser_snapshot','completed',{'session_id':'one',
        'snapshot':{'url':'https://source.example/','elements':rows}})


@pytest.mark.parametrize('kind',['changed_page','foreign_session','unknown_id','duplicate_id'])
def test_target_projection_never_substitutes_stale_foreign_or_ambiguous_controls(kind):
    tools=adapter();row=snapshot();rows=[row];ident='n-400'
    if kind=='changed_page':rows.append(ToolResult('nav','browser_navigate','completed',{'session_id':'one'}))
    if kind=='foreign_session':row.output['session_id']='other'
    if kind=='unknown_id':ident='not-observed'
    if kind=='duplicate_id':row.output['snapshot']['elements'].append(dict(row.output['snapshot']['elements'][-1]))
    context=tools.action_review_context(ToolInvocation('click','browser_click_id','web:one',{'element_id':ident},
        flow_context={'browser_session_id':'one'}),rows)
    assert context['status']!='observed' and not context.get('target')

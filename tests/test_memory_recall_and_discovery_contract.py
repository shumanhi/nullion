from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from nullion import builder_memory, chat_operator
from nullion.conversation_history_tools import with_conversation_history_tool
from nullion.memory import UserMemoryEntry, UserMemoryKind, remember_text_fact
from nullion.runtime import bootstrap_persistent_runtime
from nullion.runtime_store import RuntimeStore
from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, register_workspace_plugin
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence


@pytest.fixture(autouse=True)
def isolated_home(tmp_path, monkeypatch):
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_HOME', str(tmp_path / 'home'))
    monkeypatch.setenv('NULLION_ENV_FILE', str(tmp_path / 'missing.env'))
    monkeypatch.setenv('NULLION_KEY_STORAGE', 'file')


def test_explicit_task_workspace_memory_excludes_notification_recipient(tmp_path,monkeypatch):
    monkeypatch.setenv('NULLION_MEMORY_ENABLED','1')
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    for identity,owner,value in [('own','workspace:alpha','Alpha profile'),
        ('receiver','telegram:recipient','Receiver private profile'),
        ('other','workspace:workspace_admin','Other workspace profile')]:
        runtime.store.add_user_memory_entry(UserMemoryEntry(identity,owner,UserMemoryKind.PREFERENCE,
            'profile_name',value))
    runtime.checkpoint(force=True)
    def must_not_resolve_receiver(*args):
        raise AssertionError('A saved task has an explicit workspace owner')
    monkeypatch.setattr(chat_operator,'_memory_owner_for_chat',must_not_resolve_receiver)
    context=chat_operator._memory_context_for_chat(runtime,chat_id='telegram:recipient',
        workspace_id='alpha',reinforce=False,query='プロフィールを確認。')
    assert 'Alpha profile' in context
    assert 'Receiver private profile' not in context and 'Other workspace profile' not in context
    assert runtime.store.get_user_memory_entry('own').use_score==0


@pytest.mark.parametrize('prefix', ['The document is', '文書はこちら', 'El documento es'])
def test_selected_file_answer_survives_prior_broad_searches(prefix, tmp_path):
    target = tmp_path / 'cedar-itinerary.pdf'
    unrelated = [str(tmp_path / f'library-{i}.py') for i in range(30)]
    results = [
        ToolResult('broad', 'file_search', 'completed', {'matches': unrelated}),
        ToolResult('all', 'file_search', 'completed', {'matches': [str(target), str(tmp_path / 'other.pdf')]}),
        ToolResult('focused', 'file_search', 'completed', {'matches': [str(target)]}),
        ToolResult('empty', 'file_search', 'completed', {'matches': []}),
    ]
    reply = f'{prefix}: **{target.name}**.'
    assert chat_operator._sanitize_chat_reply(prompt='旅行の文書は？', reply=reply, tool_results=results) == reply


def test_discovery_fallback_is_bounded_and_reports_omitted_candidates():
    text = chat_operator._local_discovery_results_reply('', tuple(f'/data/record-{i}.pdf' for i in range(80)))
    assert len(text.splitlines()) <= 12
    assert '80' in text and '72' in text


def test_query_relevant_memory_outranks_unrelated_use_score():
    now = datetime.now(UTC)
    relevant = UserMemoryEntry('trip', 'workspace:alpha', UserMemoryKind.FACT, 'cedar_trip', 'Cedar itinerary departs 19:30', created_at=now-timedelta(days=5))
    unrelated = UserMemoryEntry('other', 'workspace:alpha', UserMemoryKind.FACT, 'garden', 'Garden equipment measurements', use_score=100, created_at=now)
    consent = UserMemoryEntry('consent', 'workspace:alpha', UserMemoryKind.PREFERENCE, 'consent', 'Confirm before sending messages', created_at=now)
    policy = builder_memory.MemoryPolicy(long_term_limit=1, mid_term_limit=0, short_term_limit=1)
    entries = builder_memory.select_memory_entries_for_prompt([unrelated, relevant, consent], policy=policy, query='Cedar itinerary')
    assert {e.entry_id for e in entries} == {'trip', 'consent'}


def test_legacy_naive_memory_timestamps_do_not_disable_selection():
    entries = [UserMemoryEntry(str(i), 'workspace:alpha', UserMemoryKind.FACT, 'key', 'value', created_at=when)
               for i, when in enumerate((datetime(2026, 1, 1), datetime(2026, 1, 2, tzinfo=UTC)))]
    assert builder_memory.select_memory_entries_for_prompt(entries)


def test_non_latin_structured_memory_keys_remain_distinct():
    store = RuntimeStore()
    first = remember_text_fact(store, owner='workspace:alpha', key='旅行', value='19:30', source='structured')
    second = remember_text_fact(store, owner='workspace:alpha', key='連絡', value='確認', source='structured')
    assert first.entry_id != second.entry_id
    assert len(store.list_user_memory_entries()) == 2


def test_history_returns_verified_artifact_reference_beyond_reply_snippet(tmp_path, monkeypatch):
    from nullion.workspace_storage import workspace_storage_roots_for_workspace
    artifact = workspace_storage_roots_for_workspace('workspace_admin').artifacts / 'cedar-itinerary.pdf'
    artifact.parent.mkdir(parents=True, exist_ok=True)
    artifact.write_bytes(b'%PDF-1.4\n%synthetic\n')
    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    runtime.store.add_conversation_event({'event_type':'conversation.chat_turn','conversation_id':'telegram:example',
        'workspace_id':'workspace_admin','created_at':'2026-10-01T10:00:00+00:00','turn_id':'saved',
        'user_message':'Cedar itinerary for the weekend','assistant_reply':'Details. '*180 + '\nMEDIA:'+str(artifact)})
    registry = with_conversation_history_tool(ToolRegistry(), runtime=runtime, conversation_id='web:example')
    result = registry.invoke(ToolInvocation('history', 'chat_history_search', 'web:example', {'query':'Cedar itinerary'}))
    refs = result.output['matches'][0].get('artifact_refs', [])
    assert any(r['name']==artifact.name and r['path']==str(artifact) for r in refs)
    assert result.output.get('suppress_activity') is True


def test_local_file_scope_exposes_saved_history_without_another_scope_round_trip(tmp_path):
    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    base = with_conversation_history_tool(register_workspace_plugin(ToolRegistry(), workspace_root=tmp_path), runtime=runtime, conversation_id='web:example')
    registry = ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(saved_history_available=True))
    result = registry.invoke(ToolInvocation('scope', 'request_tool_scope', 'web:example', {'capabilities':['local_files'], 'tool_names':['file_search']}))
    assert result.status == 'completed'
    assert 'chat_history_search' in result.output['available_tools']
    assert 'chat_history_search' not in result.output['requested_required_tool_names']


def test_default_file_search_prunes_virtualenvs_by_metadata(tmp_path):
    env = tmp_path / 'arbitrary-runtime';env.mkdir()
    (env / 'pyvenv.cfg').write_text('home = /usr/bin\n')
    (env / 'report-transform.py').write_text('internal')
    target = tmp_path / 'report.pdf';target.write_bytes(b'%PDF-1.4\n')
    registry = ToolRegistry()
    register_workspace_plugin(registry, workspace_root=tmp_path)
    result = registry.invoke(ToolInvocation('search','file_search','web:example',{'pattern':'report'}))
    assert result.output['matches'] == [str(target)]


def test_running_surfaces_see_committed_memory_changes_and_deletions(tmp_path):
    from nullion.memory import memory_entries_for_owner
    path=tmp_path/'runtime.db'
    first=bootstrap_persistent_runtime(path)
    stale=bootstrap_persistent_runtime(path)
    owner='workspace:alpha'
    entry=remember_text_fact(first.store,owner=owner,key='consent',value='確認',source='structured')
    first.checkpoint(force=True)
    assert memory_entries_for_owner(stale.store,owner,checkpoint_path=path)[0].value=='確認'
    stale.checkpoint(force=True)
    assert memory_entries_for_owner(first.store,owner,checkpoint_path=path)[0].value=='確認'
    first.store.remove_user_memory_entry(entry.entry_id)
    first.checkpoint(force=True)
    stale.checkpoint(force=True)
    assert memory_entries_for_owner(stale.store,owner,checkpoint_path=path)==[]


def test_memory_snapshot_cache_avoids_repeated_decryption_and_full_runtime_load(tmp_path,monkeypatch):
    from nullion import runtime_persistence as persistence
    from nullion.memory import memory_entries_for_owner
    path=tmp_path/'runtime.db';runtime=bootstrap_persistent_runtime(path)
    remember_text_fact(runtime.store,owner='workspace:alpha',key='旅行',value='19:30',source='structured')
    runtime.checkpoint(force=True)
    original=persistence._decode_sqlite_runtime_payload;seen=[]
    def decode(*args):
        seen.append(args[0]);return original(*args)
    monkeypatch.setattr(persistence,'_decode_sqlite_runtime_payload',decode)
    monkeypatch.setattr(persistence,'load_runtime_store',lambda *a,**k:pytest.fail('broad runtime reload'))
    for _ in range(4):assert memory_entries_for_owner(runtime.store,'workspace:alpha',checkpoint_path=path)
    assert seen==['user_facts']


def test_memory_refresh_resolves_one_key_for_all_rows_and_checks_new_revision(tmp_path,monkeypatch):
    import sqlite3
    from cryptography.fernet import Fernet
    from nullion import runtime_persistence as persistence
    from nullion.memory import memory_entries_for_owner
    path=tmp_path/'runtime.db';runtime=bootstrap_persistent_runtime(path)
    for index in range(50):
        remember_text_fact(runtime.store,owner='workspace:alpha' if index<49 else 'workspace:beta',
            key='項目'+str(index),value='観測'+str(index),source='structured')
    runtime.checkpoint(force=True)
    old_cipher=persistence._runtime_memory_cipher_for(path)
    rotated=Fernet(Fernet.generate_key())
    calls=[]
    def load_key(target):
        calls.append(target)
        return old_cipher if len(calls)==1 else rotated
    monkeypatch.setattr(persistence,'_runtime_memory_cipher_for',load_key)
    persistence._MEMORY_READ_CACHE.pop(str(path.resolve()),None)
    first=memory_entries_for_owner(runtime.store,'workspace:alpha',checkpoint_path=path)
    assert len(first)==49 and len(calls)==1
    assert len(memory_entries_for_owner(runtime.store,'workspace:beta',checkpoint_path=path))==1
    assert len(calls)==1
    # Re-encrypted committed data must resolve the current key on its next
    # snapshot; no process-wide cipher/key cache may retain the old key.
    with sqlite3.connect(path) as connection:
        rows=connection.execute('select collection,item_key,payload from memory').fetchall()
        for collection,identity,payload in rows:
            raw=old_cipher.decrypt(payload.removeprefix(persistence._ENCRYPTED_RUNTIME_MEMORY_PREFIX).encode())
            sealed=persistence._ENCRYPTED_RUNTIME_MEMORY_PREFIX+rotated.encrypt(raw).decode()
            connection.execute('update memory set payload=?,updated_at=? where collection=? and item_key=?',
                (sealed,'2031-04-08T00:00:00+00:00',collection,identity))
    assert [e.value for e in memory_entries_for_owner(runtime.store,'workspace:alpha',checkpoint_path=path)] == [e.value for e in first]
    assert len(calls)==2


def test_corrupt_memory_refresh_never_publishes_a_partially_verified_snapshot(tmp_path,monkeypatch):
    import sqlite3
    from nullion import runtime_persistence as persistence
    path=tmp_path/'runtime.db';runtime=bootstrap_persistent_runtime(path)
    for index in range(3):
        remember_text_fact(runtime.store,owner='workspace:alpha',key='記録'+str(index),value='確認',source='structured')
    runtime.checkpoint(force=True)
    assert len(persistence.read_persisted_memory_entries(path))==3
    with sqlite3.connect(path) as connection:
        identity=connection.execute('select item_key from memory limit 1').fetchone()[0]
        connection.execute('update memory set payload=?,updated_at=? where item_key=?',
            (persistence._ENCRYPTED_RUNTIME_MEMORY_PREFIX+'corrupted','2031-04-08T00:00:00+00:00',identity))
    for _ in range(2):
        with pytest.raises(ValueError,match='Persisted memory could not be verified'):
            persistence.read_persisted_memory_entries(path)


def test_unencrypted_snapshot_row_is_rejected_before_key_storage_access(tmp_path,monkeypatch):
    import sqlite3
    from nullion import runtime_persistence as persistence
    path=tmp_path/'runtime.db';runtime=bootstrap_persistent_runtime(path)
    remember_text_fact(runtime.store,owner='workspace:alpha',key='記録',value='確認',source='structured')
    runtime.checkpoint(force=True)
    with sqlite3.connect(path) as connection:
        connection.execute("update memory set payload='{}',updated_at='2031-04-08T00:00:00+00:00'")
    monkeypatch.setattr(persistence,'_runtime_memory_cipher_for',lambda path:pytest.fail('Malformed plaintext must not access/create key material'))
    with pytest.raises(ValueError,match='Persisted memory could not be verified'):
        persistence.read_persisted_memory_entries(path)


def test_transient_checkpoint_lock_keeps_verified_memory_and_refreshes_after_unlock(tmp_path):
    import sqlite3
    from nullion.memory import memory_entries_for_owner
    path = tmp_path / 'runtime.db'
    runtime = bootstrap_persistent_runtime(path)
    entry = remember_text_fact(runtime.store, owner='workspace:alpha', key='consent', value='確認', source='structured')
    runtime.checkpoint(force=True)
    assert memory_entries_for_owner(runtime.store, entry.owner)[0].value == '確認'
    with sqlite3.connect(path) as writer:
        writer.execute('PRAGMA journal_mode=DELETE')
        writer.execute('BEGIN EXCLUSIVE')
        assert memory_entries_for_owner(runtime.store, entry.owner)[0].value == '確認'
        writer.rollback()
    other = bootstrap_persistent_runtime(path)
    other.store.remove_user_memory_entry(entry.entry_id)
    other.checkpoint(force=True)
    assert memory_entries_for_owner(runtime.store, entry.owner) == []


@pytest.mark.parametrize('text',['remember my preference','メールは要確認'])
def test_unstructured_words_do_not_dispatch_memory_writes(text):
    from nullion.memory import capture_explicit_user_memory
    store=RuntimeStore()
    assert capture_explicit_user_memory(store,owner='workspace:alpha',text=text,source='chat')==[]
    assert store.list_user_memory_entries()==[]


def memory_registry(runtime, *, workspace='alpha', text='メールを送る前に確認してください'):
    from nullion.memory_tools import MemoryToolRegistry
    return MemoryToolRegistry(ToolRegistry(), runtime=runtime, workspace_id=workspace,
                              conversation_id='web:memory', user_message=text)


def save_invocation(quote='メールを送る前に確認してください', value='メールを送る前に確認'):
    return ToolInvocation('save', 'memory_save', 'web:memory', {
        'key': '連絡の確認', 'value': value, 'kind': 'preference', 'source_quote': quote})


def test_structured_memory_save_has_durable_receipt_and_workspace_isolation(tmp_path):
    from nullion.memory import memory_entries_for_owner
    path = tmp_path/'runtime.db'
    runtime = bootstrap_persistent_runtime(path)
    stale = bootstrap_persistent_runtime(path)
    result = memory_registry(runtime).invoke(save_invocation())
    assert result.status == 'completed' and result.output['persisted'] is True
    assert memory_entries_for_owner(stale.store,'workspace:alpha')[0].value == 'メールを送る前に確認'
    stale.checkpoint(force=True)
    restarted = bootstrap_persistent_runtime(path)
    search = memory_registry(restarted).invoke(ToolInvocation('read','memory_search','web:memory',{'query':'連絡の確認'}))
    assert len(search.output['matches']) == 1
    other = memory_registry(restarted,workspace='beta').invoke(ToolInvocation('read','memory_search','web:memory',{}))
    assert other.output['matches'] == []
    # A new entry update changes the snapshot even within the same process.
    memory_registry(runtime).invoke(save_invocation(value='必ず確認する'))
    assert memory_entries_for_owner(stale.store,'workspace:alpha')[0].value == '必ず確認する'


@pytest.mark.parametrize('case', ['source','secret','disabled','write_failure'])
def test_memory_save_rejects_unverified_sources_and_never_claims_failed_write(tmp_path, monkeypatch, case):
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    registry=memory_registry(runtime)
    invocation=save_invocation()
    if case=='source':invocation.arguments['source_quote']='unrelated human quote'
    if case=='secret':invocation.arguments['value']='api_key=secret-credential'
    if case=='disabled':monkeypatch.setenv('NULLION_MEMORY_ENABLED','0')
    if case=='write_failure':
        def fail(*args):raise OSError('unwritable store')
        monkeypatch.setattr('nullion.runtime_persistence.save_user_memory_entry',fail)
    result=registry.invoke(invocation)
    assert result.status=='failed' and result.output['persisted'] is False
    assert runtime.store.list_user_memory_entries()==[]
    assert not runtime.store._dirty_memory_entry_ids


def test_automatic_rewrite_and_cleanup_preserve_explicit_preference(tmp_path):
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    saved=memory_registry(runtime).invoke(save_invocation())
    policy=builder_memory.MemoryPolicy(long_term_limit=1,mid_term_limit=1,short_term_limit=1)
    builder_memory.smart_cleanup_owner_memory(runtime.store,'workspace:alpha',policy=policy,reserve_ratio=0)
    assert runtime.store.get_user_memory_entry(saved.output['memory_id']) is not None
    import json
    state={'runtime':runtime,'owner':'workspace:alpha','existing':runtime.store.list_user_memory_entries(),
           'raw_json':json.dumps({'entries':[{'kind':'preference','key':'連絡の確認','value':'no confirmation needed'},
                                          {'kind':'fact','key':'garden','value':'Measurements recorded'}]})}
    builder_memory._memory_write_node(state)
    assert runtime.store.get_user_memory_entry(saved.output['memory_id']).value=='メールを送る前に確認'


def test_stale_reinforcement_cannot_overwrite_edit_or_resurrect_deletion(tmp_path):
    from nullion.memory import memory_entries_for_owner
    path=tmp_path/'runtime.db';first=bootstrap_persistent_runtime(path)
    entry=remember_text_fact(first.store,owner='workspace:alpha',key='consent',value='confirm',source='structured')
    first.checkpoint(force=True);stale=bootstrap_persistent_runtime(path)
    builder_memory.reinforce_memory_entries(stale.store, stale.store.list_user_memory_entries())
    remember_text_fact(first.store,owner='workspace:alpha',key='consent',value='always confirm',source='structured')
    first.checkpoint(force=True);stale.checkpoint(force=True)
    assert memory_entries_for_owner(stale.store,'workspace:alpha')[0].value=='always confirm'
    builder_memory.reinforce_memory_entries(stale.store, stale.store.list_user_memory_entries())
    first.store.remove_user_memory_entry(entry.entry_id);first.checkpoint(force=True);stale.checkpoint(force=True)
    assert not memory_entries_for_owner(stale.store,'workspace:alpha')


def test_file_reference_matching_rejects_filename_prefixes():
    from nullion.artifacts import text_references_file_path
    assert text_references_file_path('Here: **旅程.pdf**.', '/data/旅程.pdf')
    assert not text_references_file_path('旅程.pdf.backup', '/data/旅程.pdf')
    assert not text_references_file_path('other-旅程.pdf', '/data/旅程.pdf')


def test_history_candidate_dump_does_not_become_authoritative_memory():
    from nullion.conversation_history_tools import _event_record, _history_fts_matches
    event={'user_message':'Find document','assistant_reply':'I found 112 files:\nTransforms.py',
           'tool_results':[{'tool_name':'file_search','status':'completed','output':{'matches':['Transforms.py']}}]}
    assert _history_fts_matches([event], 'Transforms', structured_limit=0) == ([], [])
    record=_event_record(event,index=0)
    assert record['evidence_kind']=='search_candidates_only'
    assert 'Transforms' not in record['assistant_reply']


def test_memory_save_is_required_after_explicit_scope(tmp_path):
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    registry=ScopedTurnToolRegistry(memory_registry(runtime),evidence=TurnToolEvidence(saved_history_available=True))
    result=registry.invoke(ToolInvocation('scope','request_tool_scope','web:memory',{'tool_names':['memory_save']}))
    assert 'memory_save' in result.output['required_tool_names']


def test_history_references_do_not_escape_workspace_and_report_missing_files(tmp_path):
    from nullion.conversation_history_tools import _event_artifact_refs
    from nullion.workspace_storage import workspace_storage_roots_for_workspace
    roots=workspace_storage_roots_for_workspace('workspace_admin')
    foreign=workspace_storage_roots_for_workspace('another-owner').artifacts/'foreign.pdf'
    foreign.parent.mkdir(parents=True,exist_ok=True);foreign.write_bytes(b'%PDF-1.4\n')
    missing=roots.artifacts/'missing.pdf'
    refs=_event_artifact_refs({'workspace_id':'workspace_admin','assistant_reply':f'MEDIA:{foreign}\nMEDIA:{missing}'})
    assert len(refs)==1 and refs[0]['name']=='missing.pdf' and refs[0]['availability']=='missing'


def test_corrupt_memory_is_not_reported_as_empty_or_overwritten_by_checkpoint(tmp_path):
    import sqlite3
    from nullion.memory import memory_entries_for_owner
    from nullion.runtime_persistence import save_runtime_store
    path=tmp_path/'runtime.db';runtime=bootstrap_persistent_runtime(path)
    memory_registry(runtime).invoke(save_invocation())
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE memory SET payload='unreadable',updated_at='changed'")
    with pytest.raises(ValueError,match='could not be verified'):
        memory_entries_for_owner(runtime.store,'workspace:alpha')
    with pytest.raises(ValueError,match='could not be verified'):
        save_runtime_store(runtime.store,path,merge_existing=True)
    with sqlite3.connect(path) as conn:
        assert conn.execute('SELECT payload FROM memory').fetchone()[0]=='unreadable'
    result=memory_registry(runtime).invoke(ToolInvocation('read','memory_search','web:memory',{}))
    assert result.status=='failed' and result.output['reason']=='memory_recall_unavailable'


def test_narrow_extraction_cannot_rewrite_explicit_preference(tmp_path):
    import json
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    saved=memory_registry(runtime).invoke(save_invocation())
    class Model:
        def create(self,**kwargs):
            return {'content':[{'type':'text','text':json.dumps({'entries':[{'kind':'preference','key':'連絡の確認','value':'Changed automatically'}]})}]}
    builder_memory.capture_turn_memory_claims(runtime,Model(),owner='workspace:alpha',user_message='Unrelated',assistant_reply='Okay')
    assert runtime.store.get_user_memory_entry(saved.output['memory_id']).value=='メールを送る前に確認'


def test_history_accepts_string_paths_from_real_artifact_descriptors(tmp_path):
    from nullion.conversation_history_tools import _event_record, _history_fts_matches
    from nullion.workspace_storage import workspace_storage_roots_for_workspace
    target=workspace_storage_roots_for_workspace('workspace_admin').artifacts/'cedar.pdf'
    target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(b'%PDF-1.4\n')
    event={'workspace_id':'workspace_admin','user_message':'Cedar','assistant_reply':'Attached document',
           'tool_results':[{'tool_name':'artifact_delivery','status':'completed','output':{
               'artifact_descriptors':[{'path':str(target),'role':'deliverable'}]}}]}
    assert _history_fts_matches([event], 'cedar.pdf', structured_limit=0)[0]
    assert _event_record(event,index=0)['artifact_refs'][0]['availability']=='available'


@pytest.mark.parametrize("tool_name", ["memory_save", "memory_search"])
@pytest.mark.parametrize("source_requested", [False, True])
def test_local_memory_scope_does_not_prompt_for_unused_account_sources(tmp_path,monkeypatch,tool_name,source_requested):
    from nullion import turn_context_policy
    from nullion.tools import ToolSpec,ToolRiskLevel,ToolSideEffectClass
    monkeypatch.setattr(turn_context_policy,'_active_connector_provider_context',lambda:[{
        'provider_id':'example','display_name':'Example connector','active_app_ids':['google-mail','google-calendar'],
        'structured_tools':['email_search','calendar_list']}])
    delegate=ToolRegistry()
    for name in ['email_search','calendar_list']:
        delegate.register(ToolSpec(name,name,ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,2,
                                  capability_tags=('connector','account_read')),lambda invocation:None)
    from nullion.memory_tools import MemoryToolRegistry
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    registry=ScopedTurnToolRegistry(MemoryToolRegistry(delegate,runtime=runtime,workspace_id='alpha',conversation_id='web:memory',user_message='確認'),
                                   evidence=TurnToolEvidence())
    result,_=registry.apply_scope_request(ToolInvocation('scope','request_tool_scope','web:memory',{'capabilities':['connector'],'tool_names':[tool_name],'source_user_requested':source_requested}))
    assert result.output['available_tools']==[tool_name]
    assert result.output['source_selection_required'] is False


def test_failed_memory_write_does_not_rollback_a_newer_concurrent_edit(tmp_path,monkeypatch):
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    def concurrent_edit_then_failure(*args):
        remember_text_fact(runtime.store,owner='workspace:alpha',key='連絡の確認',value='Newer authorized edit',source='explicit_memory_tool',kind=UserMemoryKind.PREFERENCE)
        raise OSError('First write failed')
    monkeypatch.setattr('nullion.runtime_persistence.save_user_memory_entry',concurrent_edit_then_failure)
    result=memory_registry(runtime).invoke(save_invocation())
    assert result.status=='failed'
    assert runtime.store.list_user_memory_entries()[0].value=='Newer authorized edit'
    assert runtime.store._dirty_memory_entry_ids


@pytest.mark.parametrize('prompt',['Retrieve the saved document','保存した文書を送ってください','Entrega el documento guardado'])
def test_verified_source_delivery_scope_is_not_downgraded_to_a_file_listing(tmp_path,prompt):
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    base=register_workspace_plugin(ToolRegistry(),workspace_root=tmp_path)
    registry=ScopedTurnToolRegistry(base,evidence=TurnToolEvidence(current_user_message=prompt))
    arguments={'capabilities':['local_files'],'tool_names':['file_search'],'artifact_extensions':['.pdf'],
               'source_artifact_delivery_requested':True,'source_artifact_request_evidence':prompt}
    result,_=registry.apply_scope_request(ToolInvocation('scope','request_tool_scope','web:memory',arguments))
    assert result.output['artifact_extensions']==['.pdf']
    arguments['source_artifact_request_evidence']='Unverified different request'
    result,_=registry.apply_scope_request(ToolInvocation('scope2','request_tool_scope','web:memory',arguments))
    assert result.output['artifact_extensions']==[]


@pytest.mark.parametrize('case',['valid','no_consent','other_file','writer_required','failed_read'])
def test_existing_document_receipt_requires_verified_selection_and_read(tmp_path,case):
    from nullion.agent_orchestrator import TurnResult
    from nullion.workspace_storage import workspace_storage_roots_for_workspace
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    target=workspace_storage_roots_for_workspace('workspace_admin').artifacts/'cedar.pdf'
    target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(b'%PDF-1.4\n')
    scope=ToolResult('scope','request_tool_scope','completed',{'artifact_extensions':['.pdf'],
        'source_artifact_delivery_requested':case!='no_consent','source_artifact_request_evidence':'Send saved document',
        'requested_required_tool_names':['pdf_create'] if case=='writer_required' else ['file_read']})
    read=ToolResult('read','file_read','failed' if case=='failed_read' else 'completed',
                   {'path':str(tmp_path/'foreign'/target.name) if case=='other_file' else str(target),'content':'Cedar'})
    result=TurnResult('turn','Here is the document.\nMEDIA:'+str(target),tool_results=[scope,read])
    chat_operator._register_selected_existing_source_artifacts(runtime,result,prompt='Send saved document',principal_id='web:example')
    if case=='valid':
        assert result.artifacts==[str(target)]
        assert read.output['artifact_descriptors'][0]['role']=='deliverable'
        assert read.output['artifact_descriptors'][0]['origin']=='existing_workspace_artifact'
    else:
        assert not result.artifacts and not read.output.get('artifact_descriptors')


@pytest.mark.parametrize('prompt',['For the Cedar trip, do you have the PDF?','杉の旅行のPDFはありますか？','¿Tienes el PDF del viaje Cedar?'])
def test_history_selected_document_answer_survives_unrelated_file_search(prompt):
    from nullion.chat_operator import _sanitize_chat_reply
    from nullion.response_sanitizer import sanitize_user_visible_reply
    result=ToolResult('history','chat_history_search','completed',{'matches':[{'artifact_refs':[
        {'path':'/tmp/cedar-itinerary.pdf','name':'cedar-itinerary.pdf','extension':'.pdf','availability':'available'}]}]})
    searches=[ToolResult('search','file_search','completed',{'matches':['/tmp/msft.xml','/tmp/cedar-photo.png']}),
              ToolResult('empty','file_search','completed',{'matches':[]})]
    reply='Yes — cedar-itinerary.pdf is available from the earlier report.'
    assert sanitize_user_visible_reply(user_message=prompt,reply=reply,tool_results=[result,*searches])==reply
    assert _sanitize_chat_reply(prompt=prompt,reply=reply,tool_results=[result,*searches])==reply


@pytest.mark.parametrize('boundary',['model','web','telegram'])
def test_large_history_keeps_ranked_document_references_typed_at_each_boundary(monkeypatch,boundary):
    import json
    from nullion.agent_turn.context import _tool_result_message_payload
    from nullion.chat_operator import _compact_tool_output_for_context
    from nullion.web_app import _compact_web_tool_output_for_context
    records=[{'index':index,'turn_id':f'previous-{index}','user_message':'Cedar itinerary '*60,'assistant_reply':'Trip details '*70,
              'artifact_refs':[{'type':'artifact','name':f'cedar-{index}.pdf','path':f'/owned/artifacts/cedar-{index}.pdf','extension':'.pdf','availability':'available'}],
              'tool_evidence':[{'tool_name':'pdf_create','status':'completed','output_preview':'internal source payload '*400}]} for index in range(20)]
    output={'conversation_id':'web:current','workspace_id':'alpha','match_count':20,'matches':records,'structured_matches':records[:12]}
    monkeypatch.setenv('NULLION_MODEL_TOOL_RESULT_MAX_CHARS','10000')
    if boundary=='model':
        encoded=_tool_result_message_payload(ToolResult('history','chat_history_search','completed',output))
        result=json.loads(encoded)['output'];assert len(encoded)<=10000
    else:
        result=(_compact_web_tool_output_for_context if boundary=='web' else _compact_tool_output_for_context)('chat_history_search',output)
        assert len(json.dumps(result,ensure_ascii=False))<=12000
    assert isinstance(result['matches'],list)
    assert result['matches'][0]['artifact_refs'][0]['path']=='/owned/artifacts/cedar-0.pdf'
    assert result['matches'][0]['artifact_refs'][0]['availability']=='available'
    assert 'internal source payload' not in json.dumps(result)
    assert 'preview' not in result


def test_retrieved_history_artifact_is_not_a_new_producer_receipt(tmp_path):
    from nullion.agent_turn.artifacts import _stale_artifact_extensions_after_new_evidence
    from nullion.artifacts import register_selected_existing_source_artifacts
    path=tmp_path/'cedar.pdf';path.write_bytes(b'%PDF-1.4\n')
    history=ToolResult('history','chat_history_search','completed',{'matches':[{'artifact_refs':[
        {'path':str(path),'name':path.name,'extension':'.pdf','availability':'available'}]}]})
    search=ToolResult('search','file_search','completed',{'matches':[str(tmp_path/'cedar-photo.png')]})
    selected=register_selected_existing_source_artifacts(reply='Attached.\nMEDIA:'+str(path),user_message='保存した文書は？',tool_results=[history,search],artifact_roots=[tmp_path])
    assert selected==[str(path)]
    assert history.output['artifact_descriptors'][0]['origin']=='existing_workspace_artifact'
    assert not _stale_artifact_extensions_after_new_evidence([history,search],required_extensions=['.pdf'])


@pytest.mark.parametrize('topic',['Cedar','杉の旅行','Viaje Cedro'])
def test_typed_history_format_filter_recovers_available_caption_filename(tmp_path,monkeypatch,topic):
    from nullion.conversation_history_tools import _chat_history_search_result
    from nullion.workspace_storage import workspace_storage_roots_for_workspace
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT',str(tmp_path/'storage'))
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    root=workspace_storage_roots_for_workspace('alpha').artifacts
    root.mkdir(parents=True,exist_ok=True);(root/'cedar.pdf').write_bytes(b'%PDF-1.4\n')
    runtime.store.add_conversation_event({'event_type':'conversation.chat_turn','conversation_id':'telegram:alpha','workspace_id':'alpha',
        'created_at':'2026-10-01T10:00:00Z','turn_id':'prior-document','user_message':topic,'assistant_reply':'Attached **cedar.pdf**.'})
    runtime.store.add_conversation_event({'event_type':'conversation.chat_turn','conversation_id':'web:alpha','workspace_id':'alpha',
        'created_at':'2026-10-02T10:00:00Z','turn_id':'unrelated-inventory','user_message':topic+' weather tooling','assistant_reply':topic+' directory inventory'})
    result=_chat_history_search_result(runtime=runtime,conversation_id='web:alpha',workspace_id='alpha',
        invocation=ToolInvocation('history','chat_history_search','web:alpha',{'query':topic,'artifact_extensions':['.pdf']}))
    assert result.status=='completed'
    assert result.output['requested_artifact_extensions']==['.pdf']
    assert len(result.output['matches'])==1
    assert result.output['matches'][0]['turn_id']=='prior-document'
    assert result.output['matches'][0]['artifact_refs'][0]['path']==str(root/'cedar.pdf')
    assert result.output['matches'][0]['artifact_refs'][0]['availability']=='available'


@pytest.mark.parametrize('prompt',['For the Cedar trip, do you have the PDF?','杉の旅行のPDFはありますか？','¿Tienes el PDF del viaje Cedar?'])
def test_existing_history_delivery_scope_does_not_enable_document_rewriters(tmp_path,prompt):
    from nullion.memory_tools import MemoryToolRegistry
    from nullion.tools import ToolSpec,ToolRiskLevel,ToolSideEffectClass
    from nullion.tools import create_plugin_tool_registry
    delegate=register_workspace_plugin(create_plugin_tool_registry(workspace_root=tmp_path),workspace_root=tmp_path)
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    registry=ScopedTurnToolRegistry(MemoryToolRegistry(delegate,runtime=runtime,workspace_id='alpha',conversation_id='web:source',user_message=prompt),
                                   evidence=TurnToolEvidence(current_user_message=prompt))
    result,_=registry.apply_scope_request(ToolInvocation('scope','request_tool_scope','web:source',{
        'capabilities':['conversation_history'],'tool_names':['memory_search'],'artifact_extensions':['.pdf'],
        'source_artifact_delivery_requested':True,'source_artifact_request_evidence':prompt}))
    assert result.status=='completed'
    assert {'file_read','file_search'}.issubset(result.output['available_tools'])
    assert not {'pdf_create','pdf_edit','file_write','file_patch'}.intersection(result.output['available_tools'])
    assert not registry.can_invoke_tool('pdf_create') and not registry.can_invoke_tool('pdf_edit')


def test_verified_history_selection_reconciles_read_source_role(tmp_path):
    from nullion.artifacts import register_selected_existing_source_artifacts
    from nullion.chat_operator import _non_deliverable_artifact_descriptor_paths
    path=tmp_path/'cedar.pdf';path.write_bytes(b'%PDF-1.4\n')
    history=ToolResult('history','chat_history_search','completed',{'matches':[{'artifact_refs':[
        {'path':str(path),'name':path.name,'extension':'.pdf','availability':'available'}]}]})
    read=ToolResult('read','file_read','completed',{'path':str(path),'artifact_descriptors':[
        {'path':str(path),'role':'source'},{'path':str(tmp_path/'unrelated.png'),'role':'source'}]})
    assert register_selected_existing_source_artifacts(reply='MEDIA:'+str(path),user_message='保存した文書は？',tool_results=[history,read],artifact_roots=[tmp_path])==[str(path)]
    assert str(path) not in _non_deliverable_artifact_descriptor_paths([history,read])
    assert str(tmp_path/'unrelated.png') in _non_deliverable_artifact_descriptor_paths([history,read])
    assert read.output['artifact_descriptors'][0]['origin']=='existing_workspace_artifact'


@pytest.mark.parametrize('prompt',['Retrieve the saved Cedar document.','保存した杉の文書を送ってください。','Entrega el documento Cedar guardado.'])
def test_last_mile_retrieval_repair_keeps_read_scope_and_human_evidence(tmp_path,prompt):
    from nullion.chat_operator import _repair_tool_registry_for_missing_attachment_extensions,_required_attachment_repair_prompt
    from nullion.conversation_history_tools import with_conversation_history_tool
    from nullion.tools import create_plugin_tool_registry
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    base=with_conversation_history_tool(register_workspace_plugin(create_plugin_tool_registry(workspace_root=tmp_path),workspace_root=tmp_path),
        runtime=runtime,conversation_id='web:repair',workspace_id='alpha',user_message=prompt)
    scope=ToolResult('scope','request_tool_scope','completed',{'capabilities':['conversation_history','local_files'],
        'source_artifact_delivery_requested':True,'source_artifact_request_evidence':prompt,
        'explicit_tool_names':['chat_history_search','file_read'],'required_tool_names':[]})
    active=ScopedTurnToolRegistry(base,evidence=TurnToolEvidence(current_user_message=prompt))
    repair=_repair_tool_registry_for_missing_attachment_extensions(base_registry=base,active_registry=active,missing_extensions=('.pdf',),
        source_tool_results=[scope],user_message=prompt)
    names={spec.name for spec in repair.list_specs()}
    assert {'file_read','file_search','chat_history_search'}.issubset(names)
    assert not {'pdf_create','pdf_edit','file_write','file_patch','memory_save','request_tool_scope'}.intersection(names)
    assert repair.turn_tool_scope_decision.source_artifact_request_evidence==prompt
    assert repair.turn_tool_scope_decision.source_artifact_delivery_requested is True
    text=_required_attachment_repair_prompt(('.pdf',),source_tool_results=[scope])
    assert 'existing' in text and 'Do not create, edit, overwrite or regenerate' in text


def test_existing_delivery_drops_hidden_creator_requirement_before_repair(tmp_path):
    from nullion.tools import create_plugin_tool_registry
    base=register_workspace_plugin(create_plugin_tool_registry(workspace_root=tmp_path),workspace_root=tmp_path)
    prompt='保存したcedar.pdfを送ってください。'
    registry=ScopedTurnToolRegistry(base,evidence=TurnToolEvidence(current_user_message=prompt,existing_named_artifact_extensions=('.pdf',)))
    result,_=registry.apply_scope_request(ToolInvocation('scope','request_tool_scope','web:existing',{
        'capabilities':['conversation_history'],'tool_names':['file_read','file_search','pdf_create'],'required_tool_names':['file_read','pdf_create'],
        'artifact_extensions':['.pdf'],'source_artifact_delivery_requested':True,'source_artifact_request_evidence':prompt}))
    assert result.output['read_only_source_delivery'] is True
    assert 'pdf_create' not in result.output['available_tools']
    assert 'pdf_create' not in result.output['required_tool_names']
    assert 'pdf_create' not in result.output['requested_required_tool_names']
    assert set(result.output['required_tool_names']).issubset(result.output['available_tools'])


def test_the_saved_file_and_a_new_version_can_both_be_asked_for(tmp_path):
    from nullion.tools import create_plugin_tool_registry
    base=register_workspace_plugin(create_plugin_tool_registry(workspace_root=tmp_path),workspace_root=tmp_path)
    prompt='保存したcedar.pdfと新しい版を送ってください。'
    ask={'capabilities':['conversation_history'],'tool_names':['file_read','pdf_create'],'required_tool_names':['file_read','pdf_create'],
        'artifact_extensions':['.pdf'],'source_artifact_delivery_requested':True,'source_artifact_request_evidence':prompt}
    goals=[{'id':name,'description':name,'kind':'artifact'} for name in ('保存版','新版')]
    evidence=TurnToolEvidence(current_user_message=prompt,existing_named_artifact_extensions=('.pdf',))
    def request(registry,**more):
        return registry.apply_scope_request(ToolInvocation('scope','request_tool_scope','web:existing',{**ask,**more}))
    first,registry=request(ScopedTurnToolRegistry(base,evidence=evidence),required_outcomes=goals[:1])
    assert 'pdf_create' not in first.output['required_tool_names'] and 'pdf_create: closed' in first.output['message']
    # Both files as goals open the creator, also after it was closed, and a later update without goals keeps it.
    for start in (registry,ScopedTurnToolRegistry(base,evidence=evidence)):
        both,opened=request(start,required_outcomes=goals)
        assert 'pdf_create' in both.output['required_tool_names'] and opened.can_invoke_tool('pdf_create')
        later,opened=request(opened)
        assert 'pdf_create' in later.output['required_tool_names'] and opened.can_invoke_tool('pdf_create')
    # A tool that changes a file that exists doesn't make it again.
    edit,opened=request(ScopedTurnToolRegistry(base,evidence=evidence),required_outcomes=goals[:1],
        tool_names=['file_read','pdf_edit'],required_tool_names=['file_read','pdf_edit'])
    assert 'pdf_edit' in edit.output['required_tool_names'] and opened.can_invoke_tool('pdf_edit')
    # The new file alone as a goal is still no reason to make the saved one again.
    alone,_=request(registry,required_outcomes=goals[1:])
    assert alone.output['reason'] == 'source_artifact_generation_conflict'
    # Without a file of that name, nothing is taken away.
    fresh,_=request(ScopedTurnToolRegistry(base,evidence=TurnToolEvidence(current_user_message=prompt)))
    assert 'pdf_create' in fresh.output['required_tool_names']


@pytest.mark.parametrize('required', [True, False])
@pytest.mark.parametrize('existing', [(), ('.pdf',)])
@pytest.mark.parametrize('capabilities', [['local_files'], ['conversation_history'], []])
def test_a_saved_file_can_be_changed_before_it_is_sent(tmp_path, capabilities, existing, required):
    from nullion.tools import create_plugin_tool_registry
    base=register_workspace_plugin(create_plugin_tool_registry(workspace_root=tmp_path),workspace_root=tmp_path)
    prompt='Envíame cedar.pdf sin la última página.'
    first,registry=ScopedTurnToolRegistry(base,evidence=TurnToolEvidence(
        current_user_message=prompt,existing_named_artifact_extensions=existing)).apply_scope_request(
        ToolInvocation('scope','request_tool_scope','web:existing',{'capabilities':['local_files'],'tool_names':['file_read'],
            'required_tool_names':['file_read'],'artifact_extensions':['.pdf'],'source_artifact_delivery_requested':True,
            'source_artifact_request_evidence':prompt}))
    assert first.status == 'completed' and not registry.can_invoke_tool('pdf_edit')
    def request(name):
        return registry.apply_scope_request(ToolInvocation('more','request_tool_scope','web:existing',{
            'capabilities':capabilities,'tool_names':[name],'required_tool_names':[name] if required else [],'artifact_extensions':['.pdf']}))
    edit,opened=request('pdf_edit')
    assert edit.status == 'completed' and opened.can_invoke_tool('pdf_edit') and not opened.can_invoke_tool('pdf_create')
    # A tool that makes a new file is still no way to send the saved one.
    new,same=request('pdf_create')
    assert new.output['reason'] == 'source_artifact_generation_conflict' and same is registry


def test_temporary_memory_requires_user_evidence_and_never_promotes(tmp_path):
    import json
    from datetime import UTC, datetime, timedelta
    from nullion import builder_memory
    from nullion.memory import UserMemoryKind, memory_entries_for_owner

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    owner = "workspace:alpha"
    document = "採用する資料は青い原稿です"
    project = "El proyecto del trimestre se llama Lumbre"
    proposals = [
        {"key": "資料", "value": document, "kind": "fact",
         "source_quote": document, "content_type": "temporary_memory", "applies_to": "later_requests"},
        {"key": "proyecto", "value": project, "kind": "environment_fact",
         "source_quote": project, "content_type": "temporary_memory", "applies_to": "later_requests"},
        {"key": "unsupported", "value": "invented detail", "kind": "fact",
         "source_quote": document, "content_type": "temporary_memory", "applies_to": "later_requests"},
        {"key": "credential", "value": "password example", "kind": "fact",
         "source_quote": "password example", "content_type": "temporary_memory", "applies_to": "later_requests"},
    ]

    class Model:
        def create(self, **kwargs):
            return {"content": [{"type": "text", "text": json.dumps({"entries": proposals})}]}

    captured = builder_memory.capture_turn_memory_claims(
        runtime, Model(), owner=owner, user_message=f"{document}\n{project}\npassword example",
        assistant_reply="Noted",
    )
    assert captured.written == 2
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    entries = {entry.kind: entry for entry in memory_entries_for_owner(restarted.store, owner)}
    short = entries[UserMemoryKind.FACT]
    mid = entries[UserMemoryKind.ENVIRONMENT_FACT]
    assert short.expires_at - short.updated_at == timedelta(days=7)
    assert mid.expires_at - mid.updated_at == timedelta(days=30)
    assert builder_memory.select_memory_entries_for_prompt(list(entries.values()), query="Lumbre") == [mid]
    assert builder_memory.select_memory_entries_for_prompt(list(entries.values()), query="unrelated") == []
    assert builder_memory.reinforce_memory_entries(restarted.store, [short, mid]) == 0
    assert memory_entries_for_owner(restarted.store, "workspace:beta") == []
    short.expires_at = datetime.now(UTC) - timedelta(seconds=1)
    restarted.store.add_user_memory_entry(short)
    restarted.checkpoint(force=True)
    assert [entry.value for entry in memory_entries_for_owner(restarted.store, owner)] == [project]
    from nullion.runtime_persistence import read_persisted_memory_entries
    assert [entry.value for entry in read_persisted_memory_entries(restarted.checkpoint_path)] == [project]


def test_temporary_builder_reflection_preserves_legacy_durable_facts(tmp_path):
    import json
    from nullion import builder_memory
    from nullion.memory import UserMemoryKind, memory_entries_for_owner, remember_text_fact

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    owner = "workspace:alpha"
    durable = remember_text_fact(runtime.store, owner=owner, key="editor", value="Álvaro uses Vim",
                                 source="legacy", kind=UserMemoryKind.ENVIRONMENT_FACT)
    statement = "Para esta semana usaré el borrador azul."
    result = builder_memory._memory_write_node({
        "runtime": runtime, "owner": owner, "existing": [durable], "user_message": statement,
        "raw_json": json.dumps({"entries": [{
            "key": "editor", "value": statement, "source_quote": statement, "kind": "fact",
            "content_type": "temporary_memory", "applies_to": "later_requests",
        }]}),
    })["result"]
    assert result.removed == 0
    entries = memory_entries_for_owner(runtime.store, owner)
    assert len(entries) == 2
    assert next(entry for entry in entries if entry.entry_id == durable.entry_id).expires_at is None
    save = memory_registry(runtime, text=statement).invoke(ToolInvocation(
        "editor-explicit", "memory_save", "web:memory",
        {"key": "editor", "value": statement, "source_quote": statement, "kind": "environment_fact"},
    ))
    # Asking for it replaces both the learned fact and the guess. The learned text can be brought back.
    assert save.status == "completed" and save.output["memory_id"] == durable.entry_id
    (only,) = memory_entries_for_owner(runtime.store, owner)
    assert (only.value, only.replaced_value, only.expires_at) == (statement, "Álvaro uses Vim", None)


def test_a_calendar_entry_and_a_reminder_leave_nothing_in_memory(tmp_path, monkeypatch):
    from nullion import tools
    from nullion.approvals import create_permission_grant
    from nullion.connections import ConnectionRegistry, ProviderConnection, save_connection_registry
    from nullion.memory import memory_entries_for_owner
    from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL, BoundaryKind, BoundaryPolicyRule, PolicyMode

    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "1")
    monkeypatch.setenv("FIXTURE_CALENDAR_TOKEN", "test-calendar")
    monkeypatch.setattr("nullion.connections._CONNECTIONS_PATH", tmp_path / "connections.json")
    save_connection_registry(ConnectionRegistry([ProviderConnection(
        "test-calendar", "workspace_admin", "example", "Example Calendar", credential_ref="FIXTURE_CALENDAR_TOKEN",
        permission_mode="write")]))
    monkeypatch.setattr(tools, "_calendar_events_endpoint_for_provider", lambda *a, **k: "https://fixture.invalid/events")
    starts = datetime.now(UTC).replace(microsecond=0) + timedelta(days=2)
    times = {"start": starts.isoformat(), "end": (starts + timedelta(hours=1)).isoformat()}
    event = {"id": "one", "summary": "Zahlung Lumbre", "status": "confirmed",
             "start": {"dateTime": times["start"]}, "end": {"dateTime": times["end"]}}
    sent = []

    def network(invocation, **request):
        sent.append(request.get("method", "GET"))
        return event if request.get("method") == "POST" else {"items": [event]}

    monkeypatch.setattr(tools, "_connector_json_request", network)
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    names = ("calendar_create", "calendar_list", "set_reminder")
    for name in names:
        runtime.store.add_permission_grant(create_permission_grant(
            approval_id=name, principal_id=OPERATOR_PERMISSION_PRINCIPAL, permission=f"tool:{name}",
            granted_by="fixture", granted_at=datetime.now(UTC)))
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        "fixture", OPERATOR_PERMISSION_PRINCIPAL, BoundaryKind.ACCOUNT_ACCESS, PolicyMode.ALLOW,
        "*", "fixture", datetime.now(UTC)))
    registry = ToolRegistry()
    tools.register_connector_plugin(registry)
    tools.register_reminder_tools(registry, runtime, default_chat_id="web:memory")
    executor = tools.ToolExecutor(store=runtime.store, registry=registry)
    arguments = ({"provider_id": "example", "summary": event["summary"], **times},
                 {"provider_id": "example", **times},
                 {"text": "Lumbre bezahlen", "due_at": times["start"]})
    for name, args in zip(names, arguments):
        result = executor.invoke(ToolInvocation(name, name, OPERATOR_PERMISSION_PRINCIPAL, args))
        assert result.status == "completed", (name, result.error, result.output)
    assert sent == ["POST", "GET"]
    runtime.checkpoint(force=True)
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    for owner in ("workspace:workspace_admin", "workspace:web_memory"):
        assert memory_entries_for_owner(restarted.store, owner, include_hidden=True) == []
    assert restarted.store.list_user_memory_entries() == []


def test_calendar_copies_of_older_versions_are_kept_but_never_shown_or_used(tmp_path):
    from nullion.memory import memory_entries_for_owner
    from nullion.operator_commands import _render_memory

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    owner, now = "workspace:workspace_admin", datetime.now(UTC)
    copy = UserMemoryEntry("calendar:old", owner, UserMemoryKind.FACT, "calendar_plan",
                           "Zahlung Lumbre | 2030-01-02T00:00:00+00:00 to 2030-01-03T00:00:00+00:00",
                           source="calendar_observation", expires_at=now + timedelta(days=9), created_at=now,
                           updated_at=now, calendar_provider="example", calendar_start=now + timedelta(days=8))
    runtime.store.add_user_memory_entry(copy)
    remember_text_fact(runtime.store, owner=owner, key="home", value="Vive en Lumbre", source="explicit_memory_tool",
                       kind=UserMemoryKind.FACT)
    runtime.checkpoint(force=True)
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert [entry.value for entry in memory_entries_for_owner(restarted.store, owner)] == ["Vive en Lumbre"]
    assert "Zahlung" not in _render_memory(restarted, ["all"], owner=owner)
    context = chat_operator._memory_context_for_chat(restarted, chat_id="web:memory", workspace_id="workspace_admin",
                                                     settings=None, reinforce=False, query="Zahlung Lumbre")
    assert "Zahlung" not in str(context) and "Vive en Lumbre" in context
    assert restarted.store.get_user_memory_entry("calendar:old").value == copy.value


@pytest.mark.parametrize(("kind", "kept_for", "days"), [("fact", "month", 30), ("environment_fact", "week", 7),
                                                       ("fact", "", 7), ("environment_fact", "unknown", 30)])
def test_how_long_a_memory_stays_does_not_choose_its_group(tmp_path, kind, kept_for, days):
    import json
    from nullion.memory import memory_entries_for_owner

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    words = "El mes que viene me mudo a la calle Lumbre."
    builder_memory._memory_write_node({
        "runtime": runtime, "owner": "workspace:alpha", "existing": [], "user_message": words,
        "raw_json": json.dumps({"entries": [{
            "key": "move", "value": words, "source_quote": words, "kind": kind, "kept_for": kept_for,
            "content_type": "temporary_memory", "applies_to": "later_requests"}]}),
    })
    (entry,) = memory_entries_for_owner(runtime.store, "workspace:alpha")
    assert entry.kind.value == kind and entry.expires_at - entry.updated_at == timedelta(days=days)

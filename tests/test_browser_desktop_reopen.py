import pytest

from nullion.plugins.browser_plugin.backends import auto_backend as auto


@pytest.fixture(autouse=True)
def no_earlier_start(monkeypatch):
    monkeypatch.setattr(auto, '_starts', {})


@pytest.mark.parametrize('case',['unique','cookie_only','ambiguous','preferred_missing','explicit_missing','explicit_conflict','new_install'])
def test_browser_selection_uses_native_saved_identity_before_installed_app_order(tmp_path,monkeypatch,case):
    monkeypatch.setenv('NULLION_HOME',str(tmp_path/'home'))
    for key in ['NULLION_BROWSER_PREFERRED','NULLION_BROWSER_PATH','NULLION_BROWSER_USER_DATA_DIR']:
        monkeypatch.delenv(key,raising=False)
    chrome=tmp_path/'Chrome';brave=tmp_path/'Brave';chrome.touch();brave.touch()
    monkeypatch.setattr(auto.platform,'system',lambda:'Linux')
    monkeypatch.setattr(auto,'_CHROME_CANDIDATES',{'Linux':[str(chrome),str(brave)]})
    if case in {'unique','ambiguous'}:
        profile=tmp_path/'home'/'browser-profiles'/'brave';profile.mkdir(parents=True);(profile/'Local State').write_text('{}')
    if case=='cookie_only':
        profile=tmp_path/'home'/'browser-profiles'/'brave'/'Default';profile.mkdir(parents=True);(profile/'Cookies').touch()
    if case=='ambiguous':
        profile=tmp_path/'home'/'browser-profiles'/'chrome';profile.mkdir();(profile/'Local State').write_text('{}')
    if case=='preferred_missing':
        monkeypatch.setenv('NULLION_BROWSER_PREFERRED','edge')
    if case=='explicit_missing':
        monkeypatch.setenv('NULLION_BROWSER_PATH',str(tmp_path/'missing'))
    if case=='explicit_conflict':
        monkeypatch.setenv('NULLION_BROWSER_PATH',str(chrome))
        monkeypatch.setenv('NULLION_BROWSER_PREFERRED','brave')
    result=auto._find_chrome()
    assert result==({'unique':str(brave),'cookie_only':str(brave),'ambiguous':None,'preferred_missing':None,
        'explicit_missing':None,'explicit_conflict':None,'new_install':str(chrome)}[case])


@pytest.mark.parametrize('case', ['remote', 'proxy', 'occupied', 'missing_profile', 'wrong_browser', 'headless'])
def test_reopen_cannot_replace_or_repoint_an_unavailable_connection(tmp_path, monkeypatch, case):
    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_BROWSER_PREFERRED', 'brave')
    monkeypatch.setattr(auto, '_find_chrome', lambda: '/app/Chrome' if case=='wrong_browser' else '/app/Brave')
    monkeypatch.setattr(auto, '_browser_profile_dir', lambda _: str(tmp_path/'existing'))
    monkeypatch.setattr(auto, '_is_cdp_reachable_at', lambda *args: case=='occupied')
    monkeypatch.setattr(auto.subprocess, 'Popen', lambda *args, **kw: pytest.fail('Must not start another browser'))
    if case!='missing_profile': (tmp_path/'existing').mkdir()
    if case=='headless': monkeypatch.setenv('NULLION_BROWSER_HEADLESS', 'true')
    endpoint = 'http://remote.test:9222' if case=='remote' else 'https://127.0.0.1:19226' if case=='proxy' else 'http://127.0.0.1:19226'
    assert auto.reopen_configured_desktop_browser(endpoint) is False


def test_reopen_uses_exact_profile_and_port_without_environment_mutation(tmp_path, monkeypatch):
    import os
    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL', 'http://127.0.0.1:19226')
    monkeypatch.setenv('NULLION_BROWSER_PREFERRED', 'brave')
    profile=tmp_path/'existing';profile.mkdir();seen=[]
    monkeypatch.setattr(auto, '_find_chrome', lambda: '/app/Brave')
    monkeypatch.setattr(auto, '_browser_profile_dir', lambda _: str(profile))
    monkeypatch.setattr(auto, '_is_cdp_reachable_at', lambda *args: bool(seen))
    monkeypatch.setattr(auto, '_managed_profile_processes', lambda _: [])
    monkeypatch.setattr(auto.subprocess, 'Popen', lambda *args, **kw: seen.append((args, kw)))
    before=dict(os.environ)
    assert auto.reopen_configured_desktop_browser('http://127.0.0.1:19226')
    assert os.environ==before
    assert seen[0][0][0][:3]==['/app/Brave','--remote-debugging-port=19226',f'--user-data-dir={profile}']
    assert '--headless' not in seen[0][0][0]


@pytest.mark.parametrize('ready_after,started', [(8, True), (48, True), (300, False)])
def test_a_slow_browser_start_is_awaited_and_never_started_twice(tmp_path, monkeypatch, ready_after, started):
    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_BROWSER_PREFERRED', 'brave')
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL', 'http://127.0.0.1:19226')
    (tmp_path/'existing').mkdir();clock=[0.0];launches=[]
    monkeypatch.setattr(auto, '_find_chrome', lambda: '/app/Brave')
    monkeypatch.setattr(auto, '_browser_profile_dir', lambda _: str(tmp_path/'existing'))
    monkeypatch.setattr(auto, '_is_cdp_reachable_at', lambda *args: clock[0]>=ready_after)
    monkeypatch.setattr(auto, '_managed_profile_processes', lambda _: [(1, 19226)] if launches else [])
    monkeypatch.setattr(auto.subprocess, 'Popen', lambda *args, **kw: launches.append(args))
    monkeypatch.setattr(auto, 'time', type('Clock', (), {'monotonic': staticmethod(lambda: clock[0]),
        'sleep': staticmethod(lambda seconds: clock.__setitem__(0, clock[0]+seconds))}))
    assert auto.reopen_configured_desktop_browser('http://127.0.0.1:19226') is started
    if not started:
        with pytest.raises(RuntimeError):
            auto._launch_chrome('/app/Brave')
    assert len(launches)==1


@pytest.mark.asyncio
@pytest.mark.parametrize('ready_after,connected', [(8, True), (48, True), (300, False)])
async def test_a_slow_start_gets_one_more_try_before_the_user_is_asked(tmp_path, monkeypatch, ready_after, connected):
    from nullion.plugins.browser_plugin.backends.session_recovery import BrowserRecoveryRequired, SessionRecoveryBackend
    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL', 'http://127.0.0.1:19226')
    monkeypatch.delenv('NULLION_BROWSER_HEADLESS', raising=False)
    clock=[0.0];launches=[]
    monkeypatch.setattr(auto, '_find_chrome', lambda: '/app/Brave')
    monkeypatch.setattr(auto, '_browser_profile_dir', lambda _: str(tmp_path/'existing'))
    monkeypatch.setattr(auto, '_is_cdp_reachable_at', lambda *args: clock[0]>=ready_after)
    monkeypatch.setattr(auto, '_running_cdp_matches_preference', lambda: True)
    monkeypatch.setattr(auto, '_reuse_preferred_cdp_if_available', lambda: False)
    monkeypatch.setattr(auto, '_managed_profile_processes', lambda _: [(1, 19226)] if launches else [])
    monkeypatch.setattr(auto.subprocess, 'Popen', lambda *args, **kw: launches.append(args))
    monkeypatch.setattr(auto, 'time', type('Clock', (), {'monotonic': staticmethod(lambda: clock[0]),
        'sleep': staticmethod(lambda seconds: clock.__setitem__(0, clock[0]+seconds))}))
    backend=SessionRecoveryBackend(auto.AutoBackend())
    if connected:
        endpoint,shared=await backend.browser_task_connection('s')
        assert shared and endpoint.startswith('http://127.0.0.1:19226')
    else:
        with pytest.raises(BrowserRecoveryRequired):
            await backend.browser_task_connection('s')
        assert clock[0]<=auto.BROWSER_SLOW_START_SECONDS+1  # Both tries share this time.
    assert len(launches)==1


@pytest.mark.parametrize('exits', [True, False])
def test_waiting_goes_on_only_while_the_browser_is_still_starting(monkeypatch, exits):
    from types import SimpleNamespace
    clock=[0.0];launches=[]
    monkeypatch.setattr(auto, 'time', type('Clock', (), {'monotonic': staticmethod(lambda: clock[0]),
        'sleep': staticmethod(lambda seconds: clock.__setitem__(0, clock[0]+seconds))}))
    process=SimpleNamespace(poll=lambda: 1 if exits else None)
    assert not auto._start_browser_once(lambda: launches.append(1) or process, starting=lambda: False, reachable=lambda: False)
    assert len(launches)==1
    assert clock[0]==pytest.approx(auto.BROWSER_START_SECONDS if exits else auto.BROWSER_SLOW_START_SECONDS, abs=1)


def _closed_browser(tmp_path, monkeypatch, *, reachable, processes):
    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL', 'http://127.0.0.1:19226')
    monkeypatch.delenv('NULLION_BROWSER_HEADLESS', raising=False)
    clock=[0.0];launches=[]
    monkeypatch.setattr(auto, '_find_chrome', lambda: '/app/Brave')
    monkeypatch.setattr(auto, '_browser_profile_dir', lambda _: str(tmp_path/'existing'))
    monkeypatch.setattr(auto, '_is_cdp_reachable_at', lambda *args: reachable(clock[0]))
    monkeypatch.setattr(auto, '_running_cdp_matches_preference', lambda: True)
    monkeypatch.setattr(auto, '_reuse_preferred_cdp_if_available', lambda: False)
    monkeypatch.setattr(auto, '_managed_profile_processes', lambda _: processes(clock[0]))
    monkeypatch.setattr(auto.subprocess, 'Popen', lambda *args, **kw: launches.append(clock[0]))
    monkeypatch.setattr(auto, 'time', type('Clock', (), {'monotonic': staticmethod(lambda: clock[0]),
        'sleep': staticmethod(lambda seconds: clock.__setitem__(0, clock[0]+seconds))}))
    return clock, launches


def _unlisted(_):
    raise auto.ProcessListUnavailable('busy')


def test_a_busy_computer_that_cannot_list_programs_gets_one_browser_not_two(tmp_path, monkeypatch):
    clock, launches = _closed_browser(tmp_path, monkeypatch, reachable=lambda now: False, processes=_unlisted)
    for _ in range(2):
        with pytest.raises(RuntimeError):
            auto._launch_chrome('/app/Brave', deadline=clock[0]+30)
    assert len(launches)==1


def test_a_browser_seen_starting_after_a_failed_check_is_not_started_again(tmp_path, monkeypatch):
    _, launches = _closed_browser(tmp_path, monkeypatch, reachable=lambda now: now>=20,
        processes=lambda now: _unlisted(now) if now<2 else [(1, 19226)])
    auto._launch_chrome('/app/Brave')
    assert launches==[]


def test_a_failed_program_list_is_not_read_as_nothing_running(monkeypatch):
    monkeypatch.setattr(auto.platform, 'system', lambda: 'Darwin')
    def busy(*args, **kw): raise auto.subprocess.TimeoutExpired('ps', 3)
    monkeypatch.setattr(auto.subprocess, 'run', busy)
    assert auto._managed_profile_starting('/app/Brave', 19226) is None


def test_a_stopped_request_never_opens_a_browser_when_the_closing_one_is_gone(tmp_path, monkeypatch):
    import threading
    stopped=threading.Event()
    def processes(now):
        if now>=5: stopped.set()
        return [(1, 19226)] if now<5 else []
    _, launches = _closed_browser(tmp_path, monkeypatch, reachable=lambda now: False, processes=processes)
    with pytest.raises(RuntimeError):
        auto._launch_chrome('/app/Brave', stopped=stopped)
    assert launches==[]


@pytest.mark.asyncio
async def test_a_cancelled_connection_tells_its_start_thread_to_stop(monkeypatch):
    import asyncio, threading
    seen={};running=threading.Event();done=threading.Event()
    def launch(path, *, stopped, deadline):
        seen['stopped']=stopped;running.set();done.set() if stopped.wait(5) else None
    monkeypatch.delenv('NULLION_BROWSER_HEADLESS', raising=False)
    monkeypatch.setattr(auto, '_is_cdp_reachable', lambda: False)
    monkeypatch.setattr(auto, '_reuse_preferred_cdp_if_available', lambda: False)
    monkeypatch.setattr(auto, '_find_chrome', lambda: '/app/Brave')
    monkeypatch.setattr(auto, '_launch_chrome', launch)
    task=asyncio.create_task(auto.AutoBackend()._ensure_backend())
    assert await asyncio.to_thread(running.wait, 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError): await task
    assert await asyncio.to_thread(done.wait, 5)


def test_two_requests_at_once_start_one_browser(tmp_path, monkeypatch):
    import threading, time
    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL', 'http://127.0.0.1:19226')
    launches=[]
    monkeypatch.setattr(auto, '_browser_profile_dir', lambda _: str(tmp_path/'existing'))
    monkeypatch.setattr(auto, '_is_cdp_reachable_at', lambda *args: bool(launches) and time.monotonic()-launches[0]>.5)
    monkeypatch.setattr(auto, '_running_cdp_matches_preference', lambda: True)
    monkeypatch.setattr(auto, '_reuse_preferred_cdp_if_available', lambda: False)
    monkeypatch.setattr(auto, '_managed_profile_processes', lambda _: [])
    monkeypatch.setattr(auto.subprocess, 'Popen', lambda *args, **kw: launches.append(time.monotonic()))
    workers=[threading.Thread(target=auto._launch_chrome, args=('/app/Brave',)) for _ in range(3)]
    for worker in workers: worker.start()
    for worker in workers: worker.join(20)
    assert len(launches)==1

def test_image_candidate_selection_receives_labeled_current_pixels(tmp_path, monkeypatch):
    from PIL import Image
    import nullion.agent_turn.reports as turn_reports
    import nullion.agent_turn.selection as turn_selection
    monkeypatch.setattr(turn_reports, '_artifact_roots_for_agent_turn', lambda *args: [tmp_path])
    paths=[]
    for name,color in [('a.png','red'),('b.png','blue')]:
        path=tmp_path/name;Image.new('RGB',(50,50),color).save(path);paths.append(str(path))
    state={'artifact_selection_candidates':paths,'user_message':'画像を一つ選んでください。','tool_results':[]}
    request=turn_selection._artifact_delivery_selection_request(state)
    content=request['messages'][0]['content']
    assert len([b for b in content if b.get('type')=='image'])==2
    assert any('candidate a0:' in b.get('text','') for b in content)
    assert any('candidate a1:' in b.get('text','') for b in content)

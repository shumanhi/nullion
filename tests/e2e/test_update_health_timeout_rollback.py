"""Updater graph with real git source changes, snapshots and rollback."""
import asyncio
import os
import sqlite3
import subprocess
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')


@pytest.mark.parametrize(("backup_available", "browser_install_fails"), [(True, False), (False, False), (True, True)])
def test_post_install_failure_restores_previous_git_version(tmp_path, monkeypatch, backup_available, browser_install_fails):
    from nullion import updater
    from nullion.runtime_database_backup import backup_path_for

    checkpoint = tmp_path / 'custom-runtime.db'
    with sqlite3.connect(checkpoint) as connection:
        connection.execute('CREATE TABLE fixture (value TEXT)')
        connection.execute("INSERT INTO fixture VALUES ('before-update')")
    database_backup = backup_path_for(checkpoint, 0)
    source = tmp_path/'source'; source.mkdir()
    def git(*args):
        return subprocess.check_output(['git', '-C', str(source), *args], text=True).strip()
    git('init'); git('config', 'user.email', 'fixture@example.invalid'); git('config', 'user.name', 'Fixture')
    marker = source/'version.txt'; marker.write_text('old')
    git('add', '.'); git('commit', '-m', 'old'); old = git('rev-parse', 'HEAD')
    marker.write_text('new'); git('commit', '-am', 'new'); new = git('rev-parse', 'HEAD'); git('reset', '--hard', old)
    monkeypatch.setattr(updater, '_src_dir', lambda: source)
    backup = tmp_path/'backups'; backup.mkdir()
    monkeypatch.setattr(updater, '_backup_dir', lambda: backup)
    monkeypatch.setattr(updater, '_update_target', lambda _: updater.UpdateTarget(channel='release', ref=new, commit=new, label='new'))
    monkeypatch.setattr(updater, '_release_rollback_ref_for_snapshot', lambda: old)
    monkeypatch.setattr(updater, '_probe_web_status', lambda **_: True)
    if not backup_available:
        def unavailable_backup(path):
            assert path == checkpoint
            assert marker.read_text() == 'old'
            raise PermissionError('backup destination is read-only')

        monkeypatch.setattr(updater, 'backup_runtime_database', unavailable_backup)
    # Package installer and health subprocess are external boundaries. Keep git,
    # snapshot ownership, graph transitions and actual source rollback real.
    def install(_):
        assert marker.read_text() == 'new'
        assert database_backup.is_file() is backup_available
        with sqlite3.connect(checkpoint) as connection:
            connection.execute("UPDATE fixture SET value = 'after-update'")
        return SimpleNamespace(returncode=0, stderr='')

    monkeypatch.setattr(updater, '_install_updated_dependencies', install)
    monkeypatch.setattr(updater, '_verify_pdf_runtime_dependencies', lambda: None)
    browser_installs = []

    def install_browser(command, **kwargs):
        assert command[1:] == ["-m", "playwright", "install", "chromium"]
        assert marker.read_text() == "new"
        assert kwargs["env"]["PLAYWRIGHT_SKIP_BROWSER_GC"] == "1"
        browser_installs.append(command)
        return SimpleNamespace(returncode=int(browser_install_fails), stderr="download unavailable", stdout="")

    run_subprocess = subprocess.run

    def run_command(command, **kwargs):
        if command[1:3] == ["-m", "playwright"]:
            return install_browser(command, **kwargs)
        return run_subprocess(command, **kwargs)

    monkeypatch.setattr(updater.subprocess, "run", run_command)
    monkeypatch.setattr(updater, 'fresh_post_update_migrations', lambda **_: {'warnings': []})
    monkeypatch.setattr(updater, '_restore_snapshot_requirements', lambda _: SimpleNamespace(returncode=0, stderr=''))
    def timeout(**kwargs):
        assert not browser_install_fails
        assert browser_installs
        assert marker.read_text() == 'new'
        raise subprocess.TimeoutExpired('health', 45)
    monkeypatch.setattr(updater, 'fresh_health_check', timeout)
    result = asyncio.run(updater.run_update(checkpoint_path=checkpoint))
    assert not result.success and result.rolled_back, result
    assert len(browser_installs) == 1
    if browser_install_fails:
        assert "download unavailable" in result.error
    assert marker.read_text() == 'old' and git('rev-parse', 'HEAD') == old
    assert result.steps[-1].step == 'rollback'
    with sqlite3.connect(checkpoint) as connection:
        assert connection.execute('SELECT value FROM fixture').fetchone() == ('after-update',)
    if backup_available:
        with sqlite3.connect(database_backup) as connection:
            assert connection.execute('SELECT value FROM fixture').fetchone() == ('before-update',)
    else:
        assert any('backup destination is read-only' in step.message for step in result.steps)
    assert not backup_path_for(checkpoint, 1).exists()

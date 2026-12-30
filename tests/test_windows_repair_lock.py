"""The Windows repair replaces program files, so no update may run beside it."""
from __future__ import annotations

import pytest

from nullion import cli, updater


@pytest.fixture
def repair(monkeypatch, tmp_path):
    seen = []
    monkeypatch.setattr(updater, "_src_dir", lambda: tmp_path / "src")
    monkeypatch.setattr(cli, "_stop_windows_repair_services", lambda *, dry_run: ["stopped"])
    monkeypatch.setattr(cli, "_repair_stopped_windows_install",
                        lambda **_options: seen.append(updater.update_lock_is_free()) or ["repaired"])
    return seen


def test_the_repair_holds_the_update_lock_until_it_ends(repair):
    assert cli._repair_windows_install() == ["stopped", "repaired"]
    assert repair == [False]
    assert updater.update_lock_is_free()


def test_the_repair_releases_the_lock_after_a_failure(repair, monkeypatch):
    def fail(**_options):
        raise SystemExit("no key")

    monkeypatch.setattr(cli, "_repair_stopped_windows_install", fail)
    with pytest.raises(SystemExit, match="no key"):
        cli._repair_windows_install()
    assert updater.update_lock_is_free()


def test_the_repair_changes_nothing_during_an_update(repair, monkeypatch):
    lock, make = updater.update_lock(), updater.update_lock
    monkeypatch.setattr(updater, "update_lock", lambda **_options: make())
    assert lock.acquire()
    try:
        with pytest.raises(SystemExit, match="update of this installation is running"):
            cli._repair_windows_install()
        assert not repair
        assert cli._repair_windows_install(dry_run=True) == ["stopped", "repaired"]
    finally:
        lock.release()

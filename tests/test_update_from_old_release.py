"""The migration step prepares what an older updater does not know about."""
import os
import sqlite3
import sys
import time

import pytest

from nullion import updater
from nullion.runtime_database_backup import backup_path_for
from nullion.runtime_persistence import save_runtime_store
from nullion.runtime_store import RuntimeStore


@pytest.fixture
def install(tmp_path, monkeypatch):
    home = tmp_path / "install"
    home.mkdir()
    env_file = home / ".env"
    env_file.write_text('NULLION_KEY_STORAGE="local"\n')
    env_file.chmod(0o600)
    monkeypatch.setenv("NULLION_INSTALL_DIR", str(home))
    monkeypatch.delenv("NULLION_UPDATE_PREPARED")
    save_runtime_store(RuntimeStore(), home / "runtime.db")
    with sqlite3.connect(home / "runtime.db") as connection:
        connection.execute(
            "INSERT INTO memory (collection, item_key, payload, updated_at) VALUES (?, ?, ?, ?)",
            ("preferences", "old", "{plain text of the old release", "2026-01-01T00:00:00+00:00"))
    return home


def fake_playwright(tmp_path, monkeypatch, body):
    package = tmp_path / "fake" / "playwright"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    (package / "__main__.py").write_text("import os, sys, time\nfrom pathlib import Path\n" + body)
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(package.parent), os.environ.get("PYTHONPATH", "")]))


def migrate(home):
    return updater.run_post_update_migrations(
        env_path=home / ".env", checkpoint_path=home / "runtime.db", install_dir=home)


def memory_rows(path):
    with sqlite3.connect(path) as connection:
        return [row[0] for row in connection.execute("SELECT payload FROM memory")]


def test_an_old_updater_gets_a_database_copy_and_chromium(install, tmp_path, monkeypatch):
    marker = tmp_path / "installed"
    fake_playwright(tmp_path, monkeypatch, f"Path({str(marker)!r}).write_text(' '.join(sys.argv[1:]))\n")

    result = migrate(install)

    assert marker.read_text() == "install chromium"
    assert memory_rows(backup_path_for(install / "runtime.db", 0)) == ["{plain text of the old release"]
    assert memory_rows(install / "runtime.db") == []
    assert not [w for w in result["warnings"] if "Chromium" in w or "backup" in w]


@pytest.mark.parametrize(("body", "text"), [
    ("raise SystemExit(1)\n", "could not be installed"),
    ("time.sleep(3)\n", "still downloading"),
])
def test_a_missing_browser_does_not_stop_the_update(install, tmp_path, monkeypatch, body, text):
    fake_playwright(tmp_path, monkeypatch, body)
    monkeypatch.setattr(updater, "_BROWSER_DOWNLOAD_WAIT", 0.0 if "sleep" in body else 20.0)

    result = migrate(install)

    [warning] = [w for w in result["warnings"] if "Chromium" in w]
    assert text in warning
    assert warning.endswith(f"{sys.executable} -m playwright install chromium")
    assert memory_rows(install / "runtime.db") == []


def test_a_failed_copy_is_named_and_the_update_goes_on(install, tmp_path, monkeypatch):
    fake_playwright(tmp_path, monkeypatch, "")

    def no_space(_path):
        raise OSError("No space left on device")

    monkeypatch.setattr(updater, "backup_runtime_database", no_space)

    assert "runtime database backup could not be saved: No space left on device" in migrate(install)["warnings"]
    assert memory_rows(install / "runtime.db") == []


def test_a_caller_that_prepared_the_update_is_not_repeated(install, tmp_path, monkeypatch):
    marker = tmp_path / "installed"
    fake_playwright(tmp_path, monkeypatch, f"Path({str(marker)!r}).write_text('')\n")
    monkeypatch.setenv("NULLION_SRC_DIR", os.environ["NULLION_APP_REPO"])

    updater.fresh_post_update_migrations(
        env_path=install / ".env", checkpoint_path=install / "runtime.db", install_dir=install)

    assert memory_rows(install / "runtime.db") == []
    assert not marker.exists()
    assert not backup_path_for(install / "runtime.db", 0).exists()

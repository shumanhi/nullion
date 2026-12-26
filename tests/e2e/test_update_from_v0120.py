"""The v0.12.0 updater must finish the update, whatever happens to the Chromium download."""
import importlib.util
import os
from pathlib import Path
import sqlite3
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize(("body", "warning"), [
    ("", None),
    ("raise SystemExit(1)\n", "could not be installed"),
    ("time.sleep(30)\n", "still downloading"),
])
def test_the_old_migration_step_prepares_the_new_release(tmp_path, monkeypatch, body, warning):
    from nullion import updater
    from nullion.runtime_database_backup import backup_path_for
    from nullion.runtime_persistence import save_runtime_store
    from nullion.runtime_store import RuntimeStore

    # Only the download is faked. The old parent, its 45 seconds, its pipes and
    # the new migration process are real.
    finished = tmp_path / "finished"
    package = tmp_path / "fake" / "playwright"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    (package / "__main__.py").write_text(
        f"import time\nfrom pathlib import Path\n{body}Path({str(finished)!r}).write_text('')\n")
    source = Path(updater.__file__).parents[1]
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join((str(package.parent), str(source))))
    monkeypatch.setenv("NULLION_SRC_DIR", str(source.parent))
    monkeypatch.delenv("NULLION_UPDATE_PREPARED")
    env_file = tmp_path / ".env"
    env_file.write_text('NULLION_KEY_STORAGE="local"\n')
    env_file.chmod(0o600)
    monkeypatch.setenv("NULLION_INSTALL_DIR", str(tmp_path))
    checkpoint = tmp_path / "runtime.db"
    save_runtime_store(RuntimeStore(), checkpoint)
    with sqlite3.connect(checkpoint) as connection:
        connection.execute("INSERT INTO memory (collection, item_key, payload, updated_at) VALUES "
                           "('preferences', 'old', '{plain text', '2026-01-01T00:00:00+00:00')")
    fixture = Path(__file__).parent / "fixtures/updater_v0120_migrations.py"
    spec = importlib.util.spec_from_file_location("updater_v0120", fixture)
    parent = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(parent)

    start = time.monotonic()
    result = parent.fresh_post_update_migrations(
        env_path=env_file, checkpoint_path=checkpoint, install_dir=tmp_path)
    elapsed = time.monotonic() - start

    shown = [text for text in result["warnings"] if "Chromium" in text]
    assert len(shown) == bool(warning)
    if warning:
        assert warning in shown[0] and shown[0].endswith("-m playwright install chromium")
    with sqlite3.connect(backup_path_for(checkpoint, 0)) as connection:
        assert connection.execute("SELECT payload FROM memory").fetchall() == [("{plain text",)]
    assert elapsed < 35, elapsed
    if "sleep" in body:
        assert not finished.exists()
        while time.monotonic() - start < 45 and not finished.exists():
            time.sleep(0.5)
        assert finished.exists(), "The download must go on after the old updater has moved on"

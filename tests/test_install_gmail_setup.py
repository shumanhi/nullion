"""Choosing Gmail must not switch on a calendar provider that is not there."""
import os
from pathlib import Path
import shutil
import subprocess

import pytest

ROOT = Path(os.environ.get("NULLION_APP_REPO", Path(__file__).resolve().parents[1])).resolve()
SETTING = "NULLION_GOOGLE_WORKSPACE_SCRIPT"
CALENDAR = "calendar_plugin=google_workspace_provider"
CASES = pytest.mark.parametrize("wrapper", [None, "default", "env_file"])


def block(text, start, end):
    first = text.index(start)
    return text[first:text.index(end, first)]


@pytest.fixture
def env_file(tmp_path, wrapper):
    path = tmp_path / ".env"
    path.write_text('NULLION_LOG_LEVEL="INFO"\n')
    if wrapper:
        script = tmp_path / ("own/calendar.py" if wrapper == "env_file"
                             else ".nullion/providers/google-workspace/google_api.py")
        script.parent.mkdir(parents=True)
        script.write_text("")
        if wrapper == "env_file":
            path.write_text(f'{SETTING}="{script}"\n')
    return path


def check(checkpoint, env_file, wrapper, tmp_path):
    written = env_file.read_text()
    for text in (checkpoint, written):
        assert "email_plugin=google_workspace_provider" in text
        assert (CALENDAR in text) == bool(wrapper)
        assert text.count("calendar_plugin") == (2 if wrapper else 0)
    # The new .env replaces the old one, so the path must be carried over.
    own = f'{SETTING}="{tmp_path / "own/calendar.py"}"'
    assert (own in written) == (wrapper == "env_file")
    assert written.count(SETTING) == (wrapper == "env_file")


@CASES
def test_shell_installer_binds_calendar_only_with_its_wrapper(tmp_path, wrapper, env_file):
    source = (ROOT / "install.sh").read_text()
    writer = block(source, '\nGOOGLE_WORKSPACE_SCRIPT="$(', "\n{\n")
    lines = [line for line in block(source, "\n{\n    echo \"# Nullion configuration", '\n} > "$NULLION_ENV_FILE"').splitlines()
             if "GOOGLE_WORKSPACE_SCRIPT" in line or "NULLION_ENABLED_PLUGINS" in line or "NULLION_PROVIDER_BINDINGS" in line]
    assert len(lines) == 3
    script = "\n".join((
        "set -euo pipefail",
        f'NULLION_ENV_FILE="{env_file}"; SOURCE_DIR=""',
        block(source, "env_value_from_file() {", "env_value_any() {"),
        'checkpoint_env_value() { echo "$1=$2"; }',
        "EMAIL_CALENDAR_ENABLED=true; CUSTOM_EMAIL_API_ENABLED=false; SEARCH_PROVIDER=builtin_search_provider",
        block(source, "google_workspace_script_setting() {", "checkpoint_provider_setup() {"),
        "checkpoint_plugin_setup",
        writer, "{", *lines, '} > "$NULLION_ENV_FILE"',
    ))
    result = subprocess.run(["bash", "-c", script], env={"PATH": os.environ["PATH"], "HOME": str(tmp_path)},
                            capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    check(result.stdout, env_file, wrapper, tmp_path)


@pytest.mark.skipif(shutil.which("pwsh") is None, reason="PowerShell Core not installed")
@CASES
def test_windows_installer_binds_calendar_only_with_its_wrapper(tmp_path, wrapper, env_file):
    source = (ROOT / "install.ps1").read_text()
    final = block(source, '\n$enabledPlugins = "search_plugin', '\n$envLines += "NULLION_ACTIVITY_TRACE_ENABLED')
    script = "\n".join((
        f'$NULLION_ENV_FILE = "{env_file}"; $SEARCH_PROVIDER = "builtin_search_provider"',
        block(source, "function Get-EnvValue {", "\n}\n") + "\n}",
        'function Get-SetupValue { param($Name, $Default) if ($Name -eq "EMAIL_CALENDAR_ENABLED") { $true } else { $Default } }',
        "function Get-SetupBool { param($Name) [bool](Get-SetupValue $Name $false) }",
        'function Set-EnvValue { param($Name, $Value) Write-Output "$Name=$Value" }',
        block(source, "function Get-GoogleWorkspaceScriptSetting {", "function Save-PluginCheckpoint {"),
        block(source, "function Save-PluginCheckpoint {", "\n}\n") + "\n}",
        "Save-PluginCheckpoint",
        "$EMAIL_CALENDAR_ENABLED = $true; $envLines = @()",
        final,
        "$envLines | Set-Content -Path $NULLION_ENV_FILE -Encoding UTF8",
    ))
    result = subprocess.run(["pwsh", "-NoProfile", "-NonInteractive", "-Command", script],
                            env={**os.environ, "HOME": str(tmp_path)}, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    check(result.stdout, env_file, wrapper, tmp_path)

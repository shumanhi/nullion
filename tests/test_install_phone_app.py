"""Both installers offer the phone app beside Telegram, Slack and Discord, and another install keeps what was set up."""
import os
from pathlib import Path
import shutil
import subprocess

import pytest

ROOT = Path(os.environ.get("NULLION_APP_REPO", Path(__file__).resolve().parents[1])).resolve()
KEPT = 'NULLION_SETUP_MESSAGING_DONE=true\nNULLION_PHONE_ENABLED={}\nNULLION_PHONE_SERVER="https://phone.example.test"\n'
# The answers, the settings before, whether the phone app is on after it, and whether its server is still there.
CASES = pytest.mark.parametrize("answers, before, phone, server", [
    (["4"], "", "true", False),
    (["phone"], "", "true", False),
    (["5"], "", "", False),
    (["skip"], "", "", False),
    (["y"], KEPT.format("true"), "true", True),
    (["n", "5"], KEPT.format("true"), "true", True),
])


def block(text, start, end):
    first = text.index(start)
    return text[first:text.index(end, first)]


def check(result, env_file, phone, server):
    assert result.returncode == 0, result.stderr
    settings = dict(line.split("=", 1) for line in env_file.read_text(encoding="utf-8-sig").splitlines() if "=" in line)
    assert settings.get("NULLION_PHONE_ENABLED", "") == phone
    assert ("NULLION_PHONE_SERVER" in settings) == server
    assert ("Settings > Connections > Phone" in result.stdout) == (phone == "true")
    assert ("SAVED EARLY" in result.stdout) == (phone == "true")


@CASES
def test_shell_installer(tmp_path, answers, before, phone, server):
    source = (ROOT / "install.sh").read_text(encoding="utf-8")
    env_file = tmp_path / ".env"
    env_file.write_text(before)
    writer = [line for line in block(source, "\n{\n    echo \"# Nullion configuration", '\n} > "$NULLION_ENV_FILE"').splitlines()
              if "NULLION_PHONE_" in line]
    assert len(writer) == 2
    script = "\n".join((
        "set -euo pipefail",
        f'NULLION_INSTALL_DIR="{tmp_path}"; NULLION_ENV_FILE="{env_file}"; NULLION_WEB_PORT=8742; SOURCE_DIR=""',
        "BOLD=; DIM=; RESET=; GREEN=; CYAN=; YELLOW=",
        'print_ok() { echo "$*"; }; print_info() { echo "$*"; }; print_err() { echo "$*"; }; print_bold() { echo "$*"; }',
        'prompt_read() { read "$@"; }',
        "NULLION_LOG_DIR=; GUIDED=false; EXTRAS=true",
        block(source, "print_detail() {", "# Every way out of setup"),
        block(source, "print_menu_item() {", "\n}\n") + "\n}",
        block(source, "confirm() {", "choose_key_storage() {"),
        block(source, "env_value_from_file() {", "env_value_any() {"),
        block(source, "join_summary_parts() {", "existing_messaging_summary() {"),
        block(source, "existing_messaging_summary() {", "\n}\n") + "\n}",
        block(source, "checkpoint_env_raw() {", "\n}\n") + "\n}",
        block(source, '\nBOT_TOKEN=""\n', "\n}\n\n# ── Check for existing credentials"),
        'grep -q "NULLION_PHONE_ENABLED=true" "$NULLION_ENV_FILE" && echo "SAVED EARLY"',
        "{", *writer, "echo NULLION_LOG_LEVEL=INFO", '} > "$NULLION_ENV_FILE"',
        block(source, 'if [[ "$PHONE_ENABLED" == "true" ]]; then', "\nfi\n") + "\nfi",
    ))
    result = subprocess.run(["bash", "-c", script], input="\n".join(answers) + "\n", capture_output=True, text=True, timeout=30,
                            env={"PATH": os.environ["PATH"], "HOME": str(tmp_path)})
    check(result, env_file, phone, server)


@pytest.mark.skipif(shutil.which("pwsh") is None, reason="PowerShell Core not installed")
@CASES
def test_windows_installer(tmp_path, answers, before, phone, server):
    source = (ROOT / "install.ps1").read_text(encoding="utf-8")
    env_file = tmp_path / ".env"
    env_file.write_text(before)
    writer = [line for line in source.splitlines() if '$envLines += "NULLION_PHONE_' in line]
    assert len(writer) == 2
    listed = ", ".join(f'"{answer}"' for answer in answers)
    script = "\n".join((
        f'$ErrorActionPreference = "Stop"; $NULLION_DIR = "{tmp_path}"; $NULLION_ENV_FILE = "{env_file}"; $NULLION_WEB_PORT = 8742',
        f"$waiting = [System.Collections.Queue]@({listed})",
        "function Read-Host { param($Prompt) return $waiting.Dequeue() }",
        "function Write-Ok { param($Text) Write-Output-Line $Text }; function Write-Info { param($Text) Write-Output-Line $Text }",
        "function Write-Output-Line { param($Text) [Console]::WriteLine($Text) }",
        block(source, "function Write-MenuItem {", "\n}\n") + "\n}",
        "$NULLION_LOG_DIR = ''; $SETUP_LOG = ''",
        block(source, "\n$GUIDED = $false\n", "$SETUP_LOG = Join-Path"),
        block(source, "function Write-Detail {", "# The window often closes"),
        block(source, "function Confirm-PromptDefaultYes {", "function Get-EnvValue {"),
        block(source, "function Get-EnvValue {", "function Format-MaskedSecret {"),
        block(source, "function Join-SummaryParts {", "function Get-ExistingAiProviderSummary {"),
        block(source, '\n$BOT_TOKEN  ', "\n}\n\n# Model provider\n"),
        'if ((Get-Content -Raw $NULLION_ENV_FILE) -match "NULLION_PHONE_ENABLED=true") { Write-Ok "SAVED EARLY" }',
        '$envLines = @("NULLION_LOG_LEVEL=INFO")', *writer,
        "$envLines | Set-Content -Path $NULLION_ENV_FILE -Encoding UTF8",
        block(source, '\nif ($PHONE_ENABLED -eq "true") {', "\n}\n") + "\n}",
    ))
    result = subprocess.run(["pwsh", "-NoProfile", "-NonInteractive", "-Command", script], capture_output=True, text=True,
                            env={**os.environ, "HOME": str(tmp_path)}, timeout=60)
    check(result, env_file, phone, server)


@pytest.mark.parametrize("name", ["installer-docker-linux.sh", "installer-macos.sh", "installer-docker-windows.ps1"])
def test_installer_checks_skip_messaging(name):
    """They answer by number, so a new entry in the list must not change what they choose."""
    script = (ROOT / "scripts" / name).read_text(encoding="utf-8")
    assert ('$KeyStorageAnswer,\n  "5",' if name.endswith("ps1") else 'send "5\\r"\n') in script.replace("\r\n", "\n")
    number = next(line.split('"')[1] for line in (ROOT / "install.sh").read_text(encoding="utf-8").splitlines()
                  if line.startswith("print_menu_item") and '"Skip" "Set up chat apps later' in line)
    assert number == "5"

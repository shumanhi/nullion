"""Setup offers to install Brave when it's chosen but missing. Only a yes installs it, and setup always goes on."""
import os
from pathlib import Path
import shutil
import subprocess

import pytest

ROOT = Path(os.environ.get("NULLION_APP_REPO", Path(__file__).resolve().parents[1])).resolve()
LINK = "https://brave.com/download/"
ASKED = "Setup can"
INSTALLED = "Brave is installed."
FAILED = "Brave couldn't be installed."
NOT_READY = "Brave isn't ready yet."


def block(text, start, end):
    first = text.index(start)
    return text[first:text.index(end, first)]


def program(folder, name, body):
    path = folder / name
    path.write_text(f'#!/bin/bash\necho "{name} $*" >> "{folder}/calls"\n{body}\n')
    path.chmod(0o755)


def run_shell(tmp_path, platform, answers, *, person=True, broken=""):
    source = (ROOT / "install.sh").read_text(encoding="utf-8")
    programs = tmp_path / "programs"
    programs.mkdir()
    (programs / "calls").touch()
    app = tmp_path / "Brave Browser.app"
    for name in ("bash", "sh", "cat", "chmod", "rm", "mv", "mkdir", "mktemp", "tr", "touch"):
        (programs / name).symlink_to(shutil.which(name))
    # The script that is fetched reads its input to the end, as a package manager that asks something would.
    fetched = f'cat >/dev/null\ntouch "{programs}/brave-browser"\nchmod +x "{programs}/brave-browser"\n'
    if broken == "script":
        fetched = "exit 1\n"
    if broken == "nothing there":
        fetched = "exit 0\n"
    if broken in ("mktemp", "mv"):
        (programs / broken).unlink()
        program(programs, broken, "exit 1")
    program(programs, "curl", "exit 22" if broken == "curl" else f"cat > \"${{@: -1}}\" <<'END'\n{fetched}END")
    program(programs, "hdiutil", "exit 1" if broken == "hdiutil" else '[[ "$1" == attach ]] && mkdir -p "$6/Brave Browser.app"; exit 0')
    program(programs, "codesign", "exit 3" if broken == "codesign" else "exit 0")
    program(programs, "spctl", "exit 3" if broken == "spctl" else "exit 0")
    # Left over from a setup that was stopped while it copied.
    (tmp_path / "Brave Browser.app.partial").mkdir()
    program(programs, "ditto", 'mkdir "$2"; ' + ("exit 1" if broken == "ditto" else "exit 0"))
    if broken == "already there":
        app.mkdir()
    script = "\n".join((
        "set -euo pipefail",
        f'PLATFORM={platform}; NULLION_ENV_FILE="{tmp_path}/.env"; BOLD=; DIM=; RESET=; GREEN=; CYAN=',
        'print_ok() { echo "$*"; }; print_info() { echo "$*"; }; print_err() { echo "$*"; }; print_bold() { echo "$*"; }',
        'prompt_read() { read "$@"; }; env_value() { :; }; open() { return 1; }; checkpoint_browser_setup() { :; }',
        "person_can_answer() { %s; }" % ("true" if person else "false"),
        "NULLION_LOG_DIR=; GUIDED=false; EXTRAS=true",
        block(source, "print_detail() {", "# Every way out of setup"),
        block(source, "command_exists() {", "\n"),
        block(source, "print_menu_item() {", "\n}\n") + "\n}",
        block(source, "confirm() {", "choose_key_storage() {"),
        block(source, "browser_installed() {", "install_playwright_runtime() {"),
        f'BRAVE_APP="{app}"',
        block(source, '\nBROWSER_BACKEND=""\n', "\n}\n\n# ── How to go on"),
        'read -r NEXT_ANSWER; echo "WENT ON $BROWSER_PREFERRED $NEXT_ANSWER"',
    ))
    result = subprocess.run([shutil.which("bash"), "-c", script], input="\n".join([*answers, "next"]) + "\n",
                            capture_output=True, text=True, timeout=30,
                            env={"PATH": str(programs), "HOME": str(tmp_path), "TMPDIR": str(tmp_path)})
    assert result.returncode == 0, result.stderr
    assert "WENT ON brave next" in result.stdout
    assert not list(tmp_path.glob("tmp.*"))
    return result.stdout, (programs / "calls").read_text(), app


@pytest.mark.parametrize("platform, page", [("macos", "https://laptop-updates.brave.com/latest/osx"),
                                            ("linux", "https://dl.brave.com/install.sh")])
def test_shell_yes_installs_brave(tmp_path, platform, page):
    shown, calls, app = run_shell(tmp_path, platform, ["1", "y"])
    assert ASKED in shown and INSTALLED in shown and LINK not in shown
    assert page in calls
    assert ("password" in shown) == (platform == "linux")
    if platform == "macos":
        assert app.is_dir()
        assert calls.index("codesign") < calls.index("spctl") < calls.index("ditto")
        assert not list(tmp_path.glob("*.partial"))
        assert "KL8N8XSYF4" in calls and "hdiutil detach" in calls


@pytest.mark.parametrize("platform", ["macos", "linux"])
@pytest.mark.parametrize("answers, person", [(["1", "n"], True), (["1", ""], True), (["1"], False)])
def test_shell_installs_nothing_without_a_yes(tmp_path, platform, answers, person):
    shown, calls, app = run_shell(tmp_path, platform, answers, person=person)
    assert LINK in shown and INSTALLED not in shown and FAILED not in shown
    assert (ASKED in shown) == person
    assert calls == "" and not app.exists()


@pytest.mark.parametrize("platform, broken", [
    ("linux", "mktemp"), ("linux", "curl"), ("linux", "script"), ("linux", "nothing there"),
    ("macos", "mktemp"), ("macos", "curl"), ("macos", "hdiutil"), ("macos", "codesign"), ("macos", "spctl"),
    ("macos", "ditto"), ("macos", "mv"),
])
def test_shell_goes_on_after_a_failed_install(tmp_path, platform, broken):
    shown, calls, app = run_shell(tmp_path, platform, ["1", "y"], broken=broken)
    assert FAILED in shown and LINK in shown and INSTALLED not in shown
    assert not app.exists()
    assert ("ditto" in calls) == (broken in ("ditto", "mv"))


def test_shell_replaces_no_existing_brave(tmp_path):
    shown, calls, app = run_shell(tmp_path, "macos", ["1", "y"], broken="already there")
    assert FAILED in shown and calls == "" and app.is_dir()


@pytest.mark.skipif(shutil.which("pwsh") is None, reason="PowerShell Core not installed")
@pytest.mark.parametrize("answers, person, broken, outcome", [
    (["1", "y"], True, "", INSTALLED),
    (["1", "y"], True, "download", FAILED),
    (["1", "y"], True, "signature", FAILED),
    (["1", "y"], True, "signer", FAILED),
    (["1", "y"], True, "no signer", FAILED),
    (["1", "y"], True, "start", FAILED),
    (["1", "y"], True, "never ends", NOT_READY),
    (["1", "y"], True, "nothing there", NOT_READY),
    (["1", "n"], True, "", LINK),
    (["1", ""], True, "", LINK),
    (["1"], False, "", LINK),
])
def test_windows_installer(tmp_path, answers, person, broken, outcome):
    source = (ROOT / "install.ps1").read_text(encoding="utf-8")
    brave = tmp_path / "brave"
    listed = ", ".join(f'"{answer}"' for answer in answers)
    script = "\n".join((
        '$ErrorActionPreference = "Stop"',
        f'$broken = "{broken}"; $waiting = [System.Collections.Queue]@({listed})',
        "function Read-Host { param($Prompt) return $waiting.Dequeue() }",
        "function Say { param($Text) [Console]::WriteLine($Text) }",
        "function Write-Ok { param($Text) Say $Text }; function Write-Info { param($Text) Say $Text }",
        "function Write-Err { param($Text) Say $Text }; function Save-BrowserCheckpoint {}; function Get-EnvValue { return '' }",
        """function Invoke-WebRequest { param([switch]$UseBasicParsing, $Uri, $OutFile)
            Say "FETCHED $Uri"; Set-Content $OutFile "x"; if ($broken -eq "download") { throw "no network" } }""",
        """function Get-AuthenticodeSignature { param($Path)
            $name = if ($broken -eq "signer") { "Somebody Else" } else { "Brave Software, Inc." }
            $signer = [pscustomobject]@{ Name = $name }
            $signer | Add-Member ScriptMethod GetNameInfo { param($Kind, $Issuer) return $this.Name }
            if ($broken -eq "no signer") { $signer = $null }
            return [pscustomobject]@{ Status = $(if ($broken -eq "signature") { "HashMismatch" } else { "Valid" }); SignerCertificate = $signer } }""",
        """function Start-Process { param($FilePath, [switch]$PassThru)
            Say "STARTED"; if ($broken -eq "start") { throw "blocked" }
            if (-not $broken) { New-Item "%s" | Out-Null }
            $process = [pscustomobject]@{}
            $process | Add-Member ScriptMethod WaitForExit { param($Milliseconds) return ($broken -ne "never ends") }
            return $process }""" % brave,
        f'function Test-BrowserInstalled {{ param($Browser) return (Test-Path "{brave}") }}',
        "$NULLION_LOG_DIR = ''; $SETUP_LOG = ''",
        block(source, "\n$GUIDED = $false\n", "$SETUP_LOG = Join-Path"),
        block(source, "function Write-Detail {", "# The window often closes"),
        block(source, "function Write-MenuItem {", "\n}\n") + "\n}",
        block(source, "function Confirm-Prompt {", "function Get-EnvValue {"),
        f"function Test-PersonCanAnswer {{ return ${person} }}",
        block(source, "function Get-BrowserStatusLabel {", "function Install-PlaywrightRuntime {"),
        block(source, '\n$BROWSER_BACKEND = ""\n', "\n}\n\n# How to go on"),
        'Say "WENT ON $BROWSER_PREFERRED"',
    ))
    result = subprocess.run(["pwsh", "-NoProfile", "-NonInteractive", "-Command", script], capture_output=True, text=True,
                            env={**os.environ, "HOME": str(tmp_path), "TMPDIR": str(tmp_path)}, timeout=60)
    shown = result.stdout
    assert result.returncode == 0, result.stderr
    assert "WENT ON brave" in shown and outcome in shown
    assert [text for text in (INSTALLED, FAILED, NOT_READY) if text in shown] == ([outcome] if outcome != LINK else [])
    assert (ASKED in shown) == person
    assert ("FETCHED https://github.com/brave/brave-browser/releases/latest/" in shown) == (answers[-1] == "y")
    assert ("STARTED" in shown) == (answers[-1] == "y" and broken not in ("download", "signature", "signer", "no signer"))
    assert (LINK in shown) == (outcome != INSTALLED)
    assert not list(tmp_path.glob("brave-setup-*"))

"""Setup for somebody at the keyboard: few words, one question at a time, and the same saved settings as always."""
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

import pytest

ROOT = Path(os.environ.get("NULLION_APP_REPO", Path(__file__).resolve().parents[1])).resolve()
SHELL = (ROOT / "install.sh").read_text(encoding="utf-8")
WINDOWS = (ROOT / "install.ps1").read_text(encoding="utf-8")
OLD_INSTALLER = ROOT / "tests" / "old_install.sh"   # Only there when somebody compares two versions.


def between(text, start, end):
    first = text.index(start)
    return text[first:text.index(end, first)]


def run_setup(home, answers, *, guided=False, source=SHELL, after=""):
    """The real questions and the real saving. Only downloads, the key and the sign-in page are left out."""
    nullion = home / ".nullion"
    (nullion / "venv" / "bin").mkdir(parents=True, exist_ok=True)
    (nullion / "logs").mkdir(exist_ok=True)
    python = nullion / "venv" / "bin" / "python"
    python.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    python.chmod(0o755)
    script = "\n".join((
        "set -euo pipefail",
        'PLATFORM=linux; NULLION_INSTALL_DIR="$HOME/.nullion"; NULLION_ENV_FILE="$NULLION_INSTALL_DIR/.env"',
        'NULLION_LOG_DIR="$NULLION_INSTALL_DIR/logs"; VENV_DIR="$NULLION_INSTALL_DIR/venv"; NULLION_WEB_PORT=8742',
        f'SOURCE_DIR="{ROOT}"; NULLION_KEY_STORAGE=local; NULLION_VERSION=test',
        between(source, "# ── colours", "# ── banner"),
        "install_playwright_runtime() { return 0; }; install_default_local_media_runtime() { return 0; }",
        "browser_installed() { return 0; }",
        "choose_key_storage() { return 0; }",
        'GUIDED=true; touch "$SETUP_LOG"' if guided else "",
        "trap setup_ended EXIT" if guided else "",
        between(source, "# Everything that an earlier setup saved", "initialize_key_storage\nlend_env_secrets")
        if "# Everything that an earlier setup saved" in source else "",
        "lend_env_secrets",
        between(source, "# ── Step 3: Capabilities", "# ── Step 4: Auto-start"),
        'echo "GO ON: ${EXTRAS:-} ${OPEN_AT:-}"',
        "SETUP_FINISHED=true",
        after,
    ))
    path = home / "setup-under-test.sh"
    path.write_text(script, encoding="utf-8")
    env = {"PATH": os.environ["PATH"], "HOME": str(home), "NULLION_HOME": str(nullion), "NULLION_INSTALLER_SMOKE": "true",
           "LANG": "C.UTF-8", "PYTHONPATH": str(ROOT / "src"), "NULLION_KEY_STORAGE": "local"}
    return subprocess.run(["bash", str(path)], input="".join(f"{answer}\n" for answer in answers), env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60)


def saved(home):
    """Every saved setting, also those that went into the encrypted file."""
    folder = home / ".nullion"
    lines = [line for line in (folder / ".env").read_text(encoding="utf-8").splitlines() if line and not line.startswith("#")]
    code = ("import sys; from nullion.env_secrets import load_secrets; "
            "print('\\n'.join(f'{k}={v}' for k, v in sorted(load_secrets(sys.argv[1]).items())))")
    if (folder / ".env.encrypted").exists():
        env = {**os.environ, "HOME": str(home), "NULLION_HOME": str(folder), "NULLION_KEY_STORAGE": "local"}
        lines += subprocess.run([sys.executable, "-c", code, str(folder / ".env")], env=env, check=True,
                                capture_output=True, text=True).stdout.splitlines()
    return [line.replace(str(home), "HOME") for line in lines]


def finished(result):
    assert result.returncode == 0, result.stdout[-3000:]
    return result.stdout


# Ollama needs no key. Chrome counts as installed here.
NEEDED = ["5", "", "2"]
SKIPPED = ["5", "5", "", "2", "2", "4", "n", "n"]


def test_stopping_after_what_is_needed_saves_the_same_as_skipping_the_rest(tmp_path):
    asked, short = tmp_path / "asked", tmp_path / "short"
    finished(run_setup(asked, SKIPPED))
    shown = finished(run_setup(short, [*NEEDED, ""], guided=True))
    assert saved(short) == saved(asked)
    assert "GO ON: false #setup" in shown
    assert "its own window" in shown and "https://www.nullion.ai/how-to/" in shown
    for later in ("Choose messaging apps", "Choose your search provider", "media tools", "checkpoint", "Gmail"):
        assert later not in shown


def test_going_on_step_by_step_saves_the_same_answers(tmp_path):
    asked, steps = tmp_path / "asked", tmp_path / "steps"
    slack = ["2", "xoxb-test", "xapp-test", "", ""]
    finished(run_setup(asked, [*slack, *NEEDED, "5", "4", "n", "n"]))
    finished(run_setup(steps, [*NEEDED, "2", *slack, "5", "4", "n"], guided=True))
    assert saved(steps) == saved(asked)


def test_enter_takes_the_suggestion_and_a_wrong_number_asks_again(tmp_path):
    shown = finished(run_setup(tmp_path, ["77", "5", "", "x", "", "3", "1"], guided=True))
    assert shown.count("Please enter a number from 1 to") == 3
    assert 'NULLION_BROWSER_PREFERRED="brave"' in saved(tmp_path)


def test_one_question_keeps_everything(tmp_path):
    finished(run_setup(tmp_path, ["2", "xoxb-test", "xapp-test", "", "", *NEEDED, "2", "4", "n", "n"]))
    before = saved(tmp_path)
    shown = finished(run_setup(tmp_path, [""], guided=True))
    assert saved(tmp_path) == before
    assert "Nullion already has settings on this computer." in shown
    assert "GO ON: false \n" in shown and "How would you like to go on?" not in shown


def test_a_setup_that_stopped_halfway_keeps_its_answers(tmp_path):
    stopped = run_setup(tmp_path, NEEDED[:2], guided=True)
    assert stopped.returncode != 0
    assert "Setup stopped before it was finished." in stopped.stdout
    assert "Answers you already gave are kept." in stopped.stdout
    shown = finished(run_setup(tmp_path, ["", "2", ""], guided=True))
    assert "Choose your AI provider" not in shown
    settings = saved(tmp_path)
    assert 'NULLION_MODEL_PROVIDER="ollama"' in settings and 'NULLION_BROWSER_PREFERRED="chrome"' in settings


def test_no_key_means_the_ai_comes_later_and_setup_asks_again(tmp_path):
    shown = finished(run_setup(tmp_path, ["2", "", "4", ""], guided=True))
    assert "You can connect your AI later in Nullion" in shown
    assert not any(line.startswith("NULLION_MODEL_PROVIDER=") for line in saved(tmp_path))
    assert "Choose your AI provider" in finished(run_setup(tmp_path, ["", *NEEDED[:2], ""], guided=True))


@pytest.mark.parametrize("provider", ["1", "3", "4", "6", "7", "8", "9", "10"])
def test_every_provider_without_a_key_comes_later(tmp_path, provider):
    answers = [provider, *(["1"] if provider == "1" else []), "", "4", ""]
    shown = finished(run_setup(tmp_path, answers, guided=True))
    assert "You can connect your AI later in Nullion" in shown and "Nullion suggests the model" not in shown
    assert not any(line.startswith(("NULLION_MODEL_PROVIDER=", "NULLION_MODEL=")) for line in saved(tmp_path))


def run_part(tmp_path, *lines, guided=True):
    """Some helpers of the installer, for somebody at the keyboard, with made-up programs in front."""
    programs = tmp_path / "programs"
    programs.mkdir(exist_ok=True)
    script = "\n".join((
        "set -euo pipefail", 'PLATFORM=linux; NULLION_INSTALL_DIR="$HOME/.nullion"; NULLION_ENV_FILE="$NULLION_INSTALL_DIR/.env"',
        'NULLION_LOG_DIR="$NULLION_INSTALL_DIR/logs"; VENV_DIR="$NULLION_INSTALL_DIR/venv"; mkdir -p "$NULLION_LOG_DIR"',
        between(SHELL, "# ── colours", "# ── banner"), f"GUIDED={str(guided).lower()}", *lines))
    return subprocess.run(["bash", "-c", script], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60,
                          env={"PATH": f"{programs}:{os.environ['PATH']}", "HOME": str(tmp_path), "LANG": "C.UTF-8"})


def program(tmp_path, name, text):
    path = tmp_path / "programs" / name
    path.parent.mkdir(exist_ok=True)
    path.write_text("#!/bin/sh\n" + text)
    path.chmod(0o755)


@pytest.mark.parametrize("damaged", ["no git", "broken git", "fine"])
@pytest.mark.parametrize("guided", [True, False])
def test_a_damaged_program_folder_is_replaced_and_nothing_else(tmp_path, damaged, guided):
    nullion = tmp_path / ".nullion"
    (nullion / "src").mkdir(parents=True)
    (nullion / "venv").mkdir()
    (nullion / "runtime.db").write_text("chats")
    (nullion / ".env").write_text("settings")
    git = ["git", "-C", str(nullion / "src"), "-c", "user.name=a", "-c", "user.email=a@b.test"]
    if damaged != "no git":
        subprocess.run([*git, "init", "-q"], check=True)
        subprocess.run([*git, "commit", "-q", "--allow-empty", "-m", "one"], check=True)
    if damaged == "broken git":
        (nullion / "src" / ".git" / "HEAD").write_text("nonsense")
    result = run_part(tmp_path, 'repair_source "$NULLION_INSTALL_DIR/src"; echo WENT ON', guided=guided)
    assert "WENT ON" in result.stdout, result.stdout
    replaced = guided and damaged != "fine"
    assert (nullion / "src").exists() is not replaced and (nullion / "venv").exists() is not replaced
    assert (nullion / "runtime.db").read_text() == "chats" and (nullion / ".env").read_text() == "settings"


@pytest.mark.skipif(shutil.which("pwsh") is None, reason="PowerShell Core not installed")
@pytest.mark.parametrize("damaged", ["no git", "broken git", "fine"])
def test_windows_replaces_a_damaged_program_folder_and_nothing_else(tmp_path, damaged):
    for name in ("src", "venv", "logs"):
        (tmp_path / name).mkdir()
    (tmp_path / "runtime.db").write_text("chats")
    git = ["git", "-C", str(tmp_path / "src"), "-c", "user.name=a", "-c", "user.email=a@b.test"]
    if damaged != "no git":
        subprocess.run([*git, "init", "-q"], check=True)
        subprocess.run([*git, "commit", "-q", "--allow-empty", "-m", "one"], check=True)
    if damaged == "broken git":
        (tmp_path / "src" / ".git" / "HEAD").write_text("nonsense")
    script = "\n".join((
        '$ErrorActionPreference = "Stop"', f'$NULLION_DIR = "{tmp_path}"; $NULLION_LOG_DIR = "{tmp_path}/logs"',
        f'$NULLION_VENV_DIR = "{tmp_path}/venv"',
        between(WINDOWS, "function Write-Ok     {", "# The window often closes"), "$GUIDED = $true",
        "function Stop-NullionProcesses {}",
        between(WINDOWS, "function Remove-PathIfExists {", "function Stop-NullionProcesses {"),
        between(WINDOWS, "function Repair-Source {", "function Backup-RuntimeBeforeInstall {"),
        f'Repair-Source "{tmp_path}/src"', '[Console]::WriteLine("WENT ON")'))
    result = subprocess.run(["pwsh", "-NoProfile", "-NonInteractive", "-Command", script], capture_output=True, text=True, timeout=60)
    assert "WENT ON" in result.stdout, result.stdout + result.stderr
    assert (tmp_path / "src").exists() is (tmp_path / "venv").exists() is (damaged == "fine")
    assert (tmp_path / "runtime.db").read_text() == "chats"


@pytest.mark.skipif(shutil.which("pwsh") is None, reason="PowerShell Core not installed")
@pytest.mark.parametrize("program_text, version", [
    ('echo "No Python at C:\\\\Python312" >&2; exit 103', ""), ("echo Python 3.12.4; exit 1", ""), ("echo Python 3.12.4", "Python 3.12.4"), (None, "")])
def test_windows_notices_a_python_that_no_longer_starts(tmp_path, program_text, version):
    if program_text:
        program(tmp_path, "python.exe", program_text + "\n")
    script = "\n".join((
        "Set-StrictMode -Version Latest", '$ErrorActionPreference = "Stop"',
        between(WINDOWS, "function Get-VenvPythonVersion {", "# The part of Nullion that only holds"),
        f'$version = Get-VenvPythonVersion "{tmp_path}/programs/python.exe"',
        '[Console]::WriteLine("<$version> $ErrorActionPreference")'))
    result = subprocess.run(["pwsh", "-NoProfile", "-NonInteractive", "-Command", script], capture_output=True, text=True, timeout=60)
    assert f"<{version}> Stop" in result.stdout, result.stdout + result.stderr


@pytest.mark.skipif(shutil.which("pwsh") is None, reason="PowerShell Core not installed")
@pytest.mark.parametrize("real, found", [("python3.12", "python3.12"), ("py", "py -3.12"), (None, "")])
def test_windows_passes_over_the_stand_in_for_python(tmp_path, real, found):
    for name in ("python3.13", "python3.12", "python3.11", "python3", "python"):
        program(tmp_path, name, "echo 'Python was not found' >&2; exit 9\n")
    program(tmp_path, "py", 'echo "No runtime installed that matches 3.13" >&2; exit 103\n')
    if real:
        program(tmp_path, real, '[ "$1" = --version ] || [ "$1" = -3.12 ] || { echo "nothing for 3.13" >&2; exit 103; }; echo Python 3.12.4\n')
    script = "\n".join((
        "Set-StrictMode -Version Latest", '$ErrorActionPreference = "Stop"',
        between(WINDOWS, "function Test-SupportedPythonVersionText {", "# Empty if this Python"),
        between(WINDOWS, "function Get-PythonExe {", "function Invoke-Python {"),
        '[Console]::WriteLine("<$(@(Get-PythonExe) -join \' \')> $ErrorActionPreference")'))
    pwsh = shutil.which("pwsh")
    result = subprocess.run([pwsh, "-NoProfile", "-NonInteractive", "-Command", script], capture_output=True, text=True, timeout=60,
                            env={**os.environ, "PATH": f"{tmp_path / 'programs'}:{os.environ['PATH']}"})
    assert f"<{found}> Stop" in result.stdout, result.stdout + result.stderr


def test_windows_powershell_survives_error_output_of_a_broken_python():
    """Only Windows PowerShell 5.1 stops there, so the text has to show it."""
    body = between(WINDOWS, "function Get-VenvPythonVersion {", "\n}\n")
    assert body.index('$ErrorActionPreference = "Continue"') < body.index("--version 2>&1")
    body = between(WINDOWS, "function Get-PythonExe {", "\n}\n")
    assert body.index('$ErrorActionPreference = "Continue"') < body.index("--version 2>&1")
    assert "$venvVersion = Get-VenvPythonVersion $VENV_PYTHON" in WINDOWS and "$venvVersion = & $VENV_PYTHON" not in WINDOWS


def run_windows_setup(home, answers, *, guided):
    """The real questions and the real saving of install.ps1, with the same parts left out as in run_setup."""
    nullion = home / ".nullion"
    (nullion / "logs").mkdir(parents=True, exist_ok=True)
    python = home / "python"
    python.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    python.chmod(0o755)
    listed = ", ".join(f"'{answer}'" for answer in answers)
    script = "\n".join((
        "Set-StrictMode -Version Latest", '$ErrorActionPreference = "Stop"',
        between(WINDOWS, "$NULLION_VERSION   =", "# banner"),
        f"$waiting = [System.Collections.Queue]@({listed})",
        "function Read-Host { param($Prompt, [switch]$AsSecureString)",
        '    Write-Host "ASKED $Prompt"; if ($waiting.Count -eq 0) { throw "nobody answered: $Prompt" }',
        "    $answer = [string]$waiting.Dequeue(); if (-not $AsSecureString) { return $answer }",
        "    if ($answer) { return (ConvertTo-SecureString $answer -AsPlainText -Force) }; return (New-Object System.Security.SecureString) }",
        'function Choose-KeyStorage { return "local" }; function Initialize-KeyStorage { param($Storage) }',
        "function Test-BrowserInstalled { param($Browser) return $true }; function Install-PlaywrightRuntime { return $true }",
        f"$GUIDED = ${guided}; function Test-PersonCanAnswer {{ return ${guided} }}",
        f'$SOURCE_DIR = "{ROOT}"; $VENV_PYTHON = "{python}"',
        between(WINDOWS, "# Everything that an earlier setup saved", "# Step 4: Auto-start"),
        'Write-Host "GO ON: $EXTRAS $OPEN_AT"'))
    path = home / "setup-under-test.ps1"
    path.write_text(script, encoding="utf-8")
    env = {"PATH": os.environ["PATH"], "HOME": str(home), "USERPROFILE": str(home), "NULLION_HOME": str(nullion), "LANG": "C.UTF-8",
           "PYTHONPATH": str(ROOT / "src"), "NULLION_KEY_STORAGE": "local", "NULLION_INSTALLER_NO_SELF_REFRESH": "true",
           "TEMP": str(home), "USERNAME": "tester", "DOTNET_SYSTEM_GLOBALIZATION_INVARIANT": "1"}
    # Nullion reads keys only from a file that nobody else can read, and PowerShell sets no such rights on Linux.
    return subprocess.run(["pwsh", "-NoProfile", "-NonInteractive", "-File", str(path)], env=env, umask=0o077,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120)


@pytest.mark.skipif(shutil.which("pwsh") is None, reason="PowerShell Core not installed")
def test_windows_asks_little_and_saves_the_same_as_skipping_the_rest(tmp_path):
    asked, short = tmp_path / "asked", tmp_path / "short"
    finished(run_windows_setup(asked, SKIPPED, guided=False))
    shown = finished(run_windows_setup(short, [*NEEDED, ""], guided=True))
    assert shown.count("ASKED") == 4 and "GO ON: False #setup" in shown
    assert "Continue in the Nullion UI" in shown and "checkpoint" not in shown
    before = saved(short)
    assert before == saved(asked) and 'NULLION_BROWSER_PREFERRED="chrome"' in before
    # Another install on top keeps everything after one Enter.
    kept = finished(run_windows_setup(short, [""], guided=True))
    assert kept.count("ASKED") == 1 and saved(short) == before
    assert (short / ".nullion" / ".env.encrypted").is_file() and "ollama-local" not in (short / ".nullion" / ".env").read_text()


@pytest.mark.skipif(shutil.which("pwsh") is None, reason="PowerShell Core not installed")
@pytest.mark.parametrize("answer, readable", [("exit 1", True), ("echo 2 secrets are readable", True), ("echo 0 secrets are readable", False)])
def test_windows_goes_on_when_the_keys_cannot_be_counted(tmp_path, answer, readable):
    program(tmp_path, "python", answer + "\n")
    line = between(WINDOWS, "$script:EnvSecretsReadableBefore = -not", "\n")
    script = f"""Set-StrictMode -Version Latest; $ErrorActionPreference = "Stop"
$VENV_PYTHON = "{tmp_path}/programs/python"; $NULLION_ENV_FILE = "x"
{line}
[Console]::WriteLine("<$script:EnvSecretsReadableBefore>")"""
    result = subprocess.run(["pwsh", "-NoProfile", "-NonInteractive", "-Command", script], capture_output=True, text=True, timeout=60)
    assert f"<{readable}>" in result.stdout, result.stdout + result.stderr


@pytest.mark.skipif(shutil.which("pwsh") is None, reason="PowerShell Core not installed")
def test_windows_without_a_key_connects_the_ai_later(tmp_path):
    shown = finished(run_windows_setup(tmp_path, ["4", "", "4", ""], guided=True))
    assert "You can connect your AI later in Nullion" in shown
    assert not any(line.startswith("NULLION_MODEL_PROVIDER=") for line in saved(tmp_path))


def test_a_new_mac_hears_about_apples_tools(tmp_path):
    program(tmp_path, "xcode-select", '[ "$1" = --install ]')
    stand_in = 'PLATFORM=macos; command() { if [[ "$1" == -v ]]; then echo "/usr/bin/$2"; else builtin command "$@"; fi; }'
    result = run_part(tmp_path, stand_in, "trap setup_ended EXIT", "ensure_git; echo WENT ON")
    assert result.returncode == 1 and "WENT ON" not in result.stdout
    assert "Apple's free developer tools" in result.stdout and "Click Install" in result.stdout
    assert "online" not in result.stdout and "Setup stopped before it was finished." in result.stdout
    program(tmp_path, "xcode-select", "exit 0")
    assert "WENT ON" in run_part(tmp_path, stand_in, "ensure_git; echo WENT ON").stdout


@pytest.mark.parametrize("answer, works", [("exit 0", True), ("echo 'Failed to connect to bus' >&2; exit 1", False)])
def test_a_system_without_user_services_is_noticed(tmp_path, answer, works):
    program(tmp_path, "systemctl", answer + "\n")
    program(tmp_path, "loginctl", "exit 1\n")
    result = run_part(tmp_path, "if user_services_work; then echo WORKS; else echo MISSING; fi")
    assert result.stdout == ("WORKS\n" if works else "MISSING\n")
    start = SHELL[SHELL.index("# ── Step 4: Auto-start"):]
    assert start.index("if ! user_services_work; then") < start.index("systemctl --user daemon-reload")


def test_package_programs_ask_nothing_that_nobody_sees(tmp_path):
    program(tmp_path, "sudo", 'exec "$@"\n')
    program(tmp_path, "apt-get", 'echo "$DEBIAN_FRONTEND $NEEDRESTART_MODE"; if read -r line; then echo "read $line"; fi; exit 3\n')
    result = run_part(tmp_path, 'as_admin apt-get install -y git || echo "CODE $?"')
    log = (tmp_path / ".nullion" / "logs" / "setup.log").read_text()
    assert "CODE 3" in result.stdout and "noninteractive a\n" in log and "read " not in log


def test_failures_are_said_on_the_screen(tmp_path):
    """The details are in the log, but nobody reads it unless they know that something failed."""
    program(tmp_path, "sudo", "exit 1\n")
    tools = run_part(tmp_path, "command_exists() { [[ $1 == apt-get ]]; }", "install_default_local_media_runtime")
    assert "couldn't be installed. Everything else works." in tools.stdout, tools.stdout
    keys = run_part(tmp_path, "env_secrets() { return 1; }", "encrypt_env_secrets")
    assert "couldn't be encrypted" in keys.stdout
    (tmp_path / ".nullion" / "runtime.db").write_text("x")
    (tmp_path / "source" / "src" / "nullion").mkdir(parents=True)
    (tmp_path / "source" / "src" / "nullion" / "runtime_database_backup.py").write_text("raise SystemExit(1)")
    backup = run_part(tmp_path, f'PYTHON="{sys.executable}"', f'backup_runtime_before_install "{tmp_path}/source"')
    assert backup.returncode == 0 and "No safety copy of your chats" in backup.stdout
    for text in ("No safety copy of your chats could be saved", "Setup stops here, because Nullion needs that browser"):
        assert text in SHELL and text in WINDOWS
    assert "Nullion works, but may not open" not in SHELL + WINDOWS


@pytest.mark.skipif(not OLD_INSTALLER.is_file(), reason="needs another version to compare with")
@pytest.mark.parametrize("answers", [
    SKIPPED,
    ["5", "5", "", "2", "2", "4", "y"],
    ["5", "1", "1", "sk-test-key", "", "3", "1", "search-key", "4", "n", "n"],
    ["5", "2", "sk-ant-test", "other-model", "1", "4", "search-key", "4", "n", "n"],
    ["5", "4", "gemini-key", "", "4", "5", "4", "n", "n"],
    ["5", "11", "http://localhost:1234/v1", "local-model", "n", "", "", "search-key", "", "n", "n"],
    ["1", "1234567890:ABCdefGHIjklMNOpqrSTUvwx", "123456", "", "2", "2", "4", "n", "n"],
    ["3", "discord-token", "42", "5", "", "2", "2", "4", "n", "n"],
    ["4", "5", "", "2", "2", "3", "https://mail.example.test", "token", "n", "n"],
], ids=["skip", "media", "openai", "anthropic", "gemini", "custom", "telegram", "discord", "phone"])
def test_a_run_without_a_person_is_the_same_as_before(tmp_path, answers):
    old, new = tmp_path / "old", tmp_path / "new"
    first = run_setup(old, answers, source=OLD_INSTALLER.read_text(encoding="utf-8"))
    second = run_setup(new, answers)
    assert first.returncode == second.returncode, first.stdout[-2000:] + second.stdout[-2000:]
    assert saved(new) == saved(old)
    # The questions come in the same order, too.
    questions = re.compile(r"Found existing|Use existing|Enter a|You can connect|checkpoint saved|Skipped")
    asked = [[line.replace(str(home), "HOME") for line in run.stdout.splitlines() if questions.search(line)]
             for home, run in ((old, first), (new, second))]
    assert asked[0] and asked[1] == asked[0]
    # Another install on top keeps it.
    kept = run_setup(new, ["y"] * 12)
    assert run_setup(old, ["y"] * 12, source=OLD_INSTALLER.read_text(encoding="utf-8")).returncode == kept.returncode
    assert saved(new) == saved(old)


def test_both_installers_say_the_same():
    shell = re.sub(r"\s+", " ", SHELL)
    windows = re.sub(r"\s+", " ", WINDOWS)
    for sentence in (
        "Welcome to Nullion", "If you're not sure, press Enter to take the suggested answer.",
        "After that, you continue in the Nullion UI. It opens in its own window,", "Continue in the Nullion UI",
        "This can take several minutes. You don't need to do anything.",
        "Nullion already has settings on this computer.", "Keep all of them?",
        "Nullion itself is free. The AI you choose may cost money or need a subscription.",
        "Which browser should Nullion use?", "That's all Nullion needs.", "How would you like to go on?",
        "It opens in its own window. Everything else is a few clicks there, any time",
        "Start Nullion when you log in?", "Nullion is ready", "Setup stopped before it was finished.",
        "Run the same command again. Answers you already gave are kept.",
    ):
        assert sentence in shell, sentence
        assert sentence in windows, sentence


def test_every_password_prompt_says_what_it_is_for():
    """The details go into a file, so nobody would know why the computer asks."""
    for part in re.findall(r"\nensure_git\(\) \{.*?\n\}\n|\ninstall_default_local_media_runtime\(\) \{.*?\n\}\n", SHELL, re.S):
        if "as_admin" in part:
            assert part.index("may ask for your password") < part.index("as_admin ")
    python = between(SHELL, "# ── Step 1: Python", "# ── Step 2: Install Nullion")
    assert python.index("may ask for your password") < python.index("as_admin ")


def test_windows_never_deletes_chats_with_enter():
    for name in ("Invoke-ExistingInstallFreshResetOffer", "Invoke-FreshResetAfterInstallFailure"):
        body = between(WINDOWS, f"function {name} {{", "\n}\n")
        guided = body[body.index("if ($GUIDED)"):]
        guided = guided[:guided.index("} else {\n")]
        assert "also your chats" in guided and "Confirm-PromptDefaultYes" not in guided

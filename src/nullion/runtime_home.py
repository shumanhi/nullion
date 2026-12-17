"""Installation paths shared by desktop services and browser state."""
from __future__ import annotations

import shutil
import os
from pathlib import Path


def nullion_runtime_home() -> Path:
    for key in ("NULLION_HOME", "NULLION_ENV_FILE", "NULLION_DATA_DIR",
                "NULLION_CHECKPOINT_PATH", "NULLION_CHECKPOINT"):
        value = os.environ.get(key, "").strip()
        if value:
            path = Path(value).expanduser()
            return path if key in {"NULLION_HOME", "NULLION_DATA_DIR"} else path.parent
    return Path.home() / ".nullion"


def check_installation(home: Path) -> None:
    """Validate process ownership before changing launch agents or browser state."""
    env_file = os.environ.get("NULLION_ENV_FILE", "").strip()
    if env_file:
        parent = Path(env_file).expanduser().parent
        if parent.name in {".nullion", ".nullion-test", ".nullion-stage"} and parent.resolve() != home.resolve():
            raise RuntimeError("Nullion environment file belongs to a different installation.")
    if os.environ.get("NULLION_HOME") and nullion_runtime_home().resolve() != home.resolve():
        raise RuntimeError("Conflicting Nullion installation paths.")
    service = os.environ.get("XPC_SERVICE_NAME", "")
    if service.startswith(("com.nullion.", "ai.nullion.")):
        prefix = service.split(".")[2:-1]
        if prefix != launchd_namespace(home).split(".")[:-1]:
            raise RuntimeError("Running service belongs to a different Nullion installation.")


def launchd_namespace(home: Path) -> str:
    return {".nullion-stage": "stage.", ".nullion-test": "test."}.get(home.name, "")


def integer_setting(name: str, default: int, *, minimum: int = 0) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return max(minimum, value)


def feature_enabled(name: str, *, default: bool = True) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off"}


def default_credentials_path() -> Path:
    configured_home = os.environ.get("NULLION_HOME")
    if configured_home and configured_home.strip():
        return Path(configured_home).expanduser() / "credentials.json"
    return Path.home() / ".nullion" / "credentials.json"


def which_local_tool(name: str) -> str:
    if shutil.which(name):
        return name
    if getattr(shutil.which, "__module__", "shutil") != "shutil":
        return ""
    for prefix in ("/opt/homebrew/bin", "/usr/local/bin"):
        candidate = Path(prefix) / name
        if candidate.exists() and os.access(candidate, os.X_OK):
            return str(candidate)
    return ""

"""Migration step of the v0.12.0 updater, copied unchanged from that release."""
import json
import os
import subprocess
import sys
from pathlib import Path


def _src_dir() -> Path:
    return Path(os.environ["NULLION_SRC_DIR"])


def fresh_post_update_migrations(
    *,
    env_path: str | Path | None = None,
    checkpoint_path: str | Path | None = None,
    install_dir: str | Path | None = None,
    overwrite_env_credentials: bool = False,
) -> dict[str, object]:
    """Run post-update migrations from the freshly installed package."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import json, sys\n"
                "from nullion.updater import run_post_update_migrations\n"
                "env_path = sys.argv[1] or None\n"
                "checkpoint_path = sys.argv[2] or None\n"
                "install_dir = sys.argv[3] or None\n"
                "overwrite_env_credentials = sys.argv[4].lower() in {'1', 'true', 'yes'}\n"
                "print(json.dumps(run_post_update_migrations(\n"
                "    env_path=env_path,\n"
                "    checkpoint_path=checkpoint_path,\n"
                "    install_dir=install_dir,\n"
                "    overwrite_env_credentials=overwrite_env_credentials,\n"
                "), sort_keys=True))\n"
            ),
            "" if env_path is None else str(env_path),
            "" if checkpoint_path is None else str(checkpoint_path),
            "" if install_dir is None else str(install_dir),
            "true" if overwrite_env_credentials else "false",
        ],
        capture_output=True,
        text=True,
        timeout=45,
        cwd=_src_dir(),
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        raise RuntimeError(detail or "post-update migration failed")
    try:
        payload = json.loads(result.stdout.strip().splitlines()[-1])
    except Exception as exc:
        raise RuntimeError(f"post-update migration returned invalid output: {result.stdout.strip()}") from exc
    return payload if isinstance(payload, dict) else {"warnings": ["migration returned non-object payload"]}

"""Install the adaptive browser worker and prepare its local Chromium extension."""
from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile

STAGEHAND_VERSION = "4.5.0"
# An extension identity key is public. Its fixed ID permits a single DevTools
# WebSocket origin on every platform, even when Nullion is installed elsewhere.
EXTENSION_PUBLIC_KEY = "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAxiwFQPfBvCvrthP3L5fUdYu0+LV5iTfclZK9NR5JOiiHgKmNUp+sirVWfJn/9Q3kvE+X6Oin6EDxP7v2RdZ05vBBivZoCfwvmXmrNHnz6EBW5GatHfnTAl6cCHYvqTfz9GIX9RoYUL1ir3LAYumR4+brnyoSqIesMUC8XzWva24fTsvQa4P96pw0JdyY1L/dJcKxZEImehiUEQHxf2iuNBB24zmXxvf2lYjb9uyqgbpRkUHRkPG7uYgXaY6AmHsA46cCoMpmx0n/1Kvs8xzgswwX+tnGDGCykNgbMvYdpO4hvQ+nblLfhrROm5Z8XjAoFMqbZYmWETtD2x7CaqDatQIDAQAB"
EXTENSION_ID = hashlib.sha256(base64.b64decode(EXTENSION_PUBLIC_KEY)).hexdigest()[:32].translate(
    str.maketrans("0123456789abcdef", "abcdefghijklmnop"))


def worker_python(home: Path) -> Path:
    return home / "stagehand-venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")


def extension_directory(home: Path) -> Path:
    return home / "browser-extensions" / f"stagehand-{STAGEHAND_VERSION}"


def prepare_extension(home: Path) -> Path:
    from stagehand import get_extension_archive

    destination = extension_directory(home).resolve()
    if (destination / "manifest.json").is_file():
        return destination
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as scratch:
        root = Path(scratch)
        with zipfile.ZipFile(io.BytesIO(get_extension_archive())) as archive:
            archive.extractall(root)
        manifest, = root.rglob("manifest.json")
        content = json.loads(manifest.read_text(encoding="utf-8"))
        content["key"] = EXTENSION_PUBLIC_KEY
        manifest.write_text(json.dumps(content), encoding="utf-8")
        try:
            manifest.parent.rename(destination)
        except FileExistsError:
            if not (destination / "manifest.json").is_file():
                raise
    return destination


def browser_launch_flags(home: Path) -> list[str]:
    extension = extension_directory(home).resolve()
    if not (extension / "manifest.json").is_file():
        return []
    return [
        "--remote-debugging-address=127.0.0.1",
        "--enable-unsafe-extension-debugging",
        f"--remote-allow-origins=chrome-extension://{EXTENSION_ID}",
        f"--load-extension={extension}",
    ]


def install_worker(home: Path) -> Path:
    python = worker_python(home)
    if not python.is_file():
        subprocess.run([sys.executable, "-m", "venv", str(python.parent.parent)], check=True, timeout=120)
    subprocess.run([str(python), "-m", "pip", "install", "--disable-pip-version-check", "--quiet",
                    f"stagehand=={STAGEHAND_VERSION}", "playwright>=1.59,<2"], check=True, timeout=600)
    subprocess.run([str(python), "-m", "pip", "check"], check=True, timeout=60)
    subprocess.run([str(python), "-m", "playwright", "install", "chromium"], check=True, timeout=600)
    subprocess.run([str(python), __file__, "--home", str(home), "--prepare-extension"], check=True, timeout=60)
    return python


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--home", required=True, type=Path)
    parser.add_argument("--prepare-extension", action="store_true")
    args = parser.parse_args()
    home = args.home.expanduser().resolve()
    print(prepare_extension(home) if args.prepare_extension else install_worker(home))


if __name__ == "__main__":
    main()

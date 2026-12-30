#!/usr/bin/env python3
"""Write the exact version of every library, also of those that come along, into pyproject.toml.

The installers, `/update` and the released updaters read only that list, so there is no separate lock file.
Run it after a change of requirements.in: versions that still fit stay. `--upgrade` moves all of them,
`--upgrade-package NAME` one. The result holds for every system and Python version that Nullion supports.
Run all tests with exactly these versions before a release. Needs `uv`.
"""
from __future__ import annotations

from pathlib import Path
import re
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
LIST = re.compile(r"(?<=^dependencies = \[\n).*?(?=^\]$)", re.MULTILINE | re.DOTALL)


def main(options: list[str]) -> None:
    project = ROOT / "pyproject.toml"
    text = project.read_text(encoding="utf-8")
    with tempfile.TemporaryDirectory() as folder:
        locked = Path(folder) / "locked.txt"
        locked.write_text("\n".join(re.findall(r'^  "(.+)",$', LIST.search(text)[0], re.MULTILINE)), encoding="utf-8")
        subprocess.run(["uv", "pip", "compile", "requirements.in", "--universal", "--python-version", "3.11",
                        "--fork-strategy", "fewest", "--no-strip-extras", "--no-header", "--no-annotate", "--quiet",
                        "--output-file", str(locked), *options], cwd=ROOT, check=True, stdout=subprocess.DEVNULL)
        lines = locked.read_text(encoding="utf-8").splitlines()
    project.write_text(LIST.sub(lambda _: "".join(f'  "{line}",\n' for line in lines), text), encoding="utf-8")


if __name__ == "__main__":
    main(sys.argv[1:])

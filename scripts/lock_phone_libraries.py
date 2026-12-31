#!/usr/bin/env python3
"""Write the exact packages of the phone connection, with their checksums, into src/nullion/phone_libraries.json.

Every Nullion fetches them at its first start, see phone_libraries.py. They are not in requirements.in,
because aiortc asks for a large video package that the phone app doesn't use. After a change of a version here, run this,
look at what aiortc and aioice ask for, and run tests/e2e/phone.
"""
from __future__ import annotations

import json
from pathlib import Path
import urllib.request

VERSIONS = {"aiortc": "1.18.1", "aioice": "0.15.1", "pylibsrtp": "1.2.0", "google-crc32c": "1.9.1", "ifaddr": "0.2.0",
            "dnspython": "2.9.2"}
PYTHONS = {"py3", "cp311", "cp312", "cp313"}
TARGET = Path(__file__).resolve().parents[1] / "src" / "nullion" / "phone_libraries.json"


def main() -> None:
    packages = {}
    for name, version in VERSIONS.items():
        with urllib.request.urlopen(f"https://pypi.org/pypi/{name}/{version}/json") as reply:
            files = json.load(reply)["urls"]
        packages[name] = [{"file": file["filename"], "url": file["url"], "size": file["size"], "sha256": file["digests"]["sha256"]}
                          for file in files if file["packagetype"] == "bdist_wheel" and file["filename"].split("-")[2] in PYTHONS]
    TARGET.write_text(json.dumps(packages, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

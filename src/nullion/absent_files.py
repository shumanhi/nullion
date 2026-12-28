"""The one way a receipt says that a file isn't there.

A missing file is often the whole answer, such as "no list from last week yet". An error text can't prove that, because it
differs by program and language. So our own code looks, and only this field of a receipt may prove it.
"""

from __future__ import annotations

import os
from pathlib import Path

FIELD = "absent_files"
_PROOF = ("Our own check found nothing at these paths. If the goal only asks whether a file is there, or what is in it if it is, "
          "this answers it: close the goal as verified and cite /absent_files/0 with that path. If the goal needs the content, it stays open.")


def is_absent(path):
    """Whether nothing stands at this path. A place we may not look at, or a broken link, is not absent."""
    try:
        os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return True
    except (OSError, ValueError):
        return False
    return False


def absent_files_receipt(paths, *, look_at=None):
    """The receipt field for those of these paths where nothing is, or nothing at all.

    `look_at` is where a file really is that the reader knows by another path.
    """
    missing = [str(path) for path in dict.fromkeys(paths) if is_absent(look_at or path)]
    return {FIELD: missing, "absent_files_note": _PROOF} if missing else {}


def absent_after_command(command, cwd):
    """The files that a command which only reads names, but that aren't there."""
    from nullion.tool_boundaries import read_only_targets

    try:
        targets = read_only_targets(command) or ()
    except ValueError:
        return {}
    return absent_files_receipt(Path(cwd or "", target) for target in targets if cwd or os.path.isabs(target))


def proves_absence(result, pointer):
    """Whether this reference names a file that our check did not find, on the receipt of a tool that looks at files."""
    return (result.tool_name in {"terminal_exec", "file_read"} and isinstance(result.output, dict)
            and pointer in {f"/{FIELD}/{index}" for index in range(len(result.output.get(FIELD) or ()))})

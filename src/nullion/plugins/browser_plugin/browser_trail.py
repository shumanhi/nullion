"""What a browser task has already tried. The model sees one page at a time, so without this it repeats itself."""
from __future__ import annotations

from hashlib import blake2b

STEPS_SHOWN = 24
NAME_SHOWN = 80
MISSING_SHOWN = 3


def _view(capture):
    """What a page shows, without IDs that are new on every opening of the same menu."""
    rows = sorted(repr([row.get(key) for key in ("kind", "name", "checked", "expanded", "active")]) for row in capture["actions"])
    fields = [repr([row.get(key) for key in ("label", "value", "checked", "selected")]) for row in capture.get("controls", ())]
    return blake2b(repr((capture["url"], capture["text"], rows, fields)).encode("utf-8", "replace"), digest_size=12).digest()


class Trail:
    """The steps in order, each with what became of it. A view that comes back names the step that showed it before."""
    def __init__(self, capture):
        self.steps: list[dict[str, object]] = []
        self._first_shown = {_view(capture): 0}

    def add(self, step, control, before, after, *, failed=False, changed=True, choice=None, read_on=None):
        kind, name = control or ("", "")
        row = {"step": len(self.steps) + 1, "did": step.method, "on": str(name)[:NAME_SHOWN]}
        if kind:
            row["kind"] = kind
        if step.arguments:
            row["with"] = str(step.arguments[0])[:80]
        if choice and "field" in choice:
            row["typed_into"] = str(choice["field"])[:NAME_SHOWN]
        if choice and choice.get("picked"):
            row["picked"] = str(choice["picked"])[:120]
        elif choice and choice["status"] not in {"accepted_typed_text", "typed_in_opened_field"}:
            row["picked"] = None
        if read_on and changed and not failed and len(str(name)) > NAME_SHOWN:
            row["read_on"] = read_on
        view = _view(after)
        if failed:
            row["result"] = "did_not_run"
        elif not changed:
            row["result"] = "nothing_changed"
        elif (earlier := self._first_shown.get(view)) is not None:
            row["result"] = "back_to_the_start" if earlier == 0 else f"same_view_as_after_step_{earlier}"
        elif after["url"] != before["url"]:
            row["result"], row["page"] = "another_page", str(after.get("title") or "")[:80]
        else:
            row["result"] = "page_changed"
        self._first_shown.setdefault(view, row["step"])
        self.steps.append(row)

    def reported(self, kept, sources, missing):
        """Note a report that added something, in its place between the steps, and what it still named as missing."""
        self.steps.append({"step": len(self.steps) + 1, "did": "report", "facts_kept": kept, "source_ids": sorted(sources),
                           **({"still_missing": [str(text)[:160] for text in missing[:MISSING_SHOWN]]} if missing else {})})

    def shown(self):
        if not self.steps:
            return {}
        return {"your_steps_so_far": {"steps": self.steps[-STEPS_SHOWN:], "note": (
            "What you already did in this task. A step whose result is the same view as before brought nothing new: "
            "do not repeat it or undo it again. Report what that view shows, or try something that is not in this list."
            + (" What a report gave is kept with its details, so the next one only adds to it. Name an item again only for a detail "
               "that is new, or under another date or choice. A report without observations is fine when there is nothing new."
               if any(row["did"] == "report" for row in self.steps[-STEPS_SHOWN:]) else "")
            + (" A step with read_on chose a row that says more than its name here, such as times or a price. If the task asks for "
               "it, look at that source_id and report it from there, because the page that opened may not repeat it."
               if any("read_on" in row for row in self.steps[-STEPS_SHOWN:]) else ""))}}

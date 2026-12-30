import ast
import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("check_unset_names", ROOT / "scripts/check_unset_names.py")
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


def hits(source):
    return set(checker.Function(ast.parse(source).body[0]).hits)


def test_no_function_reads_a_name_that_may_not_be_set():
    """A new hit is a possible crash. Set the name first, or list it once it is clear that it can't happen."""
    assert checker.new_hits(ROOT / "src/nullion") == []


def test_a_name_that_only_one_way_sets_is_found():
    assert hits("def f(rows):\n for row in rows:\n  if row:\n   last = row\n return last") == {"last"}
    assert hits("def f(a):\n if a and (b := a.b):\n  return b\n return b") == {"b"}


def test_names_that_every_way_sets_are_left_alone():
    assert not hits("def f(a):\n if a:\n  b = 1\n else:\n  raise ValueError\n return b")
    assert not hits("def f(a):\n if not a or not (b := a.b):\n  return None\n return b")
    assert not hits("def f(a):\n while True:\n  b = a()\n  if b:\n   break\n return b")


def test_every_name_is_imported_or_set():
    """Moved code that lost its import only fails once somebody's request gets there."""
    assert checker.all_unknown_names(ROOT / "src/nullion") == []
    assert checker.unknown_names("def f(a):\n return gone(a)", "x.py") == ["x.py:f gone"]
    assert not checker.unknown_names("import re\ndef f(a):\n global b\n b = len(a)\ndef g():\n return re, b, f")

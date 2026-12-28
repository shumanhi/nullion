"""Prepare a program for the sandbox, and reject one that calls the host functions wrongly before any of it runs.

Monty's bundled checker reads the whole program and knows less than the sandbox
does: it refuses a top-level ``return``, for example. So only two mistakes may
block: a ``call_tool`` style call with the wrong arguments, and reading a receipt
as an object (``receipt.output``). Every other finding is left to the program.
"""
from __future__ import annotations

import ast
import json

_STUB = '''
from typing import Any, TypedDict
class Receipt(TypedDict, total=False):
    status: str
def call_tool(name: Any, arguments: Any, *, on_error: Any = "stop") -> Receipt: ...
def call_tools(calls: Any, *, on_error: Any = "stop") -> list[Receipt]: ...
def describe_tool(name: Any) -> Any: ...
def describe_module(name: Any) -> Any: ...
'''
CHECKER_OPTIONS = {'type_check': True, 'type_check_stubs': _STUB, 'type_check_format': 'jsonlines'}
_SIGNATURE_RULES = {'missing-argument', 'unknown-argument', 'too-many-positional-arguments', 'parameter-already-assigned'}
_HOST_FUNCTIONS = tuple(f'`{name}`' for name in ('call_tool', 'call_tools', 'describe_tool', 'describe_module'))


def for_sandbox(code):
    """The same program with `next(x for x in y)` as `next(iter(...))`.

    The sandbox turns a generator expression into a list, and `next` refuses a list. The lines stay where they are.
    """
    try:
        nodes = list(ast.walk(ast.parse(code)))
    except (SyntaxError, ValueError, RecursionError):
        return code
    if any(isinstance(node, ast.Name) and node.id in {'next', 'iter'} and not isinstance(node.ctx, ast.Load)
           or getattr(node, 'name', None) in {'next', 'iter'} or isinstance(node, ast.arg) and node.arg in {'next', 'iter'}
           for node in nodes):
        return code  # The program has a function of its own under this name.
    lines = code.encode().splitlines(keepends=True)
    starts = [0]
    for line in lines:
        starts.append(starts[-1] + len(line))
    changes = []
    for node in nodes:
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'next'
                and node.args and isinstance(found := node.args[0], ast.GeneratorExp)):
            # As the only argument, a generator expression shares the brackets of the call.
            alone = (found.end_lineno, found.end_col_offset) == (node.end_lineno, node.end_col_offset)
            changes += [(starts[found.lineno - 1] + found.col_offset, b'(iter' if alone else b'iter'),
                        *([(starts[found.end_lineno - 1] + found.end_col_offset, b')')] if alone else [])]
    source = b''.join(lines)
    for place, text in sorted(changes, reverse=True):
        source = source[:place] + text + source[place:]
    return source.decode()


def blocking_problems(error, code):
    """Keep sure mistakes. Unreadable findings and self-handled errors never block."""
    try:
        if any(isinstance(node, (ast.Try, ast.TryStar)) for node in ast.walk(ast.parse(code))):
            return []  # The program may expect this very failure.
    except (SyntaxError, ValueError, RecursionError):
        return []
    problems = []
    for line in str(error).splitlines():
        try:
            row = json.loads(line)
            rule, message, at = row['code'], row['message'], row['location']['row']
        except (ValueError, KeyError, TypeError):
            continue
        if (rule in _SIGNATURE_RULES and any(name in message for name in _HOST_FUNCTIONS)
                or rule == 'unresolved-attribute' and 'type `Receipt`' in message):
            problems.append({'line': at, 'message': message})
    return problems[:8]

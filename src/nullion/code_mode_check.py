"""Reject a program that calls the host functions wrongly before any of it runs.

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

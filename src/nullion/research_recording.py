"""Private, encrypted recordings for offline public research replay. Never part of chat history."""
from __future__ import annotations

import hashlib
import json
import logging
import os
from pathlib import Path
import re
import tempfile
import time
import zlib

from .runtime_home import check_installation, nullion_runtime_home


def recording_home():
    """An explicit opt-in is mandatory outside the dedicated stage installation."""
    raw = os.environ.get('NULLION_RESEARCH_RECORDING')
    if raw is not None and raw != '1':
        return None
    home = nullion_runtime_home()
    if raw is None and home != Path.home() / '.nullion-stage':
        return None
    if home.is_symlink() or home.resolve() != home.absolute():
        return None
    check_installation(home)
    return home / '.research-replay'


def _cipher(root):
    from cryptography.fernet import Fernet
    from .secure_storage import load_or_create_fernet_key

    key = root / 'replay.key'
    if key.is_symlink():
        raise ValueError('Unsafe replay key')
    return Fernet(load_or_create_fernet_key(key, storage='local'))


_READERS = {'web_search', 'browser_read_pages', 'browser_discover_urls'}


def _public_results(results):
    from .agent_turn.destinations import _publication_scope, _public_source_scope_ready
    from .code_mode import completed_read_program
    from .retained_work_context import INSPECT_TOOL, inspection_uses_only

    scope = _publication_scope(results) or {}
    if not _public_source_scope_ready(scope) or scope.get('evidence_policy') != 'fresh':
        return False
    reads = {(r.invocation_id, r.tool_name) for r in results
             if r.tool_name in _READERS and r.status == 'completed' and not r.error}
    for result in results:
        if result.tool_name == 'request_tool_scope':
            if not _public_source_scope_ready(result.output or {}):
                return False
        elif result.tool_name == INSPECT_TOOL:
            if (result.status != 'completed' or result.error or not isinstance(result.output, dict)
                    or result.output.get('result_kind') != 'retained_evidence_inspection'
                    or result.output.get('request_errors')
                    or not inspection_uses_only(result.output, {identity for identity, _ in reads})):
                return False
        elif result.tool_name == 'code_mode':
            output = result.output or {}
            operations = output.get('operations')
            if output.get('host_calls') or output.get('failures'):
                return False
            # A rejected program never ran. The retry still belongs to the same public turn.
            if (result.status == 'failed' and output.get('reason') == 'invalid_tool_arguments'
                    and output.get('executed') is False and output.get('executed_calls') == 0
                    and operations == [] and output.get('value') is None and not output.get('native_observations')):
                continue
            if (result.status != 'completed' or result.error or not completed_read_program(operations)
                    or any((op.get('invocation_id'), op.get('tool_name')) not in reads for op in operations)):
                return False
        elif result.tool_name not in _READERS:
            return False
    return True


def _public_research(plan):
    """Whether a proposed scope only reads public pages."""
    def names(key):
        value = plan.get(key) or ()
        return set(value) if isinstance(value, (list, tuple)) and all(isinstance(name, str) for name in value) else {None}

    used, tools = names('capabilities'), names('tool_names')
    return (plan.get('evidence_policy') in (None, 'fresh') and tools <= _READERS
            and (used == {'web'} or bool(tools) and used <= {'web', 'browser'}))


def _schema_words(schema):
    """The fixed values and field names that a tool schema offers. They say nothing about a person."""
    words, pending = set(), [schema]
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            words.update(name for name in (value.get('properties') or ()) if isinstance(name, str))
            words.update(word for word in (*(value.get('enum') or ()), value.get('const')) if isinstance(word, str))
            pending += value.values()
        elif isinstance(value, (list, tuple)):
            pending += value
    return words


def _count_names(schema):
    """The fields that hold a whole number, such as how many items to show."""
    names, pending = set(), [schema]
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            properties = value.get('properties')
            for name, spec in properties.items() if isinstance(properties, dict) else ():
                if isinstance(spec, dict) and any(isinstance(option, dict) and option.get('type') == 'integer'
                                                  for option in (spec, *(spec.get('anyOf') or ()))):
                    names.add(name)
            pending += value.values()
        elif isinstance(value, (list, tuple)):
            pending += value
    return names


def _plan_without_private_text(plan, state, schema):
    """The shape of the raw plan, with every text that is not certainly free of saved context replaced.

    A value of the schema, the dates of a period and words that all stand in this request are kept. Any other text
    could repeat saved memory in its own words. Its number shows where the same text comes again. A plan that
    uses anything but public pages keeps only the values of the schema, because the request itself can be private.
    """
    known, counts, replaced = _schema_words(schema), _count_names(schema), {}
    public_plan = isinstance(plan, dict) and _public_research(plan)
    request = set(re.findall(r'\w+', str(state.get('user_message') or '').casefold())) if public_plan else None

    def text(value, day=False):
        if value in known or request is not None and (day and re.fullmatch(r'\d{4}-\d\d-\d\d', value)
                or set(re.findall(r'\w+', value.replace('_', ' ').casefold())) <= request):
            return value
        return f'[text {replaced.setdefault(value, len(replaced) + 1)}, not recorded]'

    def public(value, period=False, count=False):
        if isinstance(value, dict):
            return {text(str(key)): public(item, key == 'date_window' or period and key in ('start', 'end'), key in counts)
                    for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [public(item) for item in value]
        if isinstance(value, str):
            return text(value, day=period)
        if value is None or isinstance(value, bool) or count and type(value) is int and 0 <= value < 100:
            return value
        # A number can be an account, an age or a place.
        return '[value, not recorded]'

    return public(plan)


def snapshot_exchange(turn, payload, response):
    """Freeze the original return before the writer translates tool calls. No disk writes here."""
    try:
        if recording_home() is None or not turn.state.get('cleanup_scope'):
            return None
        from pydantic_core import to_json

        if not turn.results:
            # Do not archive unscoped chat history, memory or unrelated tools.
            scopes = [b.get('input') for b in response.get('content', ()) if isinstance(b, dict)
                      and b.get('type') == 'tool_use' and b.get('name') == 'request_tool_scope']
            schema = next((tool.get('input_schema') for tool in payload.get('tools') or () if isinstance(tool, dict)
                           and tool.get('name') == 'request_tool_scope'), None)
            plans = [_plan_without_private_text(plan, turn.state, schema) for plan in scopes]
            return to_json({'plan': plans}) if scopes else None
        if _public_results(turn.results) and not turn.state.get('completed_history'):
            options = {k: payload[k] for k in ('system', 'messages', 'tools', 'tool_choice',
                       'model', 'max_tokens', 'temperature', 'thinking') if k in payload}
            return to_json(dict(payload=options, response=response))
    except Exception as error:
        logging.getLogger(__name__).warning('Research snapshot unavailable (%s)', type(error).__name__)


def record(state, event, *, results, snapshot=None, pages=None, **data):
    """Observe one boundary. Recording failure must never retry or block the request."""
    try:
        root = recording_home()
        execution = state.get('cleanup_scope')
        if root is None or not execution:
            return
        if snapshot is not None:
            data.update(json.loads(snapshot))
        elif not _public_results(results):
            return
        from pydantic_core import to_json

        if root.is_symlink():
            raise ValueError('Unsafe replay directory')
        root.mkdir(mode=0o700, exist_ok=True)
        if root.stat().st_mode & 0o077 or root.stat().st_uid != os.getuid():
            raise ValueError('Unsafe replay permissions')
        run = root / hashlib.sha256(execution.encode()).hexdigest()
        if not run.exists():
            _expire(root)
        run.mkdir(mode=0o700, exist_ok=True)
        if run.is_symlink():
            raise ValueError('Unsafe replay path')
        if pages is not None:
            # The receipts hold the text. This says which page got which number and how much was shown.
            data['pages'] = [(page.id, page.key, page.shown) for page in pages.pages]
        if event in ('submit', 'terminal'):
            data['results'] = results
        if event == 'submit':
            data['checkpoint'] = data['checkpoint'].to_dict()
            data['completed'] = [r.invocation_id for r in results if data['budget'].source_completed(r)]
            data.pop('budget')
            data['retained'] = state.get('retained_itemized_results') or ()
            data['time_context'] = (state.get('tool_flow_context') or {}).get('request_time_context')
        stamp = time.time_ns()
        raw = to_json(dict(version=1, event=event, execution=execution, timestamp=stamp, **data))
        blob = _cipher(root).encrypt(zlib.compress(raw, level=1))
        with tempfile.NamedTemporaryFile(dir=run, delete=False) as stream:
            stream.write(blob)
        os.replace(stream.name, run / f'{stamp}.enc')
    except Exception as error:
        logging.getLogger(__name__).warning('Research recording unavailable (%s)', type(error).__name__)


def _expire(root):
    cutoff = time.time() - 7 * 86400
    for folder in root.iterdir():
        if (len(folder.name) == 64 and not folder.is_symlink() and folder.is_dir()
                and folder.stat().st_mtime < cutoff):
            for path in folder.glob('*.enc'):
                path.unlink(missing_ok=True)
            if not any(folder.iterdir()):
                folder.rmdir()


def read_recording(root, execution):
    """Read only local ciphertext. No execution of serialized Python objects."""
    run = root / hashlib.sha256(execution.encode()).hexdigest()
    if root.is_symlink() or run.is_symlink() or not (root / 'replay.key').is_file():
        raise ValueError('Missing or unsafe recording')
    cipher = _cipher(root)
    for path in sorted(run.glob('*.enc')):
        entry = json.loads(zlib.decompress(cipher.decrypt(path.read_bytes())))
        if entry['execution'] != execution or entry['version'] != 1:
            raise ValueError('Wrong execution or schema')
        yield entry

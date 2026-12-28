"""Execute selected account reads under one native, deadline-bound READ grant."""

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextvars import copy_context
from copy import deepcopy
from dataclasses import replace
from random import random
from time import monotonic, sleep


MAX_MESSAGES = 10


def read_independent_messages(invocation, read_message, *, prepare_read=None):
    from nullion.retained_work_context import inspection_request
    from nullion.source_context_projection import email_body_field
    from nullion.tools import (
        ToolResult, _default_email_connector_provider_id, _invalid_concrete_resource_id_reason,
        tool_execution_cancelled, tool_execution_remaining_seconds,
    )

    ids = invocation.arguments['ids']
    if (invocation.arguments.get('independent_messages') is not True or 'id' in invocation.arguments
            or not 1 <= len(ids) <= MAX_MESSAGES or not all(isinstance(item, str) and len(item) <= 512 and item == item.strip()
                and item and not _invalid_concrete_resource_id_reason(item) for item in ids)
            or len(set(ids)) != len(ids)):
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed',
            {'reason': 'invalid_tool_arguments', 'executed': False,
             'recovery': {'kind': 'correct_arguments', 'retry_tool_name': invocation.tool_name,
                          'argument_constraints': {'maxItems': MAX_MESSAGES, 'uniqueItems': True,
                                                   'independent_messages': True}}},
            f'Use the existing exact message IDs in independent batches of 1–{MAX_MESSAGES} distinct IDs. '
            'Set independent_messages=true and omit id. No reads were executed.')
    try:
        provider_id = str(invocation.arguments.get('provider_id') or '').strip()
        if not provider_id:
            provider_id = _default_email_connector_provider_id(invocation.principal_id)
        metadata = {}
        if prepare_read is not None:
            read_message, metadata['_native_mail_scope'] = prepare_read(invocation, provider_id)
    except Exception as error:
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed',
            {'reason': 'email_source_unavailable', 'executed': False}, str(error))

    children = [replace(invocation, invocation_id=f'{invocation.invocation_id}:message:{index}',
                        arguments={'id': identifier, 'provider_id': provider_id}, progress_callback=None, read_batch_reuse=None,
                        read_batch_limit=None)
                for index, identifier in enumerate(ids)]
    remaining = tool_execution_remaining_seconds()
    # Publish completed items just before the outer native timer closes.
    deadline = monotonic() + (max(0.0, remaining - 0.25) if remaining is not None else 20.0)
    reusable = invocation.read_batch_reuse.items if invocation.read_batch_reuse else {}
    results = {i: ToolResult(children[i].invocation_id, invocation.tool_name, "completed", deepcopy(item["output"]))
               for i, item in reusable.items()}
    if invocation.read_batch_limit is not None:
        fresh = [index for index in range(len(children)) if index not in reusable]
        for index in fresh[invocation.read_batch_limit:]:
            results[index] = ToolResult(children[index].invocation_id, invocation.tool_name, 'failed',
                {'reason': 'research_budget_exhausted', 'executed': False}, 'No reads were left for this message.')
    not_opened = len(results) - len(reusable)
    pending = {}
    # Messages the provider refused because too many were asked for at once. Each gets one more try.
    again, tried_again = {}, set()
    next_index = 0
    pool = ThreadPoolExecutor(max_workers=min(3, len(children)), thread_name_prefix='nullion-email-read')
    try:
        while next_index < len(children) or pending or again:
            if tool_execution_cancelled() or monotonic() >= deadline:
                break
            for index in [index for index, due in again.items() if due <= monotonic()][:3 - len(pending)]:
                del again[index]
                pending[pool.submit(copy_context().run, read_message, children[index])] = index
            while next_index < len(children) and len(pending) < 3 and monotonic() < deadline:
                if next_index not in results:
                    pending[pool.submit(copy_context().run, read_message, children[next_index])] = next_index
                next_index += 1
            if not pending:
                sleep(0.05)
                continue
            done, _ = wait(pending, timeout=min(0.1, max(0.0, deadline - monotonic())), return_when=FIRST_COMPLETED)
            for future in done:
                index = pending.pop(future)
                try:
                    results[index] = future.result()
                except Exception as error:
                    results[index] = ToolResult(children[index].invocation_id, invocation.tool_name, 'failed',
                        {'reason': 'email_read_failed'}, str(error))
                due = monotonic() + 1 + random() / 2
                if results[index].output.get('http_status') == 429 and index not in tried_again and due < deadline:
                    tried_again.add(index)
                    again[index] = due
    finally:
        pool.shutdown(wait=False, cancel_futures=True)

    cancelled = tool_execution_cancelled()
    rows = []
    for index, child in enumerate(children):
        result = results.get(index)
        if result is None:
            reason = 'request_cancelled' if cancelled else 'source_timeout'
            result = ToolResult(child.invocation_id, child.tool_name, 'failed',
                {'reason': reason, 'executed': index < next_index}, 'The selected message read did not finish.')
        row = {'id': ids[index], 'invocation_id': child.invocation_id, 'status': result.status,
               'output': result.output, **({'error': result.error} if result.error else {})}
        if result.status == 'completed' and (field := email_body_field(result.output.get('message'))):
            row['inspection_request'] = inspection_request(invocation.invocation_id, f'/messages/{index}/output/message/{field}')
        if index in reusable:
            row['reused_from'] = reusable[index]['reused_from']
        rows.append(row)
    completed = sum(row['status'] == 'completed' for row in rows)
    output = {'result_kind': 'email_message_batch', 'provider_id': provider_id, 'messages': rows,
              'requested_messages': len(rows), 'completed_messages': completed, 'complete': completed == len(rows),
              'parallel_limit': min(3, len(children))}
    # Preserve partial evidence without caching it as a successful read batch.
    if output['complete']:
        if len(reusable) == len(rows):
            metadata['_native_reused_observation'] = {'same_request': True, 'external_read_executed': False}
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', output,
                          response_requirements=metadata)
    output['reason'] = 'email_batch_incomplete'
    if not_opened:
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {**output, 'not_opened': not_opened},
                          f'No reads were left for {not_opened} of the {len(rows)} selected messages. Answer from the '
                          f'messages that were read, and say that {not_opened} were not opened.',
                          response_requirements=metadata)
    return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', output,
                      'Some selected messages could not be read.' if completed else 'None of the selected messages could be read.',
                      response_requirements=metadata)

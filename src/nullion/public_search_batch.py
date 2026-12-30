"""Bounded independent searches behind the existing registered read boundary."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import aclosing, contextmanager, suppress
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, replace
from functools import lru_cache
from operator import or_
from threading import Lock
from time import monotonic
from typing import Annotated, Callable, TypedDict

from cachetools import TTLCache
from langgraph.graph import END, START, StateGraph
from langgraph.runtime import Runtime
from langgraph.types import RetryPolicy, Send
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StringConstraints

from nullion.tools import MAX_PUBLIC_SEARCH_BATCH, ToolInvocation, ToolResult


# Only provider availability crosses searches, never queries or results.
# Query workers already copy the tool execution context.
_provider_unavailable = TTLCache(maxsize=512, ttl=1800)
_provider_lock = Lock()
_query_context = ContextVar("public_search_query", default=None)


def _request_key(principal_id, context, capsule_id):
    request = context.get("request_id") or context.get("turn_id") or capsule_id
    return (principal_id, request) if isinstance(request, str) and request else None


def restore_provider_status(principal_id, context, capsule_id, results):
    """A new cleanup lease must not charge the same denied search after resume."""
    key = _request_key(principal_id, context or {}, capsule_id)
    if not key:
        return
    for row in results:
        if (row.tool_name != "web_search" or row.status not in {"completed", "failed", "denied"}
                or not isinstance(row.output, dict)
                or any((row.response_requirements or {}).get(flag) for flag in (
                    "_retained_observation", "_native_reused_observation"))):
            continue
        for outcome in row.output.get("query_outcomes") or (row.output,):
            if (isinstance(outcome, dict) and (reason := outcome.get("provider_status"))
                    and isinstance(provider := outcome.get("provider"), str) and provider):
                with _provider_lock:
                    _provider_unavailable[(*key, provider)] = reason


def skipped_search_provider(invocation, provider):
    if provider:
        key = _request_key(invocation.principal_id, invocation.flow_context or {}, invocation.capsule_id)
        with _provider_lock:
            if key and (*key, provider) in _provider_unavailable:
                return provider
    return None


@contextmanager
def search_query_context(invocation):
    key = _request_key(invocation.principal_id, invocation.flow_context or {}, invocation.capsule_id)
    diagnostics = {}
    token = _query_context.set((key, diagnostics, invocation.search_destination_allowed, invocation.search_skipped_provider))
    try:
        yield diagnostics
    finally:
        _query_context.reset(token)


def search_destination_allowed(endpoint):
    """A provider fallback cannot inherit another destination's approval."""
    context = _query_context.get()
    return not context or context[2] is None or context[2](endpoint)


def provider_unavailable(provider, *, reason=None):
    """Whether a provider already failed in this request. A reason (HTTP status or name) records a failure."""
    context = _query_context.get()
    if context is None:
        return reason is not None
    owner, diagnostics, _, skipped = context
    known = reason
    if owner:
        key = (*owner, provider)
        with _provider_lock:
            if reason is not None:
                _provider_unavailable[key] = reason
            else:
                known = _provider_unavailable.get(key, "skipped" if provider == skipped else None)
    if known is None:
        return False
    diagnostics.update(provider=provider, provider_status=known, provider_skipped=reason is None)
    return True


def search_engine_completed(engine):
    if context := _query_context.get():
        context[1]["search_engine"] = engine


def search_timeout(*, attempts=1):
    """Keep all engine attempts inside the original tool's cancellation deadline."""
    from nullion.tools import tool_execution_cancelled, tool_execution_remaining_seconds

    remaining = tool_execution_remaining_seconds()
    if tool_execution_cancelled() or remaining is not None and remaining <= 0.1:
        raise TimeoutError("Search stopped before the next attempt.")
    return min(20, ((remaining if remaining is not None else 20) - 0.1) / attempts)


def blocked_search_indexes(results):
    """Return refused query indexes from the newest fresh provider receipt.

    None denotes a refusal of the invocation as a whole. An engine that
    already handled the refusal stays on the ordinary search route.
    """
    for result in reversed(results):
        if (result.tool_name != "web_search" or result.status not in {"completed", "failed"}
                or not isinstance(result.output, dict) or any((result.response_requirements or {}).get(key)
                    for key in ("_retained_observation", "_native_reused_observation"))):
            continue
        rows = [row for row in result.output.get("query_outcomes") or [result.output] if isinstance(row, dict)]
        if any(row.get("search_engine") or row.get("failure_scope") == "invocation"
               and row.get("search_attempts") for row in rows):
            return frozenset()
        return frozenset(index if type(index := row.get("query_index")) is int and index >= 0 else None
                         for row in rows if row.get("failure_scope") != "invocation"
                         and row.get("status_code") in {401, 402, 403})
    return frozenset()


def search_provider_requires_action(results):
    return bool(blocked_search_indexes(results))


class _SearchBatchInput(BaseModel):
    model_config = ConfigDict(extra='ignore', strict=True)

    independent_queries: StrictBool = False
    queries: list[Annotated[str, StringConstraints(pattern=r'\S')]] = Field(min_length=1, max_length=MAX_PUBLIC_SEARCH_BATCH)


class _SearchResults(TypedDict, total=False):
    queries: list[str]
    results: Annotated[dict[int, ToolResult], or_]


class _SearchQuery(TypedDict):
    index: int
    query: str


@dataclass(frozen=True)
class _SearchContext:
    invocation: ToolInvocation
    single_search: Callable[[ToolInvocation], ToolResult]
    executor: ThreadPoolExecutor
    deadline: float


class _TransientSearchFailure(Exception):
    pass


_QUERY_RETRY = RetryPolicy(max_attempts=2, initial_interval=.15, jitter=False, retry_on=_TransientSearchFailure)


def _send_queries(state: _SearchResults):
    return [Send('query', {'index': index, 'query': query}) for index, query in enumerate(state['queries'])]


async def _search_query(state: _SearchQuery, runtime: Runtime[_SearchContext]):
    from nullion.tools import tool_execution_cancelled

    if tool_execution_cancelled():
        return {'results': {}}
    invocation = runtime.context.invocation
    index = state['index']
    child = replace(invocation, invocation_id=f'{invocation.invocation_id}:query:{index}',
        arguments={'query': state['query'], 'limit': invocation.arguments.get('limit', 5)}, progress_callback=None)

    def invoke():
        if not tool_execution_cancelled() and monotonic() < runtime.context.deadline:
            return runtime.context.single_search(child)

    try:
        result = await asyncio.get_running_loop().run_in_executor(
            runtime.context.executor, copy_context().run, invoke)
    except Exception as error:
        result = ToolResult(child.invocation_id, invocation.tool_name, 'failed',
            {'reason': 'web_search_failed', 'failure_scope': 'invocation'}, str(error))
    if (result is not None and result.status == 'failed'
            and result.output.get('status_code') in {408, 500, 502, 503, 504}
            and runtime.execution_info.node_attempt < _QUERY_RETRY.max_attempts
            and not tool_execution_cancelled()
            and monotonic() + _QUERY_RETRY.initial_interval < runtime.context.deadline):
        raise _TransientSearchFailure()
    return {'results': {index: result} if result is not None else {}}


@lru_cache(maxsize=1)
def _search_graph():
    return (StateGraph(_SearchResults, context_schema=_SearchContext)
        .add_node('query', _search_query, retry_policy=_QUERY_RETRY)
        .add_conditional_edges(START, _send_queries, ['query'])
        .add_edge('query', END)
        .compile())


async def _collect_queries(graph, invocation, single_search, queries, remaining):
    from nullion.request_progress import current_sources, publish_current_sources, publish_source_progress
    from nullion.tools import tool_execution_cancelled

    results = {}
    publish_current_sources(invocation, current_sources(searches=queries))
    executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix='nullion-public-search')
    context = _SearchContext(invocation, single_search, executor, monotonic() + remaining)

    async def collect():
        async with aclosing(graph.astream({'queries': queries}, context=context, stream_mode='updates')) as updates:
            async for update in updates:
                results.update(update['query']['results'])
                if invocation.progress_callback is not None and not tool_execution_cancelled():
                    publish_source_progress(invocation, unit='searches', total=len(queries),
                        completed=sum(row.status == 'completed' for row in results.values()),
                        failed=sum(row.status != 'completed' for row in results.values()),
                        records=sum(len(row.output.get('results', ())) for row in results.values()
                                    if row.status == 'completed'),
                        current=current_sources(searches=[query for index, query in enumerate(queries)
                                                          if index not in results]))

    async def wait_for_cancel():
        while not tool_execution_cancelled():
            await asyncio.sleep(.05)

    collector = asyncio.create_task(collect())
    cancellation = asyncio.create_task(wait_for_cancel())
    try:
        done, _ = await asyncio.wait((collector, cancellation), timeout=remaining,
                                     return_when=asyncio.FIRST_COMPLETED)
        if collector in done:
            await collector
    finally:
        for task in (collector, cancellation):
            task.cancel()
        for task in (collector, cancellation):
            with suppress(asyncio.CancelledError):
                await task
        executor.shutdown(wait=False, cancel_futures=True)
    return results, tool_execution_cancelled()


def search_batch(invocation, single_search):
    from nullion.tools import tool_execution_remaining_seconds
    from nullion.request_progress import publish_source_progress

    try:
        request = _SearchBatchInput.model_validate(invocation.arguments)
        if 'query' in invocation.arguments or (len(request.queries) > 1 and not request.independent_queries):
            raise ValueError('Independent queries are required')
    except ValueError:
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed',
            {'reason':'invalid_tool_arguments'}, 'Use query for one search, or queries with independent_queries=true for up to six independent searches.')
    queries = request.queries
    graph = _search_graph()
    remaining = tool_execution_remaining_seconds()
    results, cancelled = asyncio.run(_collect_queries(graph, invocation, single_search, queries,
                                                       max(0, remaining - 1) if remaining is not None else 19))
    records, outcomes = [], []
    for index, query in enumerate(queries):
        result = results.get(index)
        if result is None:
            outcomes.append({'query_index':index,'status':'failed',
                'reason':'request_cancelled' if cancelled else 'source_timeout','failure_scope':'invocation'})
            continue
        output = result.output
        selected = output.get('results', []) if result.status == 'completed' else []
        records.extend({**row,'query_index':index} for row in selected if isinstance(row, dict))
        outcomes.append({'query_index':index,'status':result.status,'result_count':len(selected),
            **{key: output[key] for key in ('reason', 'failure_scope', 'status_code', 'candidates', 'search_attempts',
                                             'provider', 'provider_status', 'provider_skipped', 'search_engine') if key in output},
            **({'error':result.error} if result.error else {})})
    completed = sum(row['status'] == 'completed' for row in outcomes)
    publish_source_progress(invocation, unit='searches', completed=completed,
        failed=len(queries)-completed, total=len(queries), records=len(records))
    output = {'result_kind':'public_search_results','queries':queries,'query_outcomes':outcomes,
        'results':records,'completed_queries':completed,'requested_queries':len(queries),'parallel_limit':2,
        'source_record_collections':[{'path':['results'],'identity_fields':['query_index','url'],'cardinality':'many'}]}
    if not completed:
        output.update(reason='request_cancelled' if cancelled else 'web_search_failed',
            failure_scope='tool' if all(row.get('failure_scope') == 'tool' for row in outcomes) else 'invocation')
    return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed' if completed else 'failed', output,
        None if completed else 'The requested searches could not be completed.')


def empty_search_queries(result):
    """Return the queries only when every search settled with zero candidates."""
    output = result.output
    if result.tool_name != 'web_search' or result.status != 'failed' or not isinstance(output, dict):
        return ()

    def empty(row):
        return (row.get('reason') == 'no_usable_search_results' and row.get('failure_scope') == 'invocation'
                and type(row.get('result_count')) is int and row['result_count'] == 0
                and row.get('candidates') == [])

    if empty(output) and isinstance(query := output.get('query'), str) and query.strip():
        return (query,)
    if (output.get('result_kind') != 'public_search_results' or output.get('reason') != 'web_search_failed'
            or output.get('failure_scope') != 'invocation' or output.get('results') != []):
        return ()
    queries, outcomes = output.get('queries'), output.get('query_outcomes')
    if (not isinstance(queries, list) or not isinstance(outcomes, list) or not 1 <= len(queries) == len(outcomes) <= MAX_PUBLIC_SEARCH_BATCH
            or output.get('requested_queries') != len(queries) or output.get('completed_queries') != 0):
        return ()
    if all(isinstance(query, str) and query.strip() and isinstance(row, dict)
           and row.get('query_index') == index and row.get('status') == 'failed' and empty(row)
           for index, (query, row) in enumerate(zip(queries, outcomes, strict=True))):
        return tuple(queries)
    return ()


def query_diagnostics(output):
    """Return bounded provider failure diagnostics without queries or provider messages."""
    if not isinstance(output, dict):
        return []
    rows = output.get('query_outcomes')
    if rows is None and output.get('reason') == 'web_search_failed':
        rows = [{**output, 'query_index': 0}]
    if not isinstance(rows, list):
        return []
    reasons = {'web_search_failed', 'no_usable_search_results', 'source_timeout', 'request_cancelled'}
    errors = []
    for row in rows[:MAX_PUBLIC_SEARCH_BATCH]:
        if not isinstance(row, dict) or row.get('status') == 'completed':
            continue
        index = row.get('query_index')
        if type(index) is not int or not 0 <= index < MAX_PUBLIC_SEARCH_BATCH:
            continue
        item = {'query_index': index}
        if isinstance(reason := row.get('reason'), str) and reason in reasons:
            item['reason'] = reason
        if type(code := row.get('status_code')) is int and 100 <= code <= 599:
            item['status_code'] = code
        if row.get('failure_scope') in ('invocation', 'tool'):
            item['failure_scope'] = row['failure_scope']
        if isinstance(attempts := row.get('search_attempts'), dict):
            item['search_attempts'] = {engine: attempts[engine] for engine in ('duckduckgo', 'bing')
                                       if attempts.get(engine) in ('empty', 'no_safe_links', 'timeout', 'error')}
        errors.append(item)
    return errors

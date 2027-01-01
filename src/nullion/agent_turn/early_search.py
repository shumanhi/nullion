"""Start the first searches while the rest of the plan is still being written.

The plan names its tools and search words before its goals. `PlanReader` follows it as it arrives. Once those fields are
complete and the plan is a plain public search, the searches run through the same tool, permissions and limits as later.
The finished plan alone decides what is read. If it asks for exactly these pages, that call takes the result that is
already on its way (`EarlyRead.take`). Anything else reads as if nothing had been started.

Nothing here asks a model or the user. A failure, or a connection that sends its answer in one piece, only means that the
searches start as late as before.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from dataclasses import replace
import json
import logging
import threading
from uuid import uuid4

logger = logging.getLogger(__name__)

# The order in which the plan is written, see `turn_context_policy`. The last one closes the search words.
PLAN_START = ("capabilities", "tool_names", "required_tool_names", "initial_public_search", "named_site_search_pages")
MAX_FOLLOWED_CHARS = 8000
# What a page read takes from its call beside the pages. A call that differs in one of these reads for itself.
_CONTEXT_KEYS = ("browser_session_id", "browser_session_scope", "scheduled_task_run", "prepare_live_observation", "flow_kind",
                 "_public_research_page_read", "_listing_candidate_capture", "_native_preflight_readiness",
                 "_browser_listing_extraction", "_search_result_sites", "_listing_coverage_need", "_pages_beside_results", "_supplied_page_content",
                 "_linked_read_urls")


def _same_read(first, second):
    def facts(invocation):
        context = invocation.flow_context or {}
        return (invocation.tool_name, invocation.principal_id, invocation.capsule_id, invocation.arguments,
                {key: context.get(key) or None for key in _CONTEXT_KEYS})

    return facts(first) == facts(second)


class EarlyRead:
    """One read that runs before its call exists. The first page read of the request takes it or ends it."""

    def __init__(self, invocation, run):
        self.invocation = replace(invocation, progress_callback=self._report)
        self.stopped = threading.Event()
        self.taken = None
        self._lock = threading.Lock()
        self._last_report = self._reader = None
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="nullion-early-search")
        self._future = self._executor.submit(copy_context().run, run, self.invocation, self.stopped)
        self._executor.shutdown(wait=False)

    def _report(self, event):
        """Progress nobody sees yet. The call that takes the read shows the latest and everything after it."""
        with self._lock:
            self._last_report, reader = event, self._reader
        if reader is not None:
            reader(event)

    def close(self):
        """End a read that no call has taken. Its searches ran for nothing, so the log says so."""
        with self._lock:
            unused, self.taken = self.taken is None, bool(self.taken)
        if unused:
            self.stopped.set()
            logger.info("The first searches started early and were not used: no page read followed")

    def take(self, invocation, *, cancelled):
        """The result for this call, or None if the call has to read for itself."""
        with self._lock:
            if self.taken is not None or invocation.tool_name != self.invocation.tool_name:
                return None
            self.taken = _same_read(self.invocation, invocation) and invocation.read_batch_limit is None and not (
                invocation.read_batch_reuse and invocation.read_batch_reuse.items)
            self._reader = invocation.progress_callback if self.taken else None
            last = self._last_report
        if not self.taken:
            self.stopped.set()
            logger.info("The first searches started early and were not used: another read followed")
            return None
        if self._reader is not None and last is not None and not self._future.done():
            self._reader(last)
        while True:
            if cancelled():
                self.stopped.set()
                return None
            try:
                result = self._future.result(timeout=.05)
                break
            except TimeoutError:
                if self._future.done():
                    return None
            except Exception:
                logger.debug("The early search failed", exc_info=True)
                return None
        # A read that ran counts, even if a site refused its page. Asking the same site again changes nothing.
        # A refused permission or a lost read has no pages, so the call finds out for itself.
        if result is None or result.status == "denied" or not (isinstance(result.output, dict) and result.output.get("pages")):
            return None
        return replace(result, invocation_id=invocation.invocation_id)


class PlanReader:
    """Follows the arguments of the planning tool. ``begin`` gets its first fields once, when they are complete."""

    def __init__(self, tool_name, begin):
        self._tool_name, self._begin = tool_name, begin
        self._lock = threading.Lock()
        self._text = ""
        self._done = self._closed = False

    @property
    def closed(self):
        """Whether nobody waits for this plan anymore. A broken connection then sends it no second time."""
        return self._closed

    def start(self):
        with self._lock:
            self._text = ""

    def feed(self, name, delta):
        with self._lock:
            if self._done or name != self._tool_name:
                return
            self._text += delta
            if len(self._text) > MAX_FOLLOWED_CHARS:
                self._done = True
                return
            if '"initial_public_search"' not in self._text:
                return
            fields, writing = _complete_fields(self._text)
            if "initial_public_search" not in fields or writing == "named_site_search_pages":
                return
            self._done = True
        self._begin(fields)

    def close(self):
        with self._lock:
            self._done = self._closed = True


def _complete_fields(text):
    """The fields that nothing can be added to anymore, and the name of the one still being written."""
    from langchain_core.utils.json import parse_partial_json

    try:
        return fields if isinstance(fields := json.loads(text), dict) else {}, None
    except ValueError:
        pass
    try:
        fields = parse_partial_json(text)
    except ValueError:
        return {}, None
    if not isinstance(fields, dict) or not fields:
        return {}, None
    *complete, writing = fields
    return {key: fields[key] for key in complete}, writing


def plan_reader(turn, attempt):
    """The reader for the first plan of a chat request, or None where nothing may start early."""
    from nullion.agent_turn.destinations import _explicit_read_targets, _public_batch_reader, _public_read_request
    from nullion.agent_turn.policy import _state_is_scheduled_task_run
    from nullion.research_budget import current_budget

    budget, plan_tool = current_budget(), "request_tool_scope"
    if budget is not None and budget.early_read is not None and turn.results:
        budget.early_read.close()  # The plan is finished, and the next step is no page read.
    if (budget is None or budget.early_read is not None or turn.results or turn.registry is None
            or plan_tool not in {tool.get("name") for tool in attempt.options.get("tools") or ()}
            or _state_is_scheduled_task_run(turn.state) or turn.state.get("is_request_recovery")
            or (turn.state.get("tool_flow_context") or {}).get("browser_session_id")
            or _explicit_read_targets(_public_read_request(turn.state)) or not _public_batch_reader(turn.registry)):
        return None

    from nullion.agent_turn.discovery import without_saved_details
    from nullion.agent_turn.execution import read_ahead

    def begin(fields):
        try:
            if (invocation := _planned_read(turn, without_saved_details(turn.state, fields))) is not None:
                budget.early_read = EarlyRead(invocation, lambda call, stopped: read_ahead(turn, call, stopped))
        except Exception:
            logger.debug("The early search could not start", exc_info=True)

    return PlanReader(plan_tool, begin)


def _planned_read(turn, fields):
    """The call that this plan leads to if nothing in its goals changes the search."""
    from nullion.agent_turn.destinations import _engine_pages, _named_site_pages, _public_destination_batches, _unique_destinations
    from nullion.plugins.browser_plugin.browser_config import search_engines_refusing
    from nullion.research_budget import current_budget
    from nullion.runtime import tool_runs_without_asking
    from nullion.tools import MAX_PUBLIC_SEARCH_BATCH, ToolInvocation

    queries = fields.get("initial_public_search")
    if (fields.get("capabilities") != ["web"] or fields.get("tool_names") != ["browser_read_pages"]
            or fields.get("required_tool_names") != ["browser_read_pages"]
            or not isinstance(queries, list) or not 1 <= len(queries) <= MAX_PUBLIC_SEARCH_BATCH
            or not all(isinstance(query, str) and 0 < len(query.strip()) <= 500 for query in queries)
            or search_engines_refusing()):
        return None
    urls = _unique_destinations((*_named_site_pages(fields), *_engine_pages(fields, queries, ())))
    batches = _public_destination_batches(urls, turn.registry, current_budget())
    if len(batches) != 1:
        return None
    invocation = ToolInvocation(
        invocation_id=f"early-search-{uuid4().hex}", tool_name="browser_read_pages",
        principal_id=turn.state.get("principal_id") or "", arguments=batches[0]["input"],
        capsule_id=turn.state.get("cleanup_scope"),
        flow_context={**(turn.state.get("tool_flow_context") or {}), "conversation_id": turn.state.get("conversation_id"),
                      # What `_browser_invocation` sets for the first round of planned searches.
                      "_public_research_page_read": True, "_listing_candidate_capture": True,
                      "_scheduled_alert_read_existing_permissions_only": True})
    # Nobody has seen the plan yet, so this never asks, and a permission given only once does not start it.
    store = turn.state.get("runtime_store")
    return invocation if store is None or tool_runs_without_asking(store, invocation, registry=turn.registry) else None

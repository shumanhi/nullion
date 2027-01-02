"""Agent-facing contracts for temporary live observations."""

from datetime import timedelta
import hashlib
import json
from pathlib import Path
import os

from nullion import tracker_cart_step
from nullion.observation_replay import validated_observation_setup
from nullion.cron_lookup import only_target
from nullion.cron_changes import CHANGE_PERIOD_PROPERTIES, TRACKER_COLLECTION, inventory_changes, recorded_from
from nullion.live_tracking import (
    LiveTrackerStore,
    DEFAULT_INTERVAL,
    DEFAULT_SOURCE_REFRESH,
    MIN_INTERVAL,
    MAX_INTERVAL,
    tracking_deadline,
    TrackingDeadlineError,
    LiveTrackerPlanError,
    LiveTrackerStateError,
    LiveTrackerDeletionBusy,
    NOT_RUNNING,
    tracker_runs,
    STRUCTURED_OPERATORS,
    public_tracker,
    utcnow,
    interval_text,
    local_time,
    schedule_numbers,
    validate_plan,
    validate_prepared_observations,
    evaluate_semantic,
    trial_read,
    evaluate_structured,
    observation_preparation,
    prepared_record_identity_keys,
    observation_problem,
    EVALUATION_TIMEOUT_SECONDS,
    SOURCE_TRIAL_SECONDS,
)
from nullion.tools import (
    ToolInvocation,
    ToolResult,
    ToolSpec,
    ToolRiskLevel,
    ToolSideEffectClass,
    tool_execution_remaining_seconds,
    _action_receipt,
)

def _browser_probe_hosts(job):
    """Describe the admitted browser source without exposing paths or credentials."""
    from nullion.search_coverage import public_source_url

    steps = [*job.get("probe", ())]
    for context in job.get("probe_contexts", ()):
        if isinstance(context, dict):
            steps.extend(context.get("observation_setup") or ())
    hosts = {}
    for step in steps:
        if not isinstance(step, dict) or not str(step.get("tool_name")).startswith("browser_"):
            continue
        args = step.get("arguments") or {}
        pages = args.get("pages") if step["tool_name"] == "browser_read_pages" else ()
        for page in (args, *(pages or ())):
            if isinstance(page, dict) and (parsed := public_source_url(page.get("url"))):
                hosts[parsed.hostname] = None
    return tuple(hosts)


def _tracking_clarification(question: str, choices, footer: str = "") -> dict:
    """Each choice pairs its label with the exact settings that picking it selects."""
    from nullion.chat_text import render_tool_user_choice

    output = {
        "reason": "live_tracking_needs_details",
        "result_kind": "user_choice_required",
        "requires_user_choice": True,
        "user_question": question,
        "recovery_options": [{"number": index, "label": label} for index, (label, _) in enumerate(choices, 1)],
        "choice_settings": [settings for _, settings in choices],
        "choice_footer": footer,
    }
    reply = render_tool_user_choice(output)
    return {**output, "clarification": reply, "message": reply}


def tracking_mode_clarification() -> dict:
    # A bare number must be a complete answer, so each label states its defaults.
    return _tracking_clarification(
        "Should this be temporary live tracking or a recurring schedule?",
        (
            ("Live tracking — checks every 5 minutes for the next 2 hours.",
             {"tracking_mode": "live", "duration_seconds": 7200, "interval_seconds": 300}),
            ("Recurring schedule — checks once a day until you turn it off.", {"tracking_mode": "recurring"}),
        ),
        "Reply with a number. You can add how long or how often to check.",
    )


def _duration_clarification(detail: str = "", *, creating: bool = True, kept=None) -> dict:
    question = "How long should I keep this live tracker running?"
    return _tracking_clarification(
        f"{detail}\n\n{question}" if detail else question,
        # A choice for a saved tracker must never plan a new one.
        tuple((label, {"tracking_mode": "live", "duration_seconds": seconds, **(kept or {})} if creating else {})
              for label, seconds in (("30 minutes.", 1800), ("1 hour.", 3600), ("2 hours.", 7200))),
        "You can also give any other finite duration or a future end time with its time zone. "
        "It keeps checking for new results until that time.",
    )


def _cadence_clarification(kept=None) -> dict:
    return _tracking_clarification(
        f"How often should I check? Live tracking supports {MIN_INTERVAL} to {MAX_INTERVAL} seconds.",
        tuple((label, {"tracking_mode": "live", "interval_seconds": seconds, **(kept or {})}) for label, seconds in (
            ("Every 15 seconds (default).", 15), ("Every 30 seconds.", 30), ("Every minute.", 60))),
        "You can also choose another interval within that range.",
    )


def _deferred_execution_receipt(job, duration_seconds=None, accepted_at=None):
    return {"version": 1, "phase": "accepted", "owner": "live_tracking", "handle": job["id"],
        "configuration": {"interval_seconds": job["interval_seconds"], "expires_at": job["expires_at"],
            "accepted_at": accepted_at or job.get('window_accepted_at') or job['created_at'],
            "deadline_kind": 'duration' if duration_seconds is not None else 'absolute',
            **({"duration_seconds": duration_seconds} if duration_seconds is not None else {}),
            "matcher": job["matcher"], "condition_revision": job.get("condition_revision", 0), "stop_after_match": job.get('stop_after_match', True), "notify_on_expiry": job["notify_on_expiry"]}}

def _resolve_prepared_probe(plan, context):
    if not isinstance(plan, list):
        return plan
    observations = context.get('prepared_observations') or {}
    references = {
        receipt['probe_ref']: receipt['probe']
        for signature, receipt in (context.get('observation_preparations') or {}).items()
        if signature in observations and receipt.get('status') == 'ready'
        and isinstance(receipt.get('probe_ref'), str)
    }
    resolved = []
    for index, step in enumerate(plan):
        if not isinstance(step, dict) or 'probe_ref' not in step:
            resolved.append(step)
            continue
        ref = step['probe_ref']
        if set(step) != {'probe_ref'} or not isinstance(ref, str) or ref not in references:
            raise LiveTrackerPlanError('Use the exact probe_ref from a ready source preparation in this request.',
                code='unknown_prepared_probe', step=index)
        resolved.append(references[ref])
    return resolved


def tracker_store_for_registry(registry):
    path = getattr(registry, "live_tracker_store_path", None)
    if path is None:
        path = (
            Path(os.environ.get("NULLION_HOME", str(Path.home() / ".nullion")))
            / "runtime.db"
        )
    return LiveTrackerStore(path)


def _delete_tracker(invocation, store, workspace, registry):
    from nullion.approvals import ApprovalStatus, create_approval_request
    from nullion.tools import tool_execution_store

    runtime_store = tool_execution_store()
    ident = invocation.arguments["id"]
    missing = "That live tracker is not in this workspace"
    review = "Confirm the exact tracker before deleting it."

    def failure(reason, message, **output):
        return ToolResult(invocation.invocation_id, invocation.tool_name, "denied",
                          {"reason": reason, "executed": False, **output}, message)

    if runtime_store is None:
        return failure("live_tracker_delete_review_required", review)
    binding = {"tool_name": invocation.tool_name, "workspace_id": workspace, "tool_arguments": {"id": ident},
               "approval_invocation_id": invocation.invocation_id, "tool_permission_scope": "exact_invocation"}
    for approval in runtime_store.list_approval_requests():
        context = approval.context or {}
        if (approval.action, approval.resource, approval.requested_by) != (
            "use_tool", invocation.tool_name, invocation.principal_id
        ) or any(context.get(key) != value for key, value in binding.items()):
            continue
        if approval.status is ApprovalStatus.PENDING:
            return failure("approval_required", review, requires_approval=True, approval_id=approval.approval_id)
        if approval.status is not ApprovalStatus.APPROVED or context.get("decision_mode") != "once":
            return failure("live_tracker_delete_review_unavailable", "This tracker deletion was not approved.")

        # Deletion consumes the exact authority and records its receipt in
        # the same transaction. Concurrent repeats cannot delete again.
        try:
            deleted = store.delete(ident, workspace, deletion_key=approval.approval_id)
        except LiveTrackerDeletionBusy as exc:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed",
                              {"reason": "live_tracker_delivery_busy", "executed": False, "message": str(exc)}, str(exc))
        target = context.get("live_tracker_target")
        name = target.get("name") if isinstance(target, dict) else None
        if deleted is None:
            # The card named a saved tracker, so it was deleted after the card came.
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "id": ident, "name": name or "", "already_deleted": True,
                "message": f"Live tracker “{name}” was already deleted." if name else "That live tracker was already deleted."})
        name = deleted.get("name") or name
        summary = f"Deleted live tracker “{name}”." if name else "Deleted live tracker."
        wake = getattr(registry, "live_tracker_wake", None)
        if callable(wake):
            wake()
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            **deleted, "message": summary, "action_receipt": _action_receipt(action="deleted",
                object_type="live_tracker", object_id=ident, object_name=name or ident,
                summary=summary, delivery_required=True),
        })

    job = store.get(ident, workspace)
    if job is None:
        return ToolResult(invocation.invocation_id, invocation.tool_name, "failed",
                          {"reason": "live_tracker_not_found"}, missing)
    target = {key: job[key] for key in ("id", "name", "expires_at")}
    approval = create_approval_request(requested_by=invocation.principal_id, action="use_tool",
        resource=invocation.tool_name, context={**binding, "live_tracker_target": target})
    runtime_store.add_approval_request(approval)
    return failure("approval_required", review, requires_approval=True, approval_id=approval.approval_id)


def pending_tracking_clarification(results):
    for result in reversed(list(results or ())):
        if result.tool_name in {"create_live_tracker", "resume_live_tracker", "update_live_tracker", "create_cron"} and result.status == "completed":
            return None
        output = result.output if isinstance(result.output, dict) else {}
        if result.tool_name == "request_tool_scope" and result.status == "completed" and output.get("tracking_question_deferred"):
            return tracking_mode_clarification()
        if output.get("reason") == "live_tracking_needs_details":
            return output if output.get("clarification") else _duration_clarification()
    return None


def _conversation(invocation):
    from nullion.users import MESSAGING_CHANNELS
    from nullion.reminders import current_reminder_chat_id

    conversation = (
        (invocation.flow_context or {}).get("conversation_id")
        or current_reminder_chat_id()
        or invocation.principal_id
    )
    if (
        not isinstance(conversation, str)
        or conversation.split(":", 1)[0] not in {"web", *MESSAGING_CHANNELS}
        or ":" not in conversation
    ):
        raise ValueError(
            "Live tracking needs the current chat as its alert destination"
        )
    from nullion.connections import workspace_id_for_principal

    if workspace_id_for_principal(conversation) != workspace_id_for_principal(
        invocation.principal_id
    ):
        raise ValueError(
            "The live tracker destination must belong to the current workspace"
        )
    return conversation


def register_live_tracker_tools(registry, *, model_client_getter=None, runtime_store_getter=None):
    # Entry points may attach the current model after core tools are registered.
    # Existing handlers must see that binding too; re-registration is idempotent.
    if model_client_getter is not None:
        registry.live_tracker_model_client_getter = model_client_getter
    if runtime_store_getter is not None:
        registry.live_tracker_runtime_store_getter = runtime_store_getter

    def validate_selected_history(matcher):
        # New model-authored conditions must choose comparison semantics. Keep
        # legacy stored plans readable without inferring intent from their text.
        if isinstance(matcher, dict) and matcher.get('kind') == 'semantic' and 'history_mode' not in matcher:
            raise LiveTrackerPlanError('Choose comparison history_mode explicitly: records for new identified records, '
                'snapshot for changes to existing values/content, or current to evaluate each reading independently.',
                code='comparison_history_mode_required', allowed_history_modes=['records', 'snapshot', 'current'])

    def cart_step(invocation, args, probe):
        """The checked step after the match, or None. Its site is asked before anything is saved."""
        if args.get("cart_step") is None:
            return None
        runtime_store = getattr(registry, "live_tracker_runtime_store_getter", None)
        read = [url for step in probe if isinstance(url := (step.get("arguments") or {}).get("url"), str)]
        try:
            return tracker_cart_step.prepare(
                args["cart_step"], invocation=invocation, conversation_id=_conversation(invocation), tracker_urls=read,
                runtime_store=runtime_store() if callable(runtime_store) else None)
        except tracker_cart_step.CartStepError as exc:
            raise LiveTrackerPlanError(str(exc), code="invalid_cart_step") from exc

    def follows_question(invocation, step, *, yes):
        """Whether the user's message follows the answer that asked about this step. The report of a scheduled job can stand in between.

        A yes counts only if no newer card or notice stands there that it could mean.
        """
        getter = getattr(registry, "live_tracker_runtime_store_getter", None)
        runtime_store, conversation = getter() if callable(getter) else None, _conversation(invocation)
        asking = next((turn for turn in tracker_cart_step.answers_before(runtime_store, conversation) if turn.get("source") != "cron"), {})
        return tracker_cart_step.asks(step, asking.get("assistant_reply")) and not (
            yes and tracker_cart_step.something_newer_asks(runtime_store, conversation, asking, [step]))

    def cart_state(step):
        """The step for the model. While its question is open, the model has to know that Nullion asks it."""
        public = tracker_cart_step.public(step)
        return {**public, "question": "Nullion shows the user this question below your answer. Don't ask it yourself and offer no options."} if (
            step and tracker_cart_step.open_question(step)) else public

    def cart_words(invocation, step):
        """What the person is told about the step after the match."""
        runtime_store = getattr(registry, "live_tracker_runtime_store_getter", None)
        return tracker_cart_step.explain(step, tracker_cart_step.permission_note(
            step, principal_id=invocation.principal_id, registry=registry,
            runtime_store=runtime_store() if callable(runtime_store) else None))

    def creation_review_context(invocation, retained_results):
        """Project exact prepared bindings without IO, execution or permission."""
        from jsonschema import validate, ValidationError
        from nullion.observation_replay import validated_observation_setup

        args, context = invocation.arguments, invocation.flow_context or {}
        facts = {'validated': False, 'advisory_concern_scopes': []}
        result = {'native_contract_validation': facts}
        try:
            validate(args, schemas['create_live_tracker'])
            _conversation(invocation)
            tracking_deadline(duration_seconds=args.get('duration_seconds'), expires_at=args.get('expires_at'))
            probe, matcher = validate_plan(_resolve_prepared_probe(args.get('probe'), context), args.get('matcher'), registry)
            prepared = context.get('prepared_observations')
            if not isinstance(prepared, dict):
                return result
            validate_prepared_observations(probe, matcher, prepared, context.get('observation_preparations'))
            bindings = []
            for index, step in enumerate(probe):
                signature = json.dumps(step, ensure_ascii=False, sort_keys=True, default=str)
                observed = prepared[signature]
                setup = validated_observation_setup(registry, step['tool_name'], observed)
                bindings.append({'step': index, 'tool_name': step['tool_name'], 'prepared_exact_arguments': True,
                    'argument_session_alias': step['arguments'].get('session_id'),
                    'observed_physical_session': observed.get('session_id') if isinstance(observed, dict) else None,
                    'worker_replays_source_recipe': bool(setup)})
            defaults = {key: prop['default'] for key, prop in schemas['create_live_tracker']['properties'].items()
                        if 'default' in prop and args.get(key, prop['default']) == prop['default']}
            facts.update(validated=True, advisory_concern_scopes=['native_contract'] +
                         (['declared_default'] if defaults else []), prepared_bindings=bindings,
                         declared_defaults=defaults, grants_consent=False,
                         runtime_admission_still_required=True)
        except (ValueError, KeyError, TypeError, ValidationError):
            # Native execution supplies the actionable argument-repair contract;
            # an absent/invalid proof never makes a model veto advisory.
            pass
        return result

    def invoke(invocation):
        from nullion.connections import workspace_id_for_principal

        workspace = workspace_id_for_principal(invocation.principal_id)
        args = invocation.arguments
        try:
            store = tracker_store_for_registry(registry)
            if invocation.tool_name == "list_live_trackers":
                jobs = [
                    public_tracker(j)
                    for j in store.list(
                        workspace,
                        include_finished=args.get("include_finished", True),
                        query=args.get("query"),
                    )
                ]
                return ToolResult(
                    invocation.invocation_id,
                    invocation.tool_name,
                    "completed",
                    {
                        "result_kind": "live_tracker_list",
                        "inventory_scope": {"scheduler_kind": "live_tracker", "coverage": "single_kind_only",
                            "include_finished": args.get("include_finished", True), "query": args.get("query")},
                        "trackers": jobs,
                        **only_target([j for j in jobs if j["state"] in ("active", "blocked")], "id", "live tracker", "stop or pause"),
                        "recent_changes": inventory_changes(
                            TRACKER_COLLECTION, store.path, args, names="trackers",
                            visible=lambda row: workspace in row["workspaces"]),
                        "message": (
                            "No live trackers."
                            if not jobs
                            else "\n\n".join(
                                f"{i}. {j['name']} — {j['state']}; checks every {interval_text(j['interval_seconds'])}; ends {local_time(j['expires_at'])}."
                                for i, j in enumerate(jobs, 1)
                            )
                        ),
                    },
                )
            if invocation.tool_name == "delete_live_tracker":
                ident = args.get("id")
                if not isinstance(ident, str) or not ident:
                    raise ValueError("Choose a live tracker from list_live_trackers first")
                return _delete_tracker(invocation, store, workspace, registry)
            if invocation.tool_name == 'update_live_tracker':
                ident = args.get('id')
                if not isinstance(ident,str) or not ident:
                    raise ValueError('Choose a live tracker from list_live_trackers first')
                duration = args.get('duration_seconds')
                cart_change = (args.get('cart_step') is not None or args.get('cart_step_confirmed') is True
                               or args.get('remove_cart_step') is True)
                window_change = any(args.get(key) is not None for key in (
                    'duration_seconds', 'expires_at', 'interval_seconds', 'stop_after_match', 'matcher'))
                if not window_change and not cart_change:
                    return ToolResult(invocation.invocation_id,invocation.tool_name,'failed',
                        _duration_clarification(creating=False),'Choose the new tracking window')
                saved = store.get(ident, workspace)
                if saved is None or saved['conversation_id'] != _conversation(invocation):
                    raise ValueError('Amend this tracker in its original chat')
                matcher = None
                if args.get('matcher') is not None:
                    try:
                        validate_selected_history(args['matcher'])
                        _, matcher = validate_plan(saved['probe'], args['matcher'], registry)
                    except LiveTrackerPlanError:
                        raise
                    except (ValueError, KeyError, TypeError) as exc:
                        raise LiveTrackerPlanError(str(exc), code='invalid_observation_plan') from exc
                    # Source verification is unchanged. A filter-only edit must
                    # not discard browser state or require redundant source IO.
                request_key = (invocation.capsule_id or invocation.invocation_id)+':update:'+ident+':' + hashlib.sha256(
                    json.dumps(args,sort_keys=True,ensure_ascii=False).encode()).hexdigest()[:16]
                # The user's yes in words is for the step that the last answer asked them about, so that one stays, also if the
                # model sends the step again. Without that question before it nothing is confirmed, and they are asked now.
                confirmed, answered = args.get('cart_step_confirmed') is True, None
                asked, sent = store.cart_step(ident), args.get('cart_step')
                if confirmed and args.get('remove_cart_step') is True:
                    raise ValueError("Send either cart_step_confirmed or remove_cart_step, not both.")
                if confirmed and sent is None and (asked is None or asked['state'] not in {'needs_yes', 'waiting'}):
                    raise ValueError("No cart step of this tracker is waiting for a yes.")
                follows = bool(asked) and asked['state'] == 'needs_yes' and not asked.get('buy_limits') and (
                    tracker_cart_step.request_id(invocation) != asked['request_id']
                    and follows_question(invocation, asked, yes=confirmed))
                if follows and (sent is None and confirmed or isinstance(sent, dict) and sent.get('url') == asked['url']):
                    if confirmed:
                        args, answered = {**args, 'cart_step': None}, asked
                    elif tracker_cart_step.said_only_now(invocation, sent):
                        raise LiveTrackerPlanError(
                            "The user's message follows the question about this cart step. If it means yes, call again with "
                            "cart_step_confirmed=true and without cart_step. If it means no, use remove_cart_step=true. If they want "
                            "something else in the cart, use remove_cart_step=true first and then send the new cart_step.",
                            code='cart_question_open')
                after_match = cart_step(invocation, args, saved['probe'])
                if (after_match is not None or confirmed) and not tracker_runs(saved):
                    raise LiveTrackerStateError(NOT_RUNNING, saved)
                if after_match is not None:
                    store.check_cart_step(ident, after_match)
                job = saved if not window_change else store.update_window(ident,workspace,_conversation(invocation),request_key=request_key,
                    duration_seconds=duration,expires_at=args.get('expires_at'),interval_seconds=args.get('interval_seconds'),
                    stop_after_match=args.get('stop_after_match'), matcher=matcher,
                    require_start_receipt='prepared_observations' in (invocation.flow_context or {}))
                if cart_change:
                    if confirmed and not tracker_cart_step.person_messages(invocation, None, _conversation(invocation)):
                        raise ValueError("Only the user can give this yes, in their chat.")
                    if after_match is not None or answered or args.get('remove_cart_step') is True:
                        store.change_cart_step(ident, workspace, _conversation(invocation), step=after_match, confirmed=bool(answered),
                                               answers=answered, request_id=tracker_cart_step.request_id(invocation),
                                               require_start_receipt='prepared_observations' in (invocation.flow_context or {}))
                    job = store.get(ident, workspace)
                running = tracker_runs(job)
                changed_interval = args.get('interval_seconds') is not None
                every = interval_text(job['interval_seconds'])
                summary = (f"Live tracker “{job['name']}” is {job['state']}. Checking every {every} until {local_time(job['expires_at'])}. "
                           if running else f"Live tracker “{job['name']}” is still {job['state']}. "
                           + (f"It checks every {every} once you resume it. " if changed_interval else ""))
                summary += (('Its alert condition was updated' + (' and will be checked in a moment' if job['state'] == 'active' else '')
                              + '; its saved source is unchanged.' if matcher is not None
                              else 'Its saved source and condition are unchanged.')
                           + (' Nothing is put in the cart any more.' if args.get('remove_cart_step') is True and after_match is None else ''))
                changed_end = duration is not None or args.get('expires_at') is not None
                cart = store.cart_step(ident)
                # A yes to buy was for the old condition, so the question is open again.
                # Of a tracker that doesn't run it is asked at the resume, because only then a number answers it.
                cart_change = cart_change or bool(running and matcher is not None and cart and cart.get('buy_limits') and tracker_cart_step.open_question(cart))
                output = {**public_tracker({**job, 'cart_step': cart_state(cart) if cart_change else tracker_cart_step.public(cart)}),
                    **({'deferred_execution': _deferred_execution_receipt(job,duration)} if running else {}),
                    'message':summary,'action_receipt':_action_receipt(action='updated',object_type='live_tracker',
                        object_id=job['id'],object_name=job['name'],summary=summary,delivery_required=True,
                        restated_by=schedule_numbers(job, interval=changed_interval or not changed_end, end=changed_end or not changed_interval)
                            if running or changed_interval and matcher is None else [],
                        must_say=cart_words(invocation, cart) if cart_change else '')}
            elif invocation.tool_name in {"stop_live_tracker", "resume_live_tracker"}:
                ident = args.get("id")
                if not isinstance(ident, str) or not ident:
                    raise ValueError(
                        "Choose a live tracker from list_live_trackers first"
                    )
                saved = store.get(ident, workspace)
                duration = args.get("duration_seconds")
                explicit_end = args.get('expires_at')
                if (invocation.tool_name == "resume_live_tracker" and saved
                        and (saved["state"] == "expired" or saved["expires_at"] <= utcnow().isoformat()) and duration is None and explicit_end is None):
                    offer = store.renewal_offer(ident, workspace, _conversation(invocation))
                    from nullion.live_tracking import timestamp
                    if (offer and offer["selected"] is None and offer["valid_until"] > timestamp(utcnow())
                            and offer["conversation_id"] == _conversation(invocation)):
                        question = (f"The previous window ended for “{saved['name']}”. How long should I continue with the same source and condition? Reply with a number:\n\n"
                                    "1. Continue for 1 more hour.\n2. Continue for 2 more hours.\n"
                                    "3. Continue for 4 more hours.\n4. Keep it stopped.")
                        extra = {"extension_choice_id": offer["id"]}
                    else:
                        extra = _duration_clarification(creating=False)
                        question = extra["clarification"]
                    return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
                        "reason": "live_tracking_needs_details", "clarification": question,
                        "tracker_id": ident, **extra,
                    }, "The previous window ended. Choose a new tracking duration.")
                job = (store.stop(ident, workspace) if invocation.tool_name == "stop_live_tracker"
                       else store.restart(ident, workspace, _conversation(invocation), duration,
                           (invocation.capsule_id or invocation.invocation_id) + ":restart:" + ident, expires_at=explicit_end)
                       if duration is not None or explicit_end is not None else store.resume(ident, workspace))
                if job is None:
                    raise ValueError("That live tracker is not in this workspace")
                summary = f"Live tracker “{job['name']}” is {job['state']}."
                if job["state"] == "active":
                    summary += (f" Checking every {interval_text(job['interval_seconds'])} until {local_time(job['expires_at'])}. "
                                + ('Stopping after the first match. ' if job.get('stop_after_match', True)
                                   else 'I’ll keep checking and alert on new changes until the end time. ')
                                + "I’ll notify you when this window ends.")
                cart = store.cart_step(ident)
                output = {
                    **public_tracker({**job, "cart_step": cart_state(cart)}),
                    **({"deferred_execution": _deferred_execution_receipt(job, duration)} if job["state"] == "active" else {}),
                    "source_status": "pending" if not job.get("checks") else job.get("last_outcome"),
                    "message": summary,
                    "action_receipt": _action_receipt(
                        action="extended" if (duration is not None or explicit_end is not None) and invocation.tool_name == "resume_live_tracker" else job["state"],
                        object_type="live_tracker",
                        object_id=job["id"],
                        object_name=job["name"],
                        summary=summary,
                        delivery_required=True,
                        restated_by=schedule_numbers(job) if job["state"] == "active" else [],
                        must_say=(cart_words(invocation, cart)
                                  if job["state"] == "active" or cart and cart["state"] == "started" else ""),
                    ),
                }
            else:
                interval = args.get("interval_seconds")
                kept = {"interval_seconds": interval} if type(interval) is int and MIN_INTERVAL <= interval <= MAX_INTERVAL else None
                if args.get("duration_seconds") is None and args.get('expires_at') is None:
                    return ToolResult(
                        invocation.invocation_id,
                        invocation.tool_name,
                        "failed",
                        _duration_clarification(kept=kept),
                        "A bounded tracking window is required",
                    )
                duration = args.get("duration_seconds")
                try:
                    tracking_deadline(duration_seconds=duration, expires_at=args.get('expires_at'))
                except ValueError as exc:
                    return ToolResult(
                        invocation.invocation_id,
                        invocation.tool_name,
                        "failed",
                        _duration_clarification(kept=kept),
                        str(exc),
                    )
                interval = args.get("interval_seconds", DEFAULT_INTERVAL)
                if type(interval) is not int or not MIN_INTERVAL <= interval <= MAX_INTERVAL:
                    return ToolResult(
                        invocation.invocation_id,
                        invocation.tool_name,
                        "failed",
                        _cadence_clarification({name: args[name] for name in ("duration_seconds", "expires_at")
                                                if args.get(name) is not None}),
                        "A supported live check interval is required",
                    )
                context = invocation.flow_context or {}
                try:
                    validate_selected_history(args.get('matcher'))
                    plan = _resolve_prepared_probe(args.get('probe'), context)
                    probe, matcher = validate_plan(plan, args.get("matcher"), registry)
                except LiveTrackerPlanError:
                    raise
                except (ValueError, KeyError, TypeError) as exc:
                    # This phase precedes any mutation. Give every structural
                    # validation failure the same bounded argument-repair contract.
                    raise LiveTrackerPlanError(str(exc), code="invalid_observation_plan") from exc
                prepared = context.get('prepared_observations')
                validate_prepared_observations(probe, matcher, prepared, context.get('observation_preparations'))
                observations = [(prepared or {}).get(json.dumps(step, ensure_ascii=False, sort_keys=True, default=str))
                                for step in probe]
                setups = []
                for index, (step, observed) in enumerate(zip(probe, observations, strict=True)):
                    try:
                        setups.append(validated_observation_setup(registry, step['tool_name'], observed))
                    except ValueError as exc:
                        raise LiveTrackerPlanError(str(exc), code='source_replay_required',
                            step=index, tool_name=step['tool_name']) from exc
                # Carry only trusted runtime session state. Tool arguments and
                # user text cannot choose another conversation's browser handle.
                source_refresh = args.get("source_refresh", DEFAULT_SOURCE_REFRESH)
                if source_refresh not in {"reuse", "navigate"}:
                    raise LiveTrackerPlanError("Choose a registered source refresh mode", code="invalid_source_refresh", allowed=["reuse", "navigate"])
                probe_contexts = []
                for step, observed, setup in zip(probe, observations, setups, strict=True):
                    source_context = {
                        key: context[key]
                        for key in ("browser_session_scope", "browser_session_owner", "browser_session_id")
                        if isinstance(context.get(key), str) and context[key]
                    }
                    schema = registry.get_spec(step["tool_name"]).input_schema or {}
                    if (source_context and "session_id" in schema.get("properties", {})
                            and isinstance(observed, dict) and isinstance(observed.get("session_id"), str)
                            and observed["session_id"]):
                        source_context["browser_session_id"] = observed["session_id"]
                    if setup:
                        # A creator's physical tab is process-local. Bind the
                        # recipe, not the creator's handle, to the worker.
                        source_context = {"observation_setup": setup, "observation_refresh": source_refresh}
                    probe_contexts.append(source_context)
                runtime_store = getattr(registry, "live_tracker_runtime_store_getter", None)
                if any(setups) and prepared is not None and callable(runtime_store):
                    # The creator's tab can show a view that its address alone does not open.
                    trial = trial_read({"probe": probe, "probe_contexts": probe_contexts, "matcher": matcher,
                                        "principal_id": invocation.principal_id,
                                        "conversation_id": _conversation(invocation)},
                                       registry=registry, runtime_store=runtime_store())
                    if "outputs" not in trial:
                        raise LiveTrackerPlanError(
                            "Opened again in a new tab, the source could not be read like the prepared read. Open it "
                            "again, show the wanted part only by pressing visible tabs or buttons, fill nothing in, wait "
                            "for text that stands only in that part, and read it again. Or use another source. If "
                            "neither works, tell the user that this page cannot be tracked and no tracker was created.",
                            code="source_not_repeatable", problem=observation_problem(trial["outcome"]))
                    observations = trial["outputs"]
                    validate_prepared_observations(probe, matcher, {
                        json.dumps(step, ensure_ascii=False, sort_keys=True, default=str): output
                        for step, output in zip(probe, observations, strict=True)})
                after_match = cart_step(invocation, args, probe)
                evaluator = getattr(registry, "live_tracker_model_client_getter", None)
                check = None
                initial_snapshot = None
                initial_record_keys = None
                if matcher["kind"] == "semantic" and prepared is not None and callable(evaluator):
                    outputs = observations
                    check = evaluate_semantic(matcher, outputs, evaluator(), first_check=True)
                    if check.status not in {"matched", "no_match"}:
                        problem = observation_problem(check)
                        raise LiveTrackerPlanError("The prepared source cannot evaluate this condition: " + problem["message"] +
                                         " Check the selected comparison history mode and unresolved facts. Repair the dedicated READ source when its coverage, readiness or required fields are incomplete.",
                                         code="semantic_condition_unresolved", problem=problem,
                                         selected_history_mode=matcher.get('history_mode', 'records'),
                                         supported_history_modes={
                                             'records': 'New records from a source declaring stable change_identity_fields.',
                                             'snapshot': 'Changes to existing values or content, compared with the previous successful observation; the first complete read establishes a baseline.',
                                             'current': 'Evaluate an availability, threshold or state condition using the current observation.'},
                                         observation_history_available="observation_history" in (check.diagnostics or {}),
                                         snapshot_history_available='snapshot_history' in (check.diagnostics or {}))
                    if check.comparison_snapshot is not None:
                        from nullion.live_tracking import snapshot_plan_binding, _semantic_packet, MAX_SEMANTIC_PACKET_CHARS
                        # Admission must reserve room for a real prior snapshot,
                        # not just a small first-observation envelope.
                        if len(_semantic_packet(matcher, outputs, previous_observations=outputs)) > MAX_SEMANTIC_PACKET_CHARS:
                            raise LiveTrackerPlanError('Narrow the source so both current and previous observations fit losslessly.',
                                code='comparison_history_too_large')
                        initial_snapshot = dict(check.comparison_snapshot)
                    elif matcher.get('history_mode', 'records') == 'records':
                        initial_record_keys = prepared_record_identity_keys(outputs)
                if matcher["kind"] == "structured" and prepared is not None:
                    check = evaluate_structured(matcher, observations, None)
                # With a cart step it starts all the same: its first check alerts and does the step.
                if (after_match is None and check is not None and check.status == "matched" and args.get("stop_after_match", False)
                        and matcher.get("history_mode", "current") != "records"):
                    # A tracker that stops at its first match would only repeat this answer at once.
                    summary = "No tracker was started, because the condition is already met."
                    return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                        "state": "already_met", "current_result": check.summary,
                        "source_preparation": {"status": "verified", "admitted_probe_count": len(probe)},
                        "message": summary + " Give the user the current result as the answer.",
                        "action_receipt": _action_receipt(
                            action="unchanged", object_type="live_tracker", object_name=str(args.get("name") or ""),
                            summary=summary, delivery_required=True)})
                if (remaining := tool_execution_remaining_seconds()) is not None and remaining < 1:
                    # The call is about to be reported as failed, so nothing may be saved after that.
                    raise LiveTrackerPlanError("Preparing this tracker took too long. No tracker was created.",
                                               code="preparation_timed_out")
                now = utcnow()
                if initial_snapshot is not None:
                    initial_snapshot['plan_binding'] = snapshot_plan_binding(probe, probe_contexts)
                job = store.create(
                    name=args.get("name"),
                    principal_id=invocation.principal_id,
                    conversation_id=_conversation(invocation),
                    workspace_id=workspace,
                    probe=probe,
                    probe_contexts=probe_contexts,
                    matcher=matcher,
                    interval_seconds=args.get("interval_seconds", DEFAULT_INTERVAL),
                    expires_at=tracking_deadline(duration_seconds=duration, expires_at=args.get('expires_at'),now=now),
                    request_key=(invocation.capsule_id or invocation.invocation_id)
                    + ":"
                    + hashlib.sha256(str(args.get("name", "")).encode()).hexdigest()[
                        :16
                    ],
                    notify_on_expiry=args.get("notify_on_expiry", True),
                    require_start_receipt="prepared_observations"
                    in (invocation.flow_context or {}),
                    initial_comparison_snapshot=initial_snapshot,
                    initial_observation_identity_keys=initial_record_keys,
                    stop_after_match=args.get('stop_after_match', False),
                    cart_step=after_match,
                    now=now,
                )
                cart = store.cart_step(job["id"])
                summary = (
                    f"Live tracker “{job['name']}” is {job['state']}. Checking every {interval_text(job['interval_seconds'])} "
                    f"until {local_time(job['expires_at'])}. "
                    + ('Stopping after the first match.' if job.get('stop_after_match', True)
                       else 'I’ll keep checking for new changes until the end time.')
                ) if job['state'] == 'active' else f"Live tracker “{job['name']}” is {job['state']}. No checks are running."
                if job['state'] == 'active':
                    hosts = _browser_probe_hosts(job)
                    if hosts:
                        summary += " Monitoring " + ", ".join(hosts) + "."
                output = {
                    **public_tracker({**job, "cart_step": cart_state(cart)}),
                    **({"deferred_execution": _deferred_execution_receipt(job, duration, job["created_at"])}
                       if job['state'] == 'active' else {}),
                    **({"source_preparation": {"status": "verified", "admitted_probe_count": len(probe)}}
                       if job['state'] == 'active' and prepared is not None else {}),
                    "message": summary,
                    "action_receipt": _action_receipt(
                        action="created" if job['state'] == 'active' else 'unchanged',
                        object_type="live_tracker",
                        object_id=job["id"],
                        object_name=job["name"],
                        summary=summary,
                        delivery_required=True,
                        restated_by=schedule_numbers(job) if job['state'] == 'active' else [],
                        must_say=cart_words(invocation, cart) if job['state'] == 'active' else "",
                        details=["I’ll alert you in this chat."] if job['state'] == 'active' else [],
                    ),
                }
            wake = getattr(registry, "live_tracker_wake", None)
            if callable(wake):
                wake()
            return ToolResult(
                invocation.invocation_id, invocation.tool_name, "completed", output
            )
        except LiveTrackerStateError as exc:
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {
                'reason': 'live_tracker_state_conflict', 'executed': False,
                'tracker_state': exc.tracker_state,
                'recovery': {'kind': 'correct_arguments',
                    'required_tool_names': ['list_live_trackers', 'update_live_tracker'],
                    'instruction': NOT_RUNNING if str(exc) == NOT_RUNNING else 'Inspect the saved tracker state. Amend an active tracker with update_live_tracker; do not restart its window or replay completed updates.'},
            }, str(exc))
        except (ValueError, KeyError, TypeError) as exc:
            if isinstance(exc, TrackingDeadlineError):
                return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed',
                    _duration_clarification(str(exc)), str(exc))
            context = invocation.flow_context or {}
            coverage_gaps = exc.validation.get("coverage_gaps", ()) if isinstance(exc, LiveTrackerPlanError) else ()
            failed_probes = [plan[gap["step"]] for gap in coverage_gaps]
            prepared = context.get('prepared_observations') or {}
            preparations = []
            for signature, receipt in (context.get('observation_preparations') or {}).items():
                if receipt.get('status') == 'ready':
                    if signature not in prepared:
                        continue
                    receipt = {**receipt, **observation_preparation(receipt['probe'], prepared[signature], registry)}
                preparations.append(receipt)
            ready = [receipt["probe"] for receipt in preparations
                     if receipt.get("status") == "ready" and receipt["probe"] not in failed_probes]
            ready_refs = [{"probe_ref": receipt["probe_ref"]} for receipt in preparations
                          if receipt.get("probe_ref") and receipt["probe"] in ready]
            repairable = [{key: receipt[key] for key in ('status','probe','supported_parameters','next_action','observed_chars','limit_chars','collection_coverage') if key in receipt}
                for receipt in preparations
                if receipt.get('status') in {'needs_source_readiness','needs_source_replay','needs_narrower_source','unsupported_source_output'}]
            repeatable = [spec.name for spec in registry.list_specs()
                if spec.side_effect_class is ToolSideEffectClass.READ and not spec.delegated_tools
                and not spec.source_artifact_extensions and not spec.source_artifact_only
                and isinstance(spec.timeout_seconds,(int,float)) and 0<spec.timeout_seconds<=30]
            return ToolResult(
                invocation.invocation_id,
                invocation.tool_name,
                "failed",
                {"reason": "live_tracker_invalid_plan",
                 **({"reason": "invalid_tool_arguments", "validation_kind": "live_tracker_invalid_plan",
                     "executed": False, "validation": exc.validation, "ready_prepared_probes": ready, "ready_probe_refs": ready_refs,
                     "recovery": {"kind": "correct_arguments", "retry_tool_name": invocation.tool_name,
                         "argument_constraints": {"validation": exc.validation,
                             "ready_prepared_probes": ready, "ready_probe_refs": ready_refs, "requires_verified_probe": True,
                             "repairable_preparations": repairable,
                             "repeatable_native_read_tools": repeatable,
                             "probe_input_schemas": {name: registry.get_spec(name).input_schema for name in
                                 {step.get("tool_name") for step in (args.get("probe") if isinstance(args.get("probe"), list) else []) if isinstance(step, dict)}
                                 if name in repeatable}}}}
                    if isinstance(exc, LiveTrackerPlanError) else {})},
                str(exc),
            )

    schemas = {
        "create_live_tracker": {
            "type": "object",
            "properties": {
                "name": {"type": "string", "maxLength": 160},
                "duration_seconds": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Full user-selected lifetime from tool acceptance, in seconds. Pass the requested duration unchanged; do not subtract setup time. No product maximum. For an exact wall-clock deadline use expires_at instead; ask when neither is known.",
                },
                "expires_at": {"type":"string","format":"date-time","description":"Explicit user-selected future deadline with time zone. Use instead of duration_seconds, never together. Setup time does not move this exact clock deadline."},
                "interval_seconds": {
                    "type": "integer",
                    "minimum": MIN_INTERVAL,
                    "maximum": MAX_INTERVAL,
                    "default": DEFAULT_INTERVAL,
                },
                "notify_on_expiry": {"type": "boolean", "default": True},
                "stop_after_match": {"type":"boolean","default":False,
                    "description":"Default false: keep checking for new changes until the mandatory end time, without continuation prompts after alerts. Use true only for an explicitly requested one-shot alert."},
                "cart_step": tracker_cart_step.SCHEMA,
                "source_refresh": {"type": "string", "enum": ["reuse", "navigate"], "default": DEFAULT_SOURCE_REFRESH,
                    "description": "Default navigate refreshes the saved source in the same worker tab for each check; it does not create another tab or restart the assistant. Choose reuse only for a verified self-updating page whose DOM stays current without navigation. Startup replay rebuilds a missing worker tab; it does not replace the saved polling plan."},
                "probe": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": 3,
                    "items": {
                        "type": "object",
                        "properties": {
                            "tool_name": {"type": "string"},
                            "arguments": {"type": "object"},
                            "probe_ref": {"type": "string"},
                        },
                        "oneOf": [{"required": ["probe_ref"]}, {"required": ["tool_name", "arguments"]}],
                        "additionalProperties": False,
                    },
                    "description": "Prefer {probe_ref} copied directly from a ready observation_preparation. With a ready probe, submit that reference without reconstructing the arguments. Otherwise use exact tested native READ tools and arguments, not code_mode or batch/delegated executors. Verify a stable observed results container or section heading through ready_selector or ready_text. Use a landmark that remains after a monitored row changes or disappears. For collections, compare returned_count and candidate_count before starting. A truncated sample cannot establish the baseline for the whole collection. Re-read the full requested coverage using a compact projection or verified complete regions, and ask before narrowing the requested coverage. Use ready_prepared_probes or repairable_preparations from a failed admission. No shell, writes, screenshots or generic gateways.",
                },
                "matcher": {
                    "type": "object",
                    "properties": {
                        "kind": {"type": "string", "enum": ["structured", "semantic"]},
                        "conditions": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "step": {"type": "integer", "minimum": 0,
                                             "description": "Zero-based index into probe. With one probe step, use 0."},
                                    "pointer": {"type": "string"},
                                    "label": {
                                        "type": "string",
                                        "maxLength": 60,
                                        "description": "Human label for the observed matching value in the alert.",
                                    },
                                    "op": {
                                        "type": "string",
                                        "enum": list(STRUCTURED_OPERATORS),
                                    },
                                    "value": {},
                                },
                                "required": ["step", "pointer", "op"],
                            },
                        },
                        "summary": {
                            "type": "string",
                            "description": "Concise alert text for a structured match.",
                        },
                        "instruction": {
                            "type": "string",
                            "description": "For semantic mode only: exact condition, target and freshness requirements. A small bounded evidence check runs per poll; no task planning. For newly appearing collection records, use a source declaring change_identity_fields: durable observation_history then identifies baseline, seen and new records across polls and restarts. For other deterministic changes prefer structured changed. For section-based conditions, preserve the section heading and scope the read to that region. Treat section membership as the label; do not require the heading to repeat in each item. Verify coverage before starting.",
                        },
                        "history_mode": {
                            "type": "string", "enum": ["current", "records", "snapshot"],
                            "description": "Choose snapshot when the condition compares an existing value or content to the previous successful reading. The first complete reading establishes a baseline. Choose records only when items must appear after the baseline and have stable change_identity_fields. Choose current when each reading stands alone, including when an already-present item can match. An explicitly excluded item is a filter in the instruction, not a baseline that excludes other existing items. Use a complete scoped read.",
                        },
                    },
                    "required": ["kind"],
                    "anyOf": [
                        {"properties": {"kind": {"enum": ["structured"]}}, "required": ["conditions", "summary"]},
                        {"properties": {"kind": {"enum": ["semantic"]}}, "required": ["instruction", "history_mode"]},
                    ],
                    "description": "Prefer structured conditions over verified source output JSON pointers, relative to the output object itself (for example /field, without an /output wrapper). Missing fields are unknown, never a match. Do not use exists for a field that contains unavailable/placeholder states; exclude those observed states explicitly. changed establishes its baseline on the first check. Use semantic only when deterministic comparisons cannot express the observed condition.",
                },
            },
            "required": ["name", "probe", "matcher"],
        },
        "list_live_trackers": {
            "type": "object",
            "properties": {
                "include_finished": {"type": "boolean", "default": True},
                "query": {
                    "type": "string",
                    "description": "Optional tracker name or id filter.",
                },
                **CHANGE_PERIOD_PROPERTIES,
            },
        },
        "stop_live_tracker": {
            "type": "object",
            "properties": {"id": {"type": "string"}},
            "required": ["id"],
        },
        "delete_live_tracker": {
            "type": "object",
            "properties": {"id": {"type": "string", "minLength": 1}},
            "required": ["id"],
            "additionalProperties": False,
        },
        "resume_live_tracker": {
            "type": "object",
            "properties": {"id": {"type": "string"}, "duration_seconds": {
                "type": "integer", "minimum": 1,
                "description": "Explicit user-selected length of a NEW window. Required for an expired tracker; omit to preserve an unexpired deadline. Never invent a duration.",
            }, "expires_at":{"type":"string","format":"date-time","description":"Explicit future end time with time zone, instead of duration_seconds."}},
            "required": ["id"],
        },
        "update_live_tracker": {"type":"object","properties":{
            "id":{"type":"string"},"duration_seconds":{"type":"integer","minimum":1,
                "description":"Full requested duration from this update's acceptance; do not subtract prior setup time."},
            "expires_at":{"type":"string","format":"date-time","description":"Exact future deadline with time zone, instead of duration_seconds."},
            "interval_seconds":{"type":"integer","minimum":MIN_INTERVAL,"maximum":MAX_INTERVAL},
            "stop_after_match":{"type":"boolean","description":"False keeps monitoring new changes until the saved deadline; true explicitly requests a one-shot alert."},
            "cart_step": tracker_cart_step.SCHEMA,
            "cart_step_confirmed":{"type":"boolean","description":"True only after the user said yes, in a later message, to the question whether the cart step may be tried on a site that wants no programs. Whether one button like “Buy tickets” may be pressed is only ever answered by a number, which Nullion reads itself. Send this without cart_step. Nullion shows that question itself below your answer, so never write it yourself."},
            "remove_cart_step":{"type":"boolean","description":"True if the user wants only the alert from now on, or answered no to that question."}},"required":["id"]},
    }
    # Both mutations use the same validated condition schema, not separate
    # vendor-specific filter parameters or natural-language routing rules.
    schemas['update_live_tracker']['properties']['matcher'] = {
        **schemas['create_live_tracker']['properties']['matcher'],
        'description': 'Complete replacement alert condition. What already meets it is reported at once. Preserve saved history_mode unless the user changes comparison semantics. Omit to retain the condition. Never change the deadline or cadence unless requested.'}
    descriptions = {
        "create_live_tracker": (
            "Create finite live tracking from tested native READ probes, never code_mode or batch/delegated executors. "
            "For browser probes, read actual results with an observed readiness landmark before creation. "
            "Reuses a small read-only source check every 15 seconds by default, "
            "independently of cron workers. Requires an explicit finite duration/deadline, with no product lifetime maximum. By default it keeps checking for new changes until that deadline, without asking to continue after each alert. "
            "Only use stop_after_match=true when the user explicitly requests a one-shot alert. "
            "Use for condition-based monitoring within any chosen finite window; use create_cron for recurring scheduled work. If the monitoring condition, lifetime or recurring intent is unclear, "
            "ask the user to choose numbered live-versus-recurring options before creating anything. Prepare and test a narrow source probe first. "
            "When the user explicitly requests creation and supplies the lifetime and check frequency, that instruction authorizes creation "
            "subject to the current permission policy. Verify the source and create the tracker; do not add a redundant confirmation question. "
            "Call it even if the source already shows the condition as met. A one-shot tracker is then not started, and the current result is returned. "
            "To amend active timing use update_live_tracker; never stop and recreate a valid saved source merely to correct its duration or cadence. "
            "For continuation of an existing saved tracker, use list_live_trackers and resume_live_tracker with its id and a user-selected new duration or expires_at; "
            "reuse its stored probe instead of creating a duplicate or preparing the source again. Request that scope when needed. "
            "If the user also asked that something is put in the cart when the condition is met, pass cart_step. Without it the tracker only alerts. If they asked to buy it, set offer_purchase in cart_step as well: they get a card with the final price, and only their answer to it orders. If they gave a highest price and want no further question before the order, use buy_limits instead. "
            "Never claim a live tracker was created if its result is a clarification or failure."
        ),
        "list_live_trackers": "List temporary live trackers, their deadlines, check frequency, current state and last check in this workspace. Distinct from recurring crons. "
            "recent_changes lists the newest changes to trackers with their local time: created, edited, stopped, resumed and deleted, "
            "made in any chat or in the app, and paused, ended or stopped after a match by Nullion itself. query does not filter it. "
            "Set changes_since and changes_until for a certain period.",
        "stop_live_tracker": "Stop one temporary live tracker by id, from current conversation context or list_live_trackers. When only one tracker is active, stop that one without asking which. Say which one was stopped. Does not delete recurring crons.",
        "delete_live_tracker": "Permanently remove one exact live tracker and cancel its future checks and alerts. Nullion then shows the user a card with Delete and Cancel, so don't ask in text first. Use list_live_trackers to resolve the target in the current workspace. Only use this when the user asks to remove the tracker permanently. Use stop_live_tracker for a tracker they may want to resume.",
        "update_live_tracker": "Amend a live tracker's alert condition (matcher), end time, cadence, stop_after_match policy, or what it puts in the cart after a match and whether it then offers the order (cart_step) in its original chat. Read the saved matcher with list_live_trackers, then pass the complete revised matcher to change which updates qualify. Reuses its id, source and observation history; does not restart or extend the window for a condition-only update. A paused, stopped, matched or expired tracker stays as it is: change its condition, cadence or stop_after_match without resuming it, and don't ask for a new end time. Set stop_after_match=false to keep alerting on new changes until the deadline, without per-alert continuation choices. Use duration_seconds for the full requested new window from acceptance, or expires_at for an exact future deadline; never both. Omitted fields keep their saved values. Only if the user wants a finished tracker to run again, use resume_live_tracker.",
        "resume_live_tracker": "Continue a matched tracker for new results, or resume a blocked or stopped tracker after its source/access issue was resolved. Reuse the saved tracker rather than creating a duplicate. Previously found results are skipped. Without duration_seconds, preserves an unexpired deadline. For an expired tracker, reuse the saved setup with an explicit user-selected duration_seconds. If no duration is known, call this tool without it to offer numbered continuation choices; do not repeat the identical failed call.",
    }
    for name, schema in schemas.items():
        try:
            registry.get_spec(name)
        except KeyError:
            pass
        else:
            continue
        registry.register(
            ToolSpec(
                name=name,
                description=descriptions[name],
                risk_level=ToolRiskLevel.MEDIUM if name == "delete_live_tracker" else ToolRiskLevel.LOW,
                side_effect_class=(
                    ToolSideEffectClass.READ
                    if name == "list_live_trackers"
                    else ToolSideEffectClass.WRITE
                ),
                requires_approval=name == "delete_live_tracker",
                permission_scope="exact_invocation" if name == "delete_live_tracker" else "global",
                handler_managed_approval=name == "delete_live_tracker",
                timeout_seconds=EVALUATION_TIMEOUT_SECONDS + SOURCE_TRIAL_SECONDS + 5 if name == "create_live_tracker" else 10,
                action_review_context=creation_review_context if name == 'create_live_tracker' else None,
                capability_tags=("live_tracking", "scheduler_inventory") if name == 'list_live_trackers' else ("live_tracking",),
                replay_safe_after_completion=name != "list_live_trackers",
                code_mode_allowed=False if name == "delete_live_tracker" else None,
                input_schema=schema,
                discovery_parameters=tuple(key for key in ("interval_seconds", "duration_seconds", "expires_at")
                                           if key in schema.get("properties", {})),
                continuation_tools=(
                    ("stop_live_tracker", "resume_live_tracker", "update_live_tracker", "delete_live_tracker")
                    if name == "list_live_trackers"
                    else ("list_live_trackers", "update_live_tracker") if name == "create_live_tracker"
                    else ("list_live_trackers", "resume_live_tracker") if name == "update_live_tracker" else ()
                ),
            ),
            invoke if name == "list_live_trackers" else recorded_from("chat", invoke),
        )
    return registry

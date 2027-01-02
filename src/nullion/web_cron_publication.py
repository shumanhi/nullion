"""Publish a prepared scheduled result to Web history without replaying its runner."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
import hashlib
import json
import logging
from pathlib import Path
import sqlite3
from tempfile import NamedTemporaryFile
import time
from typing import Callable

from cryptography.fernet import Fernet, InvalidToken

from nullion.artifacts import artifact_format_extension, file_digest
from nullion.chat_store import (
    BackgroundPublicationReceipt, _default_db_path, _default_key_path, encrypted_history_sample, get_chat_store,
)
from nullion.cron_checkpoint_journal import commit_delivered_checkpoints
from nullion.cron_delivery import cron_delivery_job_matches, record_cron_delivery_chat_turn, scheduled_task_delivery_text
from nullion.cron_scheduler_state import execution_lease, execution_result_label, load_job, save_result
from nullion.crons import CronJob
from nullion.delivery_outbox import DeliveryOutbox
from nullion.plugins.browser_plugin.browser_config import browser_recovery_receipts
from nullion.redaction import redact_text
from nullion.runtime_persistence import checkpoint_runtime_conversation_events, checkpoint_runtime_events
from nullion.saved_history import is_saved
from nullion.runtime_receipts import _busy
from nullion.secure_storage import load_or_create_fernet_key
from nullion.sqlite_connections import sqlite_connection

logger = logging.getLogger(__name__)
_RETRY_SECONDS = 1.0
# The value of `cron_web_publication_pending` for a result that stands in the chat while only its records are still open.
SHOWN = "shown"
_RESULT_FIELDS = frozenset({
    "execution_outcome", "response_fulfilled", "response_presentation",
    "cron_report_failed", "cron_report_partial", "cron_run_failed", "cron_delivery_failed",
    "cron_artifact_failure_stage", "cron_failure_notice",
    "cron_source_verification_required", "cron_source_verification_satisfied", "cron_delivery_status",
    "cron_delivery_mode", "cron_alert_delivery_mode", "cron_alert_delivery_reason",
    "cron_alert_delivery_decision", "cron_pending_file_updates", "reason",
    "reached_iteration_limit", "cron_delivery_partial_success",
})
_CHANGED_REPORT = "cron_report_changed_before_web_publication"
_CHANGED_ROUTE = "cron_changed_before_web_publication"
_FAILURE_NOTICE_SUFFIX = "-notice"


def _path(runtime_path: Path) -> Path:
    return runtime_path.with_name(f"{runtime_path.stem}.web-cron-publication.db")


def web_cron_failure_notice_id(run_id: str) -> str:
    return f"{run_id}{_FAILURE_NOTICE_SUFFIX}"


def web_cron_publication_pending(
    runtime_path: Path, *, run_id: str | None = None, job_id: str | None = None,
    run_stamp: str | None = None, matches_only: bool = False,
) -> bool | None:
    """Recognize prepared results without reading their encrypted content."""
    path = _path(Path(runtime_path))
    if not path.exists():
        return False
    clauses = ["json_extract(payload,'$.status')='pending'"]
    values = []
    if run_id is not None:
        clauses.append("group_id IN (?,?)")
        values.extend((run_id, web_cron_failure_notice_id(run_id)))
    if job_id is not None:
        clauses.append("json_extract(payload,'$.cron_id')=?")
        values.append(job_id)
    if run_stamp is not None:
        clauses.append("json_extract(payload,'$.run_stamp')=?")
        values.append(run_stamp)
    if matches_only:
        clauses.append("json_extract(payload,'$.holds_match_admission')=1")
    try:
        with sqlite_connection(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.1) as conn:
            row = conn.execute(
                "SELECT 1 FROM delivery_outbox WHERE " + " AND ".join(clauses) + " LIMIT 1", values,
            ).fetchone()
            return row is not None
    except sqlite3.Error as error:
        if _busy(error):
            # The caller must keep its decision retryable while this is unknown.
            return None
        if "no such table" in str(error):
            return False
        logger.warning("Could not inspect pending scheduled Web publication status", exc_info=True)
        return None


def web_cron_publication_status(runtime_path: Path, run_id: str) -> str | None:
    """Return how far a prepared result is. None means that this can't be told now."""
    path = _path(Path(runtime_path))
    if not path.exists():
        return None
    try:
        with sqlite_connection(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.1) as conn:
            row = conn.execute("SELECT json_extract(payload,'$.status') FROM delivery_outbox WHERE group_id=?", (run_id,)).fetchone()
        return row[0] if row else None
    except sqlite3.Error as error:
        if not _busy(error):
            logger.warning("Could not read how far a scheduled Web publication is", exc_info=True)
        return None


def snapshot_verified_file(path: Path, expected_digest: str) -> Path | None:
    """Copy and verify one byte stream before the Web response can open it."""
    snapshot_path = None
    verified = False
    digest = hashlib.sha256()
    try:
        with path.open("rb") as source, NamedTemporaryFile(prefix="nullion-cron-artifact-", delete=False) as snapshot:
            snapshot_path = Path(snapshot.name)
            for block in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(block)
                snapshot.write(block)
        verified = digest.hexdigest() == expected_digest
        return snapshot_path if verified else None
    except OSError:
        return None
    finally:
        if not verified and snapshot_path is not None:
            remove_artifact_snapshot(snapshot_path)


def remove_artifact_snapshot(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        logger.warning("Could not remove a temporary scheduled Web artifact snapshot", exc_info=True)


@dataclass
class WebCronPublication:
    runtime: object
    health_path: Path | None
    publish_live: Callable[..., None]
    describe_artifacts: Callable[..., list[dict]]

    def __post_init__(self) -> None:
        runtime_path = getattr(self.runtime, "checkpoint_path", None)
        self.outbox = DeliveryOutbox(_path(Path(runtime_path)) if runtime_path else None, index_pending=True)

    @staticmethod
    def _cipher() -> Fernet:
        return Fernet(load_or_create_fernet_key(
            _default_key_path(), encrypted_sample=lambda: encrypted_history_sample(_default_db_path())))

    def prepare(
        self, job: CronJob, conversation_id: str, target: str, visible_text: str,
        context_text: str, artifacts: list[dict], result: dict, *, run_id: str, run_label: str,
        notice_only: bool = False,
    ) -> str:
        approval_status_id = result.get('cron_continuation_approval_id') if notice_only else None
        if approval_status_id is not None:
            from nullion.agent_turn_limits import AGENT_TURN_LIMIT_EXTENSION_ACTION, AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
            from nullion.approval_resume import approval_resume_claimed

            if not isinstance(approval_status_id, str):
                return 'failed'
            approval = self.runtime.store.get_approval_request(approval_status_id)
            if (artifacts or result.get('reason') != 'scheduled_continuation_not_started'
                    or conversation_id != target or not conversation_id.startswith('web:') or approval is None
                    or approval.requested_by != conversation_id or approval.status.value != 'approved'
                    or approval.action != AGENT_TURN_LIMIT_EXTENSION_ACTION
                    or approval.request_kind != AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
                    or approval.context.get('cron_id') != job.id
                    or run_id != f'scheduled-continuation-{approval_status_id}'
                    or not approval_resume_claimed(self.runtime, approval_status_id)):
                return 'failed'
        with self.outbox.claim(run_id) as acquired:
            if not acquired:
                return "deferred"
            record = self.outbox.get(run_id)
            if record is None:
                selected = {}
                verified = None if notice_only else (result.get("cron_report_content_receipt") or {}).get("files")
                for artifact in artifacts:
                    path = Path(artifact["path"])
                    try:
                        digest = file_digest(path)
                    except OSError:
                        return "failed"
                    if isinstance(verified, dict) and verified.get(str(path.resolve())) != digest:
                        return "failed"
                    selected[str(path)] = digest
                if ((result.get("execution_outcome") or {}).get("completion_verified") is True
                        and isinstance(verified, dict)
                        and {str(Path(path).resolve()): digest for path, digest in selected.items()} != verified):
                    return "failed"
                payload = {
                    "job": job.to_dict(), "conversation_id": conversation_id, "target": target,
                    "visible_text": redact_text(visible_text), "context_text": redact_text(context_text),
                    "artifacts": artifacts, "file_digests": selected,
                    "result": {k: v for k, v in result.items() if k in _RESULT_FIELDS},
                    "browser_choices": browser_recovery_receipts(result.get("tool_results")),
                    "created_at": datetime.now(UTC).isoformat(), "run_label": run_label, "notice_only": notice_only,
                }
                if approval_status_id is not None:
                    payload['approval_status'] = True
                elif notice_only:
                    payload["parent_run_id"] = run_id.removesuffix(_FAILURE_NOTICE_SUFFIX)
                encrypted = self._cipher().encrypt(json.dumps(payload).encode()).decode("ascii")
                pending = {"status": "pending", "attempts": 0, "retry_at": 0, "prepared": encrypted}
                if approval_status_id is None:
                    pending.update(cron_id=job.id, run_stamp=job.last_run,
                        holds_match_admission=not notice_only and result.get("cron_alert_delivery_mode") == "verified_matches_only")
                self.outbox.enqueue(run_id, pending)
            elif record["status"] == "published":
                return "saved"
            elif record["status"] != "pending":
                return "failed_published"
            else:
                payload = self._prepared_payload(record)
            status = self._settle(run_id, payload)
            if status != "deferred" and payload.get("records_open"):
                result["cron_web_publication_pending"] = SHOWN
            if status == "saved":
                result.pop("cron_pending_file_updates", None)
            return status

    def _prepared_payload(self, record: dict) -> dict:
        return json.loads(self._cipher().decrypt(record["prepared"].encode()))

    def recover_due(self) -> None:
        if self.outbox.path is not None and not self.outbox.path.exists():
            return
        for run_id in self.outbox.due():
            with self.outbox.claim(run_id) as acquired:
                if not acquired:
                    continue
                record = self.outbox.get(run_id)
                if not record or record["status"] != "pending":
                    continue
                try:
                    payload = self._prepared_payload(record)
                    job = CronJob.from_dict(payload["job"])
                except (InvalidToken, KeyError, TypeError, ValueError):
                    self.outbox.put(run_id, {**record, "status": "quarantined"})
                    logger.warning("Could not read a saved scheduled Web publication", exc_info=True)
                    continue
                try:
                    if payload.get('approval_status') is True:
                        self._settle(run_id, payload, recovered=True)
                        continue
                    with execution_lease(self.health_path, job.id, timeout_seconds=0.1) as owned:
                        if not owned:
                            self._retry(run_id)
                            continue
                        self._settle(run_id, payload, recovered=True)
                except sqlite3.Error as error:
                    self._retry(run_id)
                    if not _busy(error):
                        logger.warning("Could not lock a scheduled Web publication", exc_info=True)
                except Exception:
                    self._retry(run_id)
                    logger.warning("Could not resume a scheduled Web publication", exc_info=True)

    def _retry(self, run_id: str) -> None:
        existing = self.outbox.get(run_id)
        if existing and existing["status"] == "pending":
            self.outbox.put(run_id, {**existing, "retry_at": time.time() + _RETRY_SECONDS})

    @staticmethod
    def _bound_artifact_links(payload: dict) -> list[dict]:
        attachments = []
        for artifact in payload["artifacts"]:
            digest = payload["file_digests"][artifact["path"]]
            url = f"/api/artifacts/cron-{digest}-{artifact['id']}"
            bound = {**artifact, "url": url}
            if artifact.get("preview_url"):
                bound["preview_url"] = f"{url}/preview"
            attachments.append(bound)
        return attachments

    def _verified_artifacts(self, payload: dict) -> list[dict] | None:
        paths = tuple(payload["file_digests"])
        try:
            if all(file_digest(Path(path)) == payload["file_digests"][path] for path in paths):
                # Only paths authorized and sealed at preparation can be
                # replayed. Preserve their exact formats through descriptor lookup.
                descriptors = self.describe_artifacts(
                    paths, principal_id=payload["conversation_id"],
                    requested_extensions=tuple(map(artifact_format_extension, paths)),
                ) if paths else []
                if descriptors == payload["artifacts"]:
                    return self._bound_artifact_links(payload)
        except OSError:
            pass
        return None

    def _settle(self, run_id: str, payload: dict, *, recovered: bool = False) -> str:
        turn_id = f"cron-web-{run_id}"
        conv_id = payload["conversation_id"]
        receipt = None
        try:
            store = get_chat_store(timeout_seconds=0.1)
            receipt = store.background_publication_receipt(conv_id, turn_id)
            failure_reason = ""
            if receipt is None:
                job = CronJob.from_dict(payload["job"])
                if recovered and self.health_path is not None and payload.get('approval_status') is not True:
                    current = self._current_job(job)
                    if not cron_delivery_job_matches(job, current):
                        self._complete(run_id, None, payload, failure_reason=_CHANGED_ROUTE)
                        return "failed_published"
                artifacts = self._verified_artifacts(payload)
                visible_text = payload["visible_text"]
                if artifacts is None:
                    failure_reason = _CHANGED_REPORT
                    matches_only = payload["result"].get("cron_alert_delivery_mode") == "verified_matches_only"
                    if matches_only:
                        self._complete(run_id, None, payload, failure_reason=failure_reason)
                        return "failed_published"
                    visible_text = scheduled_task_delivery_text(
                        job, "The report file changed before it could be published.", run_label=payload["run_label"],
                    )
                    artifacts = []
                failure = bool(failure_reason)
                metadata = {"web_publication_id": turn_id, "artifacts": artifacts}
                receipt, inserted = store.save_background_publication(
                    conv_id, turn_id, visible_text, metadata=metadata, failed=failure,
                )
                if inserted:
                    self.publish_live(conv_id, visible_text, artifacts=artifacts, publication_id=turn_id,
                                      failed=receipt.failed, published_at=receipt.published_at)
            self._complete(run_id, receipt, payload, failure_reason=_CHANGED_REPORT if receipt.failed else "")
        except Exception as error:
            busy = isinstance(error, sqlite3.Error) and _busy(error)
            if not busy:
                logger.warning("Could not settle scheduled Web publication", exc_info=True)
                if receipt is None and not recovered:
                    self.outbox.put(run_id, {"status": "rejected"})
                    return "failed"
            self._retry(run_id)
            if receipt is None:
                return "deferred"
            # It stands in the chat, so the person has it. Only the records still have to follow.
            payload["records_open"] = True
        return "failed_published" if receipt.failed else "saved"

    def _current_job(self, job: CronJob) -> CronJob | None:
        return load_job(self.health_path, job.id)

    def _complete(
        self, run_id: str, receipt: BackgroundPublicationReceipt | None, payload: dict, *, failure_reason: str,
    ) -> None:
        from nullion.audit import make_audit_record
        from nullion.events import make_event
        from nullion.tracker_status import finish_check

        message_id = receipt.message_id if receipt is not None else None
        if payload["notice_only"]:
            if self.health_path is not None and payload.get('approval_status') is not True:
                job = CronJob.from_dict(payload["job"])
                parent_run_id = payload.get("parent_run_id") or run_id.removesuffix(_FAILURE_NOTICE_SUFFIX)
                result = {**payload["result"], "cron_failure_notice_sent": receipt is not None}
                finish_check(self.health_path, job, parent_run_id, result,
                             settle_failure_notice=True, timeout_seconds=0.1)
                save_result(self.health_path, job, execution_result_label(result), timeout_seconds=0.1)
            self.outbox.put(run_id, {"status": "failed_terminal" if failure_reason else "published",
                                     "message_id": message_id})
            return
        job = CronJob.from_dict(payload["job"])
        result = dict(payload["result"])
        failure = bool(failure_reason)
        if failure:
            result.update(cron_delivery_status="failed", cron_delivery_failed=True, cron_run_failed=True,
                          cron_user_output_delivered=receipt is not None,
                          response_fulfilled=False, reason=failure_reason)
            result.pop("execution_outcome", None)
        event_type = "cron.delivery.failed" if failure else "cron.delivery.saved"
        published_at = receipt.published_at if receipt is not None else payload["created_at"]
        stamp = datetime.fromisoformat(published_at)
        facts = {"cron_id": job.id, "cron_name": job.name, "workspace_id": job.workspace_id,
                 "delivery_channel": "web", "delivery_target": payload["target"], "conversation_id": payload["conversation_id"],
                 "publication_id": run_id, "history_message_id": message_id}
        if failure:
            facts["reason"] = result["reason"]
        event = make_event(event_type, "cron_scheduler", facts)
        audit = make_audit_record(event_type, "cron_scheduler", facts)
        event.event_id = audit.record_id = f"cron-web-{run_id}"
        event.created_at = audit.created_at = stamp
        store = self.runtime.store
        if not is_saved(store, "events", event.event_id, timeout_seconds=0.1):
            store.add_event(event)
        if not is_saved(store, "audit_records", audit.record_id, timeout_seconds=0.1):
            store.add_audit_record(audit)
        if not failure:
            context = record_cron_delivery_chat_turn(
                store, job, conversation_id=payload["conversation_id"], delivery_channel="web",
                delivery_target=payload["target"], delivered_text=payload["context_text"],
                browser_recovery_choices=payload["browser_choices"], publication_id=event.event_id,
                published_at=published_at, artifacts=self._bound_artifact_links(payload),
            )
        path = getattr(self.runtime, "checkpoint_path", None)
        if path is not None:
            checkpoint_runtime_events(store, path, (event,), audit_records=(audit,), timeout_seconds=0.1)
            if not failure and context:
                checkpoint_runtime_conversation_events(store, path, conversation_events=(context,), timeout_seconds=0.1)
        else:
            self.runtime.checkpoint()
        if self.health_path is not None:
            if not failure and result.get("cron_pending_file_updates"):
                current = self._current_job(job)
                if cron_delivery_job_matches(job, current) and current.last_run == job.last_run:
                    commit_delivered_checkpoints(result)
            finish_check(self.health_path, job, run_id, result, timeout_seconds=0.1)
            save_result(self.health_path, job, execution_result_label(result), timeout_seconds=0.1)
        elif not failure:
            commit_delivered_checkpoints(result)
        self.outbox.put(run_id, {"status": "failed_terminal" if failure else "published", "message_id": message_id})

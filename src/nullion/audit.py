"""Audit log foundation for Project Nullion."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import uuid4

from nullion.redaction import redact_value


@dataclass(slots=True)
class AuditRecord:
    record_id: str
    action: str
    actor: str
    created_at: datetime
    details: dict


def make_audit_record(action: str, actor: str, details: dict | None = None) -> AuditRecord:
    return AuditRecord(
        record_id=uuid4().hex,
        action=action,
        actor=actor,
        created_at=datetime.now(UTC),
        details={} if details is None else redact_value(dict(details)),
    )

"""Transport acknowledgements are distinct from remote acceptance.

A non-idempotent send may be replayed only when transport facts prove it did
not reach the server, or a structured rejection explicitly permits retry.
"""
from __future__ import annotations

from contextvars import ContextVar
from pathlib import Path

delivery_boundary_check = ContextVar('delivery_boundary_check', default=None)
delivery_request_id = ContextVar('delivery_request_id', default=None)


class UnconfirmedDelivery(RuntimeError):
    def __init__(self, *, status='unknown', confirmed=(), uncertain=(), unsent=(), message_ids=(),
                 partial_text=False):
        reason = 'attachment_upload_failed' if status == 'failed' else 'delivery_acknowledgement_unknown'
        if status == 'partial':
            reason = 'partial_text_delivery' if partial_text else 'partial_attachment_delivery'
        super().__init__(reason)
        self.partial_text = partial_text
        self.text_status = status if partial_text else None
        self.status = status
        self.confirmed = tuple(str(p) for p in confirmed)
        self.uncertain = tuple(str(p) for p in uncertain)
        self.unsent = tuple(str(p) for p in unsent)
        self.message_ids = tuple(str(value) for value in message_ids if value is not None)
        self.notice_sent = False
        self.notice_attempted = False
        self.confirmed_text = False
        self.any_output_confirmed = False
        self.confirmed_notice = None

    def notice(self):
        if self.confirmed_notice is not None:
            return self.confirmed_notice
        if self.partial_text:
            parts = ["Only part of the message is confirmed. The rest may still arrive."
                     if (self.text_status or self.status) == "unknown" else
                     "Only part of the message was delivered. The rest could not be delivered."]
            if self.confirmed:
                parts.append(f"Files delivered — {len(self.confirmed)}.")
            if self.uncertain:
                parts.append(f"Files still unconfirmed — {len(self.uncertain)}. They may still arrive.")
            if self.unsent:
                parts.append(f"Files not sent — {len(self.unsent)}.")
            return " ".join(parts)
        if self.status == 'failed' or (self.status == 'partial' and self.confirmed_text and not self.confirmed):
            return "The message was delivered, but the file upload failed." if self.confirmed_text else "The file upload failed."
        if self.status == 'partial':
            return (f'{len(self.confirmed)} file(s) were confirmed delivered; the remaining files were not delivered. '
                'I stopped the batch and will not resend the confirmed files automatically.')
        prefix = f'{len(self.confirmed)} file(s) were confirmed delivered. ' if self.confirmed else ''
        return (prefix + 'The platform has not confirmed the remaining delivery. It may still arrive. '
            'I will not resend automatically because that could create duplicates.')

    def progress(self):
        return {'status': self.status, 'confirmed_artifacts': list(self.confirmed),
            'uncertain_artifacts': list(self.uncertain), 'unsent_artifacts': list(self.unsent),
            'message_ids': list(self.message_ids), 'confirmed_text': self.confirmed_text,
            **({'any_output_confirmed': True} if self.any_output_confirmed else {}),
            **({'partial_text': True} if self.partial_text else {})}


class DeliveryRevoked(UnconfirmedDelivery):
    def __init__(self, reason):
        super().__init__(status='partial')
        self.args = (reason,)


def check_delivery_boundary():
    check = delivery_boundary_check.get()
    if check is not None and (reason := check()):
        raise DeliveryRevoked(reason)


def send_error_replay_safety(exc):
    """Use exception types/HTTP metadata; never parse provider error prose."""
    import httpx
    chain, seen = [], set()
    current = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current)); chain.append(current)
        current = current.__cause__ or current.__context__
    # A read/write/protocol failure can follow acceptance; it outranks a
    # nested connection failure in a provider wrapper.
    if any(isinstance(e, (httpx.ReadTimeout, httpx.WriteTimeout, httpx.ReadError,
            httpx.WriteError, httpx.RemoteProtocolError)) for e in chain):
        return 'unknown'
    if any(isinstance(e, (httpx.ConnectTimeout, httpx.ConnectError, httpx.PoolTimeout)) for e in chain):
        return 'retry'
    response = getattr(exc, 'response', None)
    # SDKs expose native HTTP response status through status_code or status;
    # never interpret string/business state or truthy non-numeric values.
    candidates = (getattr(response, 'status_code', None), getattr(exc, 'status_code', None),
        response.get('status_code') if isinstance(response, dict) else None,
        getattr(response, 'status', None), getattr(exc, 'status', None))
    code = next((value for value in candidates if type(value) is int and 100 <= value <= 599), None)
    if code in {400, 401, 403, 404, 413, 422}:
        return 'rejected'
    if code == 429:
        return 'retry'
    if isinstance(exc, (TimeoutError, ConnectionError, httpx.TransportError)) or code in {408, 409, 425, 500, 502, 503, 504}:
        return 'unknown'
    if isinstance(exc, (FileNotFoundError, PermissionError)):
        return 'rejected'
    return 'unknown'


async def deliver_text_parts(parts, send_one):
    """Send in order. Preserve the accepted prefix if a later part fails."""
    accepted = []
    for part in parts:
        try:
            acknowledged = await send_one(part)
            if acknowledged is False:
                if not accepted:
                    return False
                raise UnconfirmedDelivery(status="partial", partial_text=True)
        except DeliveryRevoked as exc:
            if accepted:
                exc.partial_text = exc.any_output_confirmed = True
                exc.text_status = 'partial'
                exc.message_ids = tuple(str(value) for value in accepted if value is not None)
            raise
        except Exception as exc:
            if not accepted:
                raise
            status = (exc.status if isinstance(exc, UnconfirmedDelivery)
                      else "unknown" if send_error_replay_safety(exc) == "unknown" else "partial")
            failure = UnconfirmedDelivery(status=status, partial_text=True, message_ids=accepted)
            failure.any_output_confirmed = True
            raise failure from exc
        accepted.append(acknowledged)
    return bool(accepted)


async def deliver_attachment_batch(paths, send_one):
    """Retain acknowledgement progress; stop before replaying an uncertain file."""
    paths = tuple(Path(p) for p in paths)
    confirmed, identities = [], []
    for index, path in enumerate(paths):
        try:
            sent = await send_one(index, path)
        except UnconfirmedDelivery as exc:
            exc.confirmed = tuple(str(p) for p in confirmed)
            revoked = isinstance(exc, DeliveryRevoked)
            exc.uncertain = () if revoked else (str(path),)
            exc.unsent = tuple(str(p) for p in paths[index if revoked else index + 1:])
            exc.message_ids = tuple(identities)
            raise
        except Exception as exc:
            if confirmed:
                raise UnconfirmedDelivery(status='partial', confirmed=confirmed,
                    unsent=paths[index:], message_ids=identities) from exc
            raise
        confirmed.append(path)
        identity = getattr(sent, 'message_id', None)
        if identity is not None:
            identities.append(str(identity))
    return identities

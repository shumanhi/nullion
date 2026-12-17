"""Adapt Gmail's structured FULL payload to Python's MIME body selection."""

from base64 import b64decode, b64encode
from binascii import Error as Base64Error
from email.message import EmailMessage

from pydantic import BaseModel, Field, ValidationError


class _Header(BaseModel):
    name: str
    value: str


class _Body(BaseModel):
    data: str | None = None


class _Part(BaseModel):
    mime_type: str | None = Field(default=None, validation_alias="mimeType")
    filename: str = ""
    headers: list[_Header] = Field(default_factory=list)
    body: _Body | None = None
    parts: list[object] = Field(default_factory=list)

    def mime_message(self) -> EmailMessage:
        message = EmailMessage()
        headers = {header.name.casefold(): header.value for header in self.headers
                   if "\r" not in header.value and "\n" not in header.value}
        content_type = headers.get("content-type") or self.mime_type
        if content_type:
            message["Content-Type"] = content_type
        elif self.parts:
            message.make_mixed()
        for name in ("content-disposition", "content-id"):
            if name in headers:
                message[name] = headers[name]
        if self.filename and message.get_content_disposition() is None:
            message["Content-Disposition"] = "attachment"
        if self.parts:
            message.set_payload([child for part in self.parts if (child := _parse_mime_part(part)) is not None])
        elif self.body and self.body.data:
            data = self.body.data
            try:
                decoded = b64decode(data + "=" * (-len(data) % 4), altchars=b"-_", validate=True)
            except (Base64Error, ValueError):
                return message
            if message.get_content_maintype() == "text" and not message.get_content_charset():
                message.set_param("charset", "utf-8")
            message["Content-Transfer-Encoding"] = "base64"
            message.set_payload(b64encode(decoded).decode("ascii"))
        return message


def _parse_mime_part(payload):
    try:
        return _Part.model_validate(payload, strict=True).mime_message()
    except (ValidationError, ValueError, RecursionError):
        return None


def gmail_body_alternatives(payload) -> list[tuple[str, str]]:
    message = _parse_mime_part(payload)
    if message is None:
        return []
    alternatives = []
    for kind in ("plain", "html"):
        part = message.get_body(preferencelist=(kind,))
        if part is None:
            continue
        try:
            text = part.get_content(errors="replace")
        except (LookupError, UnicodeError):
            text = (part.get_payload(decode=True) or b"").decode("utf-8", errors="replace")
        if text.strip():
            alternatives.append((part.get_content_type(), text))
    return alternatives

"""Adapt Gmail's structured FULL payload to Python's MIME body selection."""

from base64 import b64decode, b64encode
from binascii import Error as Base64Error
from email.message import EmailMessage

from pydantic import AliasPath, BaseModel, Field, ValidationError


class _Header(BaseModel):
    name: str
    value: str


class _Part(BaseModel):
    mime_type: str | None = Field(default=None, validation_alias="mimeType")
    filename: str = ""
    headers: list[_Header] = Field(default_factory=list)
    # A malformed body must not invalidate this part's headers or Content-ID.
    body_data: object = Field(default=None, validation_alias=AliasPath("body", "data"))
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
            message.set_payload([_parse_mime_part(part) for part in self.parts])
        elif isinstance(self.body_data, str) and self.body_data:
            data = self.body_data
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
        message = _Part.model_validate(payload, strict=True).mime_message()
        if message.get_content_maintype() == "text" and (message.is_multipart() or not message.get_payload()):
            # Keep the slot and Content-ID for multipart/related. An absent
            # or undecodable text part isn't a candidate for get_body(), even
            # inside a nested alternative. Never promote a related sibling.
            message.set_type("application/octet-stream")
        return message
    except (ValidationError, ValueError, RecursionError):
        placeholder = EmailMessage()
        placeholder.set_default_type("application/octet-stream")
        return placeholder


def gmail_body_alternatives(payload) -> list[tuple[str, str]]:
    message = _parse_mime_part(payload)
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

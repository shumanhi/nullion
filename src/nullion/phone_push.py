"""Alerts on a phone while the app is closed, sent as Web Push (RFC 8030, 8291 and 8292).

The text is encrypted for the browser that shows it, so the push service of Apple, Google, Mozilla or Microsoft sees
when and how much is sent, but not what.
"""
from __future__ import annotations

import json
import logging
import os
import struct
import time
from urllib.parse import urlsplit

import httpx
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec, utils
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from nullion.phone_envelopes import b64, public_text, unb64

logger = logging.getLogger(__name__)
# A phone names the address itself, and this computer must not call just any address for it.
_SERVICES = ("push.apple.com", "fcm.googleapis.com", "push.services.mozilla.com", "notify.windows.com")
_CONTACT = "https://nullion.ai"
_KEEP_SECONDS = 24 * 3600
_MAX_TEXT = 180


def valid_subscription(value: object) -> dict | None:
    """The parts of a browser's subscription that are needed, or None if it is none."""
    try:
        address = urlsplit(value["endpoint"])
        keys = {name: str(value["keys"][name]) for name in ("p256dh", "auth")}
        host = address.hostname or ""
        if (address.scheme != "https" or address.port not in (None, 443) or address.username
                or not any(host == service or host.endswith(f".{service}") for service in _SERVICES)
                or len(value["endpoint"]) > 2000 or len(unb64(keys["auth"])) != 16):
            return None
        ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), unb64(keys["p256dh"]))
    except (KeyError, TypeError, ValueError, AttributeError):
        return None
    return {"endpoint": value["endpoint"], "keys": keys}


def encrypt(text: bytes, keys: dict) -> bytes:
    """One aes128gcm record that only the subscribed browser can open."""
    theirs, auth = unb64(keys["p256dh"]), unb64(keys["auth"])
    own = ec.generate_private_key(ec.SECP256R1())
    ours, salt = unb64(public_text(own)), os.urandom(16)
    shared = own.exchange(ec.ECDH(), ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), theirs))
    secret = HKDF(hashes.SHA256(), 32, auth, b"WebPush: info\0" + theirs + ours).derive(shared)
    key = HKDF(hashes.SHA256(), 16, salt, b"Content-Encoding: aes128gcm\0").derive(secret)
    nonce = HKDF(hashes.SHA256(), 12, salt, b"Content-Encoding: nonce\0").derive(secret)
    return salt + struct.pack("!IB", 4096, len(ours)) + ours + AESGCM(key).encrypt(nonce, text + b"\x02", None)


def authorization(endpoint: str, key: ec.EllipticCurvePrivateKey) -> str:
    """Proves to the push service that the alert comes from the computer the phone subscribed to."""
    address = urlsplit(endpoint)
    signed = ".".join(b64(json.dumps(part).encode()) for part in (
        {"typ": "JWT", "alg": "ES256"},
        {"aud": f"{address.scheme}://{address.netloc}", "exp": int(time.time()) + 12 * 3600, "sub": _CONTACT}))
    r, s = utils.decode_dss_signature(key.sign(signed.encode(), ec.ECDSA(hashes.SHA256())))
    return f"vapid t={signed}.{b64(r.to_bytes(32, 'big') + s.to_bytes(32, 'big'))}, k={public_text(key)}"


def alert_text(text: str) -> str:
    """The beginning of a message in one line, without its Markdown signs."""
    line = " ".join(text.replace("**", "").replace("`", "").replace("#", "").split())
    return line if len(line) <= _MAX_TEXT else line[:_MAX_TEXT - 1].rstrip() + "…"


async def send_alert(subscription: dict, key: ec.EllipticCurvePrivateKey, text: str, request: str | None = None) -> bool:
    """Send one alert, with ``request`` about a request for an OK. False means that this phone no longer wants any."""
    body = encrypt(json.dumps({"text": alert_text(text), **({"request": request} if request else {})}).encode(), subscription["keys"])
    try:
        async with httpx.AsyncClient(timeout=15, follow_redirects=False) as client:
            reply = await client.post(subscription["endpoint"], content=body, headers={
                "Authorization": authorization(subscription["endpoint"], key), "Content-Encoding": "aes128gcm",
                "Content-Type": "application/octet-stream", "TTL": str(_KEEP_SECONDS), "Urgency": "high"})
    except httpx.HTTPError as error:
        logger.info("An alert could not be sent (%s)", type(error).__name__)
        return True
    if reply.status_code >= 400:
        logger.info("The push service refused an alert (status %s)", reply.status_code)
    return reply.status_code not in (404, 410)

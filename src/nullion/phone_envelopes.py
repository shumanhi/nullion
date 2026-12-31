"""Keys of this computer and the sealed envelopes that go through the meeting server.

An envelope is sealed with a key that only this computer and one phone can make (ECDH P-256, HKDF, AES-GCM). The meeting
server therefore can neither read nor replace a connection offer, and the direct connection is bound to the phone.

Without a direct way the messages themselves are sealed, with a key made for that one connection. Each carries its
number, so the server can't repeat, leave out or reorder any without ending the connection.
"""
import base64
import json
import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def read_json(text: str | bytes) -> dict | None:
    """An object from somebody we don't trust, or None. Deeply nested JSON raises an error of its own in Python."""
    try:
        message = json.loads(text)
    except (ValueError, RecursionError):
        return None
    return message if isinstance(message, dict) else None


def new_private_key() -> str:
    key = ec.generate_private_key(ec.SECP256R1())
    return key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                             serialization.NoEncryption()).decode()


def load_private_key(pem: str) -> ec.EllipticCurvePrivateKey:
    return serialization.load_pem_private_key(pem.encode(), None)


def public_text(key: ec.EllipticCurvePrivateKey) -> str:
    return b64(key.public_key().public_bytes(serialization.Encoding.X962,
                                             serialization.PublicFormat.UncompressedPoint))


def envelope_key(own: ec.EllipticCurvePrivateKey, phone: str, purpose: str, secret: bytes = b"") -> AESGCM:
    theirs = ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), unb64(phone))
    # An empty salt equals 32 zero bytes, here as in the browser.
    return AESGCM(HKDF(hashes.SHA256(), 32, secret or None, f"nullion-phone/1 {purpose}".encode())
                  .derive(own.exchange(ec.ECDH(), theirs)))


def session_key(own: ec.EllipticCurvePrivateKey, phone: str) -> AESGCM:
    """For one connection. Nobody who gets the lasting keys later can open what was sent."""
    return envelope_key(own, phone, f"session {phone}.{public_text(own)}")


def offers_only_data(sdp: str) -> bool:
    """Whether a connection offer has the data channel and nothing else, no sound and no video."""
    return [line.split(" ", 1)[0] for line in sdp.splitlines() if line.lstrip().startswith("m=")] == ["m=application"]


def seal(key: AESGCM, message: dict, direction: bytes = b"mac>phone") -> str:
    iv = os.urandom(12)
    return b64(iv + key.encrypt(iv, json.dumps(message).encode(), direction))


def unseal(key: AESGCM, sealed: str, direction: bytes = b"phone>mac") -> dict | None:
    """The message, or None if it was not sealed with this key."""
    try:
        raw = unb64(sealed)
        return read_json(key.decrypt(raw[:12], raw[12:], direction))
    except (InvalidTag, ValueError):
        return None

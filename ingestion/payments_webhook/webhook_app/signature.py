"""HMAC-SHA256 webhook signatures (same scheme as most payment providers).

Header:  X-FD-Signature: t=<unix seconds>,v1=<hex hmac>
Signed:  f"{t}.{raw body}"  with the shared secret.

- the timestamp is inside the signature, so an attacker cannot replay an old request with a fresh timestamp
- requests older/newer than TOLERANCE_S are refused (replay window)
- several secrets may be active at once, so the secret can be rotated without downtime
"""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Sequence

HEADER = "x-fd-signature"
TOLERANCE_S = 300


class SignatureError(Exception):
    pass


def sign(secret: bytes, body: bytes, timestamp: int) -> str:
    mac = hmac.new(secret, f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={mac}"


def verify(secrets: Sequence[bytes], body: bytes, header: str | None, now: int, tolerance: int = TOLERANCE_S) -> None:
    if not header:
        raise SignatureError("missing signature header")
    parts: dict[str, list[str]] = {}
    for item in header.split(","):
        key, sep, value = item.strip().partition("=")
        if sep:
            parts.setdefault(key, []).append(value)
    try:
        timestamp = int(parts["t"][0])
    except (KeyError, ValueError):
        raise SignatureError("missing or bad timestamp") from None
    if abs(now - timestamp) > tolerance:
        raise SignatureError("timestamp outside tolerance (possible replay)")
    candidates = parts.get("v1", [])
    if not candidates:
        raise SignatureError("missing v1 signature")
    signed = f"{timestamp}.".encode() + body
    for secret in secrets:
        expected = hmac.new(secret, signed, hashlib.sha256).hexdigest()
        if any(hmac.compare_digest(expected, c) for c in candidates):
            return
    raise SignatureError("signature mismatch")

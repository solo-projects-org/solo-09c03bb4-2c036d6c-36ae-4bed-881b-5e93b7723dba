"""Helpers for WARC record identifiers and payload digests.

WARC record ids are usually written as ``<urn:uuid:...>``.  We key the
global index by a normalized form so references match whether or not the
angle brackets are present.

Payload digests are normally ``sha1:<RFC3548 base32>`` (the WARC / warcio
convention), but real-world files frequently use hexadecimal or base64.
All comparisons are done on raw digest bytes.
"""

from __future__ import annotations

import base64
import hashlib
import re
from typing import Dict, Optional, Tuple

_SHA1_HEX_RE = re.compile(r"^[0-9a-fA-F]{40}$")
_HEX_RE = re.compile(r"^[0-9a-fA-F]+$")


def normalize_record_id(value: Optional[str]) -> str:
    """Return the canonical key for a WARC-Record-ID / WARC-Refers-To value."""
    if value is None:
        return ""
    v = value.strip()
    # WARC ids / refers-to are commonly wrapped in angle brackets.
    if len(v) >= 2 and v[0] == "<" and v[-1] == ">":
        v = v[1:-1].strip()
    return v


def short_id(value: Optional[str], length: int = 13) -> str:
    """Compact, human-readable rendering of a record id."""
    key = normalize_record_id(value)
    if key.startswith("urn:uuid:"):
        key = key[len("urn:uuid:"):]
    if len(key) > length:
        return key[:8] + "…" + key[-4:]
    return key


def parse_digest(declaration: Optional[str]) -> Optional[Tuple[str, bytes]]:
    """Parse a WARC named digest.

    Returns ``(algorithm, raw_digest_bytes)`` or ``None`` when the value
    cannot be decoded.  Supports hex, base32 (WARC default) and base64.
    """
    if not declaration:
        return None
    text = declaration.strip()
    if not text:
        return None

    if ":" in text:
        algo, raw_value = text.split(":", 1)
        algo = algo.strip().lower()
        raw_value = raw_value.strip()
    else:
        # Bare digest: guess SHA-1 because this tool is built around it.
        algo, raw_value = "sha1", text

    if not raw_value:
        return None

    decoded: Optional[bytes] = None

    # 1) hexadecimal (40 chars for sha1, but accept any even-length hex)
    if len(raw_value) % 2 == 0 and _HEX_RE.match(raw_value):
        try:
            candidate = bytes.fromhex(raw_value)
            if algo == "sha1" and len(candidate) == 20:
                decoded = candidate
            elif algo != "sha1":
                decoded = candidate
        except ValueError:
            decoded = None

    # 2) RFC 3548 / WARC base32 (warcio's default encoding)
    if decoded is None:
        try:
            padded = raw_value.upper() + "=" * ((8 - len(raw_value) % 8) % 8)
            candidate = base64.b32decode(padded, casefold=True)
            if candidate:
                decoded = candidate
        except (ValueError, base64.binascii.Error):
            decoded = None

    # 3) standard / urlsafe base64
    if decoded is None:
        for decoder in (base64.b64decode, base64.urlsafe_b64decode):
            try:
                candidate = decoder(raw_value, validate=True)
                if candidate:
                    decoded = candidate
                    break
            except (ValueError, base64.binascii.Error):
                continue

    if decoded is None:
        return None

    # Sanity check against the named algorithm when hashlib knows it.
    try:
        expected_size = hashlib.new(algo).digest_size
    except (ValueError, TypeError):
        expected_size = None
    if expected_size is not None and len(decoded) != expected_size:
        return None

    return algo, decoded


def digest_is_valid_for(declaration: Optional[str], actual: Dict[str, bytes]) -> bool:
    """Check one declaration against a mapping of algorithm -> raw digest."""
    parsed = parse_digest(declaration)
    if parsed is None:
        return False
    algo, wanted = parsed
    got = actual.get(algo)
    if got is None:
        try:
            h = hashlib.new(algo)
        except (ValueError, TypeError):
            return False
        # Caller did not precompute this algorithm; cannot verify here.
        return False
    return hmac_compare(wanted, got)


def hmac_compare(a: bytes, b: bytes) -> bool:
    import hmac

    return hmac.compare_digest(a, b)


def bytes_to_base32_sha1(raw: bytes) -> str:
    return "sha1:" + base64.b32encode(raw).decode("ascii")


def bytes_to_hex_sha1(raw: bytes) -> str:
    return "sha1:" + raw.hex()

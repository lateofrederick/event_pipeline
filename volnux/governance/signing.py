"""HMAC-SHA256 signing and verification for governance wire messages.

Shared wire contract between the Volnux Engine and the Volnux Platform backend:

* Secret env var: ``VOLNUX_WIRE_SECRET`` (optional; when unset or empty,
  signing and verification are skipped for backwards-compatible unsigned mode).
* Canonical payload bytes::

      json.dumps(
          {k: v for k, v in data.items() if k != "signature"},
          sort_keys=True,
          separators=(",", ":"),
          default=str,
      ).encode("utf-8")

* Signature: ``hmac.new(secret.encode("utf-8"), canonical_bytes, hashlib.sha256).hexdigest()``
  stored under the ``"signature"`` key.
* Verification: constant-time comparison via ``hmac.compare_digest``.
"""

import hashlib
import hmac
import json
import os
from typing import Any, Dict, Mapping, Optional

from volnux.exceptions import ImproperlyConfigured

WIRE_SECRET_ENV: str = "VOLNUX_WIRE_SECRET"
ENV_NAME_ENV: str = "VOLNUX_ENV"
ALLOW_UNSIGNED_WIRE_ENV: str = "VOLNUX_ALLOW_UNSIGNED_WIRE"
MIN_PRODUCTION_SECRET_BYTES: int = 32
SIGNATURE_FIELD: str = "signature"
_ENVELOPE_EXCLUDED_FIELDS = frozenset(
    {SIGNATURE_FIELD, "id", "_backend_class", "schema_version"}
)


class WireSignatureError(ValueError):
    """Raised when a governance wire payload fails HMAC-SHA256 verification."""


def _is_production_env() -> bool:
    return os.environ.get(ENV_NAME_ENV, "").strip().lower() == "production"


def _allow_unsigned_wire() -> bool:
    return os.environ.get(ALLOW_UNSIGNED_WIRE_ENV, "").strip().lower() in (
        "1",
        "true",
    )


def get_wire_secret() -> Optional[str]:
    """Return the configured wire signing secret, or ``None`` if unset/empty.

    Raises:
        ValueError: If ``VOLNUX_WIRE_SECRET`` is set to a whitespace-only value.
        ImproperlyConfigured: In production (``VOLNUX_ENV=production``) when
            ``VOLNUX_ALLOW_UNSIGNED_WIRE`` is not enabled and
            ``VOLNUX_WIRE_SECRET`` is missing or shorter than 32 bytes.
    """
    secret = os.environ.get(WIRE_SECRET_ENV)
    if secret is not None and secret != "" and not secret.strip():
        raise ValueError("VOLNUX_WIRE_SECRET must not be whitespace-only")

    if _is_production_env() and not _allow_unsigned_wire():
        if not secret:
            raise ImproperlyConfigured(
                "VOLNUX_WIRE_SECRET must be set in production "
                "(or set VOLNUX_ALLOW_UNSIGNED_WIRE=true to explicitly allow unsigned mode)"
            )
        if len(secret.encode("utf-8")) < MIN_PRODUCTION_SECRET_BYTES:
            raise ImproperlyConfigured(
                f"VOLNUX_WIRE_SECRET must be at least {MIN_PRODUCTION_SECRET_BYTES} bytes in production"
            )

    return secret if secret else None


def canonical_payload_bytes(data: Mapping[str, Any]) -> bytes:
    """Serialize ``data`` (excluding transport envelope keys) into deterministic UTF-8 bytes."""
    return json.dumps(
        {k: v for k, v in data.items() if k not in _ENVELOPE_EXCLUDED_FIELDS},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")


def compute_signature(data: Mapping[str, Any], secret: str) -> str:
    """Compute the hex-encoded HMAC-SHA256 signature for ``data``."""
    return hmac.new(
        secret.encode("utf-8"),
        canonical_payload_bytes(data),
        hashlib.sha256,
    ).hexdigest()


def sign_payload(
    data: Mapping[str, Any], *, secret: Optional[str] = None
) -> Dict[str, Any]:
    """Return a copy of ``data`` signed with HMAC-SHA256 when a secret is active.

    When no secret is provided and ``VOLNUX_WIRE_SECRET`` is unset/empty,
    returns a shallow copy of ``data`` unchanged (no ``signature`` key added).
    """
    resolved_secret = secret if secret is not None else get_wire_secret()
    payload = dict(data)
    if not resolved_secret:
        return payload
    payload[SIGNATURE_FIELD] = compute_signature(payload, resolved_secret)
    return payload


def verify_payload(
    data: Mapping[str, Any], *, secret: Optional[str] = None
) -> bool:
    """Verify the HMAC-SHA256 ``signature`` field on ``data``.

    Returns ``True`` when no secret is configured (unsigned mode) or when the
    provided signature matches the expected HMAC in constant time. Returns
    ``False`` if a secret is active and the signature is missing, non-string,
    or invalid.
    """
    resolved_secret = secret if secret is not None else get_wire_secret()
    if not resolved_secret:
        return True
    provided = data.get(SIGNATURE_FIELD)
    if not isinstance(provided, str) or not provided:
        return False
    expected = compute_signature(data, resolved_secret)
    return hmac.compare_digest(provided, expected)

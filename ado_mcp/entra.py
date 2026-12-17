"""Microsoft Entra access-token checks for Azure DevOps delegated sign-in.

Gemini sends the Entra access token as ``Authorization: Bearer``. This module
verifies that token against the tenant's published signing keys before the
server forwards it to Azure DevOps. The raw token is not stored.
"""

from __future__ import annotations

import base64
import json
import logging
import re
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Optional, Sequence

import httpx
import jwt
from jwt import PyJWK, PyJWTError

logger = logging.getLogger(__name__)

# Azure DevOps resource id and its application URI. Entra sets one of these as `aud`.
ADO_RESOURCE_AUDIENCES = frozenset(
    {
        "499b84ac-1321-427f-aa17-267ca6975798",
        "https://app.vssps.visualstudio.com",
    }
)
_ALLOWED_AUDIENCES = frozenset(audience.lower() for audience in ADO_RESOURCE_AUDIENCES)

TENANT_ID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)

JwksFetcher = Callable[[str], Mapping[str, Any]]


class EntraTokenError(ValueError):
    """Raised when a bearer token is not an acceptable Entra access token."""


@dataclass(frozen=True)
class EntraAccessToken:
    """Verified claims needed to forward the token and scope staged plans."""

    tid: str
    subject: str


def parse_entra_tenants(raw: str | Sequence[str]) -> tuple[str, ...]:
    """Parses and validates a comma-separated or sequence allowlist of tenant IDs."""
    if isinstance(raw, str):
        entries = [part.strip() for part in raw.split(",")]
    else:
        entries = [str(part).strip() for part in raw]

    tenants: list[str] = []
    seen: set[str] = set()
    for entry in entries:
        if not entry:
            continue
        if not TENANT_ID_RE.fullmatch(entry):
            raise ValueError(
                f"Invalid Entra tenant ID '{entry}'. Expected a GUID from the directory overview."
            )
        normalized = entry.lower()
        if normalized not in seen:
            tenants.append(normalized)
            seen.add(normalized)
    return tuple(tenants)


def looks_like_jwt(token: str) -> bool:
    """True when the token has a JWT header. Used to avoid treating a PAT as an Entra token."""
    parts = token.split(".")
    if len(parts) != 3 or not all(parts):
        return False
    try:
        header = json.loads(_b64url_decode(parts[0]))
    except (ValueError, json.JSONDecodeError):
        return False
    return isinstance(header, dict) and isinstance(header.get("alg"), str)


def _b64url_decode(segment: str) -> bytes:
    pad = "=" * (-len(segment) % 4)
    return base64.urlsafe_b64decode(segment + pad)


def _decode_json_segment(segment: str) -> dict[str, Any]:
    try:
        value = json.loads(_b64url_decode(segment))
    except (ValueError, json.JSONDecodeError) as exc:
        raise EntraTokenError("Malformed token") from exc
    if not isinstance(value, dict):
        raise EntraTokenError("Malformed token")
    return value


def fetch_entra_jwks(tenant: str) -> Mapping[str, Any]:
    """Loads the tenant's v2.0 signing keys. `tenant` must already be an allowlisted GUID."""
    if not TENANT_ID_RE.fullmatch(tenant):
        raise EntraTokenError("Invalid tenant")
    url = f"https://login.microsoftonline.com/{tenant}/discovery/v2.0/keys"
    try:
        with httpx.Client(timeout=10.0) as client:
            response = client.get(url)
            response.raise_for_status()
            body = response.json()
    except (httpx.HTTPError, ValueError) as exc:
        raise EntraTokenError("Could not load Entra signing keys") from exc
    if not isinstance(body, dict) or not isinstance(body.get("keys"), list):
        raise EntraTokenError("Could not load Entra signing keys")
    return body


class EntraTokenVerifier:
    """Verifies Entra access tokens for the configured tenant allowlist."""

    def __init__(
        self,
        tenants: str | Sequence[str],
        *,
        jwks_fetcher: Optional[JwksFetcher] = None,
        leeway_seconds: int = 60,
        cache_ttl_seconds: int = 3600,
    ) -> None:
        parsed = parse_entra_tenants(tenants)
        if not parsed:
            raise ValueError(
                "ADO_ENTRA_TENANTS must list at least one Microsoft Entra tenant ID when ADO_TOKEN_MODE=entra."
            )
        self.tenants = frozenset(parsed)
        self._fetcher = jwks_fetcher or fetch_entra_jwks
        self._leeway = leeway_seconds
        self._cache_ttl = cache_ttl_seconds
        self._cache: dict[str, tuple[float, dict[str, dict[str, Any]]]] = {}
        self._lock = threading.Lock()

    def verify(self, token: str) -> EntraAccessToken:
        """Validates signature, issuer, expiry, audience, and tenant. Returns the stable subject."""
        parts = token.split(".")
        if len(parts) != 3:
            raise EntraTokenError("Malformed token")
        header = _decode_json_segment(parts[0])
        if header.get("alg") != "RS256":
            raise EntraTokenError("Unsupported token algorithm")
        kid = header.get("kid")
        if not isinstance(kid, str) or not kid:
            raise EntraTokenError("Token is missing a signing key id")

        unverified = _decode_json_segment(parts[1])
        tenant = unverified.get("tid")
        if not isinstance(tenant, str) or tenant.lower() not in self.tenants:
            raise EntraTokenError("Tenant is not allowed")
        tenant = tenant.lower()

        jwk = self._key_for(tenant, kid)
        issuer = f"https://login.microsoftonline.com/{tenant}/v2.0"
        try:
            claims = jwt.decode(
                token,
                PyJWK.from_dict(jwk).key,
                algorithms=["RS256"],
                leeway=self._leeway,
                options={"verify_aud": False, "verify_iss": False, "require": ["exp", "iss", "tid"]},
            )
        except PyJWTError as exc:
            raise EntraTokenError("Invalid token") from exc

        signed_iss = claims.get("iss")
        if not isinstance(signed_iss, str) or signed_iss.lower() != issuer:
            raise EntraTokenError("Invalid issuer")

        signed_tid = claims.get("tid")
        if not isinstance(signed_tid, str) or signed_tid.lower() != tenant:
            raise EntraTokenError("Tenant is not allowed")

        audiences = claims.get("aud")
        if isinstance(audiences, str):
            audiences = [audiences]
        if not isinstance(audiences, list) or not any(
            isinstance(item, str) and item.lower() in _ALLOWED_AUDIENCES for item in audiences
        ):
            raise EntraTokenError("Invalid audience")

        subject = claims.get("oid") or claims.get("sub")
        if not isinstance(subject, str) or not subject.strip():
            raise EntraTokenError("Token is missing a subject")
        return EntraAccessToken(tid=tenant, subject=subject.strip())

    def _key_for(self, tenant: str, kid: str) -> dict[str, Any]:
        keys = self._keys(tenant, force=False)
        if kid not in keys:
            keys = self._keys(tenant, force=True)
        try:
            return keys[kid]
        except KeyError as exc:
            raise EntraTokenError("Unknown signing key") from exc

    def _keys(self, tenant: str, *, force: bool) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        with self._lock:
            cached = self._cache.get(tenant)
            if cached and not force and now - cached[0] < self._cache_ttl:
                return cached[1]
        document = self._fetcher(tenant)
        parsed = _index_jwks(document)
        with self._lock:
            self._cache[tenant] = (now, parsed)
        return parsed


def _index_jwks(document: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    raw_keys = document.get("keys") if isinstance(document, Mapping) else None
    if not isinstance(raw_keys, list):
        raise EntraTokenError("Could not load Entra signing keys")
    indexed: dict[str, dict[str, Any]] = {}
    for key in raw_keys:
        if not isinstance(key, dict):
            continue
        if key.get("kty") != "RSA":
            continue
        if key.get("use") not in (None, "sig"):
            continue
        if key.get("alg") not in (None, "RS256"):
            continue
        kid = key.get("kid")
        if isinstance(kid, str) and kid:
            indexed[kid] = key
    if not indexed:
        raise EntraTokenError("Could not load Entra signing keys")
    return indexed

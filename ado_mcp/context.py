"""Per-request multi-tenant Azure DevOps credential and configuration context."""

from __future__ import annotations

import hashlib
import os
import re
from contextvars import ContextVar, Token
from dataclasses import dataclass
from datetime import date, datetime
from typing import Literal, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

# Azure DevOps organization names: alphanumeric start, up to 128 chars of [A-Za-z0-9._-], no ".."
ORG_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


CredentialScheme = Literal["pat", "bearer"]


@dataclass(frozen=True)
class RequestADOContext:
    """Caller-supplied Azure DevOps configuration bound to the active HTTP request."""

    org: Optional[str] = None
    pat: Optional[str] = None
    default_assigned_to: Optional[str] = None
    timezone: Optional[str] = None
    credential_scheme: CredentialScheme = "pat"
    # Stable Entra identity (tenant id + object id). Set only for bearer credentials
    # so staged plans survive access-token refresh. Never the raw token.
    tenant_key: Optional[str] = None


_REQUEST_ADO_CONTEXT: ContextVar[Optional[RequestADOContext]] = ContextVar(
    "ado_mcp_request_context",
    default=None,
)


def set_request_context(ctx: RequestADOContext) -> Token[Optional[RequestADOContext]]:
    """Binds a RequestADOContext for the current async task / worker thread."""
    return _REQUEST_ADO_CONTEXT.set(ctx)


def reset_request_context(token: Token[Optional[RequestADOContext]]) -> None:
    """Restores the previous RequestADOContext after a request completes."""
    _REQUEST_ADO_CONTEXT.reset(token)


def get_request_context() -> Optional[RequestADOContext]:
    """Returns the active RequestADOContext, or None (e.g. in stdio mode)."""
    return _REQUEST_ADO_CONTEXT.get()


def validate_org_name(org: str) -> str:
    """Validates an Azure DevOps organization identifier to prevent SSRF / path traversal."""
    cleaned = org.strip()
    if not cleaned or ".." in cleaned or not ORG_NAME_RE.fullmatch(cleaned):
        raise ValueError(
            "Invalid Azure DevOps organization name. Must be 1-128 characters starting with "
            "a letter or digit and containing only letters, digits, '.', '_', or '-'."
        )
    return cleaned


def validate_timezone(tz: str) -> str:
    """Validates an IANA timezone identifier (e.g. 'America/Los_Angeles', 'UTC')."""
    cleaned = tz.strip()
    if not cleaned:
        raise ValueError("Timezone must be a non-empty IANA timezone name (e.g., 'America/Los_Angeles').")
    try:
        ZoneInfo(cleaned)
    except (ZoneInfoNotFoundError, KeyError, ValueError) as exc:
        raise ValueError(
            f"Invalid IANA timezone '{cleaned}'. Example valid values: 'America/Los_Angeles', 'America/New_York', 'UTC'."
        ) from exc
    return cleaned


def resolve_timezone(explicit: Optional[str] = None) -> Optional[str]:
    """
    Resolves the effective IANA timezone name for date calculations.

    Precedence:
      1. Explicit tool argument (`timezone`)
      2. Per-request HTTP context (`X-ADO-Timezone` header)
      3. Server environment variable (`ADO_TIMEZONE`)
      4. None (falls back to system local date)
    """
    if explicit is not None and explicit.strip():
        return validate_timezone(explicit)
    ctx = _REQUEST_ADO_CONTEXT.get()
    if ctx and ctx.timezone:
        return validate_timezone(ctx.timezone)
    env_tz = os.environ.get("ADO_TIMEZONE", "").strip()
    if env_tz:
        return validate_timezone(env_tz)
    return None


def resolve_today(
    timezone: Optional[str] = None,
    *,
    now_utc: Optional[datetime] = None,
) -> date:
    """Returns today's calendar date in the caller's or server's configured IANA timezone."""
    tz_name = resolve_timezone(timezone)
    if tz_name:
        tz = ZoneInfo(tz_name)
        if now_utc is not None:
            return now_utc.astimezone(tz).date()
        return datetime.now(tz).date()
    if now_utc is not None:
        return now_utc.date()
    return date.today()


def resolve_ado_config() -> tuple[str, str]:
    """
    Resolves (org, pat) for the current operation.

    Precedence (each resolved independently):
      1. Per-request HTTP context (URL path `/orgs/<org>/mcp` or `X-ADO-Org`, and `X-API-Key` / `X-ADO-PAT`).
      2. Server environment variables (`ADO_ORG`, `ADO_PAT`) for local stdio or single-tenant deployments.
    """
    ctx = _REQUEST_ADO_CONTEXT.get()

    raw_org = (ctx.org if ctx and ctx.org else "") or os.environ.get("ADO_ORG", "").strip()
    pat = (ctx.pat if ctx and ctx.pat else "") or os.environ.get("ADO_PAT", "").strip()

    bearer = bool(ctx and ctx.credential_scheme == "bearer")
    missing: list[str] = []
    if not raw_org:
        if bearer:
            missing.append("Azure DevOps organization (pass via URL /orgs/<org>/mcp)")
        else:
            missing.append(
                "Azure DevOps organization (pass via URL /orgs/<org>/mcp, X-ADO-Org header, or ADO_ORG env var)"
            )
    if not pat:
        if bearer:
            missing.append("Azure DevOps access token (Authorization: Bearer)")
        else:
            missing.append(
                "Azure DevOps PAT (pass via X-API-Key or X-ADO-PAT header, or ADO_PAT env var)"
            )
    if missing:
        raise ValueError("Missing required Azure DevOps credentials: " + "; ".join(missing) + ".")

    org = validate_org_name(raw_org)
    return org, pat


def resolve_assigned_to(explicit: Optional[str]) -> Optional[str]:
    """
    Resolves System.AssignedTo for a newly created work item.

    - Explicit non-None value always wins (including "" to force unassigned).
    - Otherwise uses the caller's optional X-ADO-Assigned-To request header if present.
    - Defaults to None (unassigned) — never a hardcoded personal identity.
    """
    if explicit is not None:
        return explicit
    ctx = _REQUEST_ADO_CONTEXT.get()
    if ctx and ctx.default_assigned_to:
        return ctx.default_assigned_to
    return None


def compute_tenant_fingerprint(org: str, pat: str) -> str:
    """Computes a non-reversible SHA-256 tenant scope key without storing the PAT."""
    payload = f"{org.strip().lower()}\0{pat}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def resolve_tenant_fingerprint() -> str:
    """
    Tenant scope key for staged plans.

    PAT callers keep the org+PAT fingerprint. Bearer callers use the verified Entra
    tenant and object id so a refreshed access token still matches the staged plan.
    The raw bearer token is never part of the key.
    """
    org, secret = resolve_ado_config()
    ctx = _REQUEST_ADO_CONTEXT.get()
    if ctx and ctx.credential_scheme == "bearer":
        if not ctx.tenant_key:
            raise ValueError("Missing Entra tenant identity for bearer credential.")
        payload = f"{org.strip().lower()}\0bearer\0{ctx.tenant_key}".encode("utf-8")
        return hashlib.sha256(payload).hexdigest()
    return compute_tenant_fingerprint(org, secret)

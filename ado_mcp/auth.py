"""Multi-tenant ASGI authentication, org path routing, and request-context middleware."""

from __future__ import annotations

import hmac
import logging
import os
import re
from typing import Sequence
from urllib.parse import parse_qs, unquote

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from ado_mcp.context import (
    CredentialScheme,
    RequestADOContext,
    reset_request_context,
    set_request_context,
    validate_org_name,
    validate_timezone,
)
from ado_mcp.entra import EntraAccessToken, EntraTokenError, EntraTokenVerifier, looks_like_jwt

logger = logging.getLogger(__name__)

FORBIDDEN_QUERY_SECRET_KEYS = frozenset(
    {"token", "access_token", "api_key", "apikey", "auth", "pat", "ado_pat"}
)

ORG_ROUTE_RE = re.compile(r"^/orgs/(?P<org>[^/]+)(?P<rest>/.*)$")


def parse_auth_tokens(raw: str | Sequence[str]) -> tuple[str, ...]:
    """
    Parses one or more server invite tokens.

    Supports both plain tokens (`abc123`) and optionally labeled tokens (`alice:abc123`)
    so operators can identify and revoke individual friends' tokens in env files.
    """
    if isinstance(raw, str):
        entries = [part.strip() for part in raw.split(",")]
    else:
        entries = [str(part).strip() for part in raw]

    tokens: list[str] = []
    seen: set[str] = set()
    for entry in entries:
        if not entry:
            continue
        if ":" in entry:
            _, token = entry.split(":", 1)
            token = token.strip()
        else:
            token = entry
        if token and token not in seen:
            tokens.append(token)
            seen.add(token)
    return tuple(tokens)


def _matches_any_token(presented: str, expected_tokens: Sequence[str]) -> bool:
    """Constant-time check across all configured tokens without short-circuiting."""
    if not presented or not expected_tokens:
        return False
    matched = False
    for candidate in expected_tokens:
        if hmac.compare_digest(presented, candidate):
            matched = True
    return matched


class MultiTenantMCPMiddleware:
    """
    ASGI middleware providing multi-tenant routing, invite-token auth, and per-request ADO context.

    Supported endpoints:
      - `GET /health` — unauthenticated health probe
      - `/orgs/<org><mcp_path>` — multi-tenant MCP endpoint (extracts `<org>` and rewrites to `<mcp_path>`)
      - `<mcp_path>` — standard MCP endpoint (uses `X-ADO-Org` header or `ADO_ORG` env fallback)

    Authentication modes:
      1. Server invite-token mode (`require_server_token=True`, default):
         - Server invite token via `Authorization: Bearer <invite_token>` or `X-Auth-Token: <invite_token>`
           (or `X-API-Key: <invite_token>` when neither is set, preserving single-tenant compatibility).
         - Per-request Azure DevOps PAT via `X-API-Key: <ado_pat>` (Claude Custom Connectors) or `X-ADO-PAT: <ado_pat>`.
      2. PAT-only mode (`require_server_token=False`, `allow_unauthenticated=False`):
         - Caller sends only their Azure DevOps PAT via `Authorization: Bearer <ado_pat>`, `X-API-Key`,
           `X-Auth-Token`, or `X-ADO-PAT`. Missing PAT returns `401 Unauthorized`.
      3. Local unauthenticated testing (`require_server_token=False`, `allow_unauthenticated=True`):
         - Extracts per-request headers if present and allows env-var fallback.
      4. Entra bearer mode (`entra_verifier` set, `ADO_TOKEN_MODE=entra`):
         - Invite-token matches are still handled by mode 1, unchanged.
         - A bearer value that is not an invite token and is an Entra JWT is verified and
           forwarded to Azure DevOps as Bearer. The organization comes only from `/orgs/<org>/mcp`.
         - PAT-only mode is unchanged for values that are not JWTs.
    """

    def __init__(
        self,
        app: ASGIApp,
        *,
        expected_tokens: Sequence[str] = (),
        mcp_path: str = "/mcp",
        require_server_token: bool = True,
        allow_unauthenticated: bool = False,
        public_paths: tuple[str, ...] = ("/health",),
        entra_verifier: EntraTokenVerifier | None = None,
    ) -> None:
        normalized_tokens = parse_auth_tokens(expected_tokens)
        if require_server_token and not normalized_tokens:
            raise ValueError(
                "At least one server auth token must be provided when require_server_token=True."
            )
        self.app = app
        self.expected_tokens = normalized_tokens
        self.mcp_path = "/" + mcp_path.strip("/")
        self.require_server_token = require_server_token
        self.allow_unauthenticated = allow_unauthenticated
        self.public_paths = public_paths
        self.entra_verifier = entra_verifier

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        method = scope.get("method", "").upper()

        if path in self.public_paths and method in ("GET", "HEAD"):
            await self.app(scope, receive, send)
            return

        # Reject credentials passed in URL query strings per MCP security spec
        query_string = scope.get("query_string", b"").decode("latin-1")
        if query_string:
            qs = parse_qs(query_string, keep_blank_values=True)
            lowered_keys = {k.lower() for k in qs}
            if lowered_keys & FORBIDDEN_QUERY_SECRET_KEYS:
                response = JSONResponse(
                    {
                        "error": (
                            "Credentials in URL query parameters are not permitted. "
                            "Pass secrets via Authorization or X-API-Key headers."
                        )
                    },
                    status_code=400,
                )
                await response(scope, receive, send)
                return

        # Extract optional /orgs/<org>/mcp path prefix and rewrite scope to mcp_path
        path_org: str | None = None
        downstream_scope = scope
        match = ORG_ROUTE_RE.match(path)
        if match:
            rest = match.group("rest").rstrip("/") or "/"
            if rest == self.mcp_path:
                raw_org = unquote(match.group("org"))
                try:
                    path_org = validate_org_name(raw_org)
                except ValueError as exc:
                    response = JSONResponse({"error": str(exc)}, status_code=400)
                    await response(scope, receive, send)
                    return
                downstream_scope = dict(scope)
                downstream_scope["path"] = self.mcp_path
                if "raw_path" in downstream_scope:
                    downstream_scope["raw_path"] = self.mcp_path.encode("latin-1")

        headers = {
            k.decode("latin-1").lower(): v.decode("latin-1")
            for k, v in scope.get("headers", [])
        }

        auth_header = headers.get("authorization", "").strip()
        bearer_token = auth_header[7:].strip() if auth_header.lower().startswith("bearer ") else ""
        x_auth_token = headers.get("x-auth-token", "").strip()
        x_api_key = headers.get("x-api-key", "").strip()
        x_ado_pat = headers.get("x-ado-pat", "").strip()
        x_ado_org_raw = headers.get("x-ado-org", "").strip()
        x_ado_assigned_to = headers.get("x-ado-assigned-to", "").strip() or None
        x_ado_timezone_raw = headers.get("x-ado-timezone", "").strip()

        request_pat: str | None = None
        credential_scheme: CredentialScheme = "pat"
        tenant_key: str | None = None
        entra_claims = self._verified_entra_token(bearer_token)
        if entra_claims is _ENTRA_REJECTED:
            response = JSONResponse(
                {"error": "Unauthorized"},
                status_code=401,
                headers={"WWW-Authenticate": 'Bearer realm="ado-mcp"'},
            )
            await response(scope, receive, send)
            return
        if isinstance(entra_claims, EntraAccessToken):
            request_pat = bearer_token
            credential_scheme = "bearer"
            tenant_key = f"{entra_claims.tid}:{entra_claims.subject}"
        elif self.require_server_token:
            if bearer_token:
                presented_server_token = bearer_token
                api_key_used_as_server_token = False
            elif x_auth_token:
                presented_server_token = x_auth_token
                api_key_used_as_server_token = False
            elif x_api_key:
                presented_server_token = x_api_key
                api_key_used_as_server_token = True
            else:
                presented_server_token = ""
                api_key_used_as_server_token = False

            if not _matches_any_token(presented_server_token, self.expected_tokens):
                response = JSONResponse(
                    {"error": "Unauthorized"},
                    status_code=401,
                    headers={"WWW-Authenticate": 'Bearer realm="ado-mcp"'},
                )
                await response(scope, receive, send)
                return

            if x_ado_pat:
                request_pat = x_ado_pat
            elif x_api_key and not api_key_used_as_server_token:
                request_pat = x_api_key
        else:
            request_pat = x_ado_pat or x_api_key or x_auth_token or bearer_token or None
            if not self.allow_unauthenticated and not request_pat and not os.environ.get("ADO_PAT", "").strip():
                response = JSONResponse(
                    {
                        "error": (
                            "Unauthorized: provide an Azure DevOps PAT via "
                            "Authorization: Bearer <PAT> or X-API-Key header."
                        )
                    },
                    status_code=401,
                    headers={"WWW-Authenticate": 'Bearer realm="ado-mcp"'},
                )
                await response(scope, receive, send)
                return

        request_org = path_org
        # Entra callers have no header slot for the org. Do not honor X-ADO-Org for them.
        if credential_scheme != "bearer" and not request_org and x_ado_org_raw:
            try:
                request_org = validate_org_name(x_ado_org_raw)
            except ValueError as exc:
                response = JSONResponse({"error": str(exc)}, status_code=400)
                await response(scope, receive, send)
                return

        request_timezone: str | None = None
        if x_ado_timezone_raw:
            try:
                request_timezone = validate_timezone(x_ado_timezone_raw)
            except ValueError as exc:
                response = JSONResponse({"error": str(exc)}, status_code=400)
                await response(scope, receive, send)
                return

        ctx = RequestADOContext(
            org=request_org,
            pat=request_pat,
            default_assigned_to=x_ado_assigned_to,
            timezone=request_timezone,
            credential_scheme=credential_scheme,
            tenant_key=tenant_key,
        )
        ctx_token = set_request_context(ctx)
        try:
            await self.app(downstream_scope, receive, send)
        finally:
            reset_request_context(ctx_token)

    def _verified_entra_token(self, bearer_token: str):
        """
        Returns verified Entra claims when this bearer should be forwarded.

        Invite tokens win first, including the unlikely case where one is shaped like a JWT.
        When Entra mode is off, or the bearer is not a JWT, returns None so the caller
        keeps the PAT / invite-token path.
        """
        if self.entra_verifier is None or not bearer_token:
            return None
        if _matches_any_token(bearer_token, self.expected_tokens):
            return None
        if not looks_like_jwt(bearer_token):
            return None
        try:
            return self.entra_verifier.verify(bearer_token)
        except EntraTokenError as exc:
            logger.info("Rejected Entra bearer token: %s", exc)
            return _ENTRA_REJECTED


_ENTRA_REJECTED = object()


class StaticTokenAuthMiddleware(MultiTenantMCPMiddleware):
    """Backwards-compatible single-token wrapper around MultiTenantMCPMiddleware."""

    def __init__(
        self,
        app: ASGIApp,
        expected_token: str,
        public_paths: tuple[str, ...] = ("/health",),
    ) -> None:
        if not expected_token:
            raise ValueError("expected_token must be non-empty when auth middleware is enabled.")
        super().__init__(
            app,
            expected_tokens=(expected_token,),
            require_server_token=True,
            public_paths=public_paths,
        )

from __future__ import annotations

import contextvars
import hashlib
import hmac
from typing import Any

from starlette.responses import JSONResponse

_CURRENT_PRINCIPAL: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "kiber_mcp_principal", default=None
)


def current_principal() -> str | None:
    """Return the identity established by the outer bearer middleware."""
    return _CURRENT_PRINCIPAL.get()


class BearerAuthMiddleware:
    """Authenticate bearer tokens and bind each to a project principal."""

    def __init__(self, app: Any, token_principals: tuple[tuple[str, str], ...]) -> None:
        self.app = app
        self.token_principals = tuple(
            (digest.encode("ascii"), principal) for digest, principal in token_principals
        )

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        path = scope.get("path", "")
        if path == "/mcp" or path.startswith("/mcp/"):
            headers = {key.lower(): value for key, value in scope.get("headers", [])}
            supplied = headers.get(b"authorization", b"")
            scheme, separator, value = supplied.partition(b" ")
            valid_scheme = (
                separator == b" "
                and scheme.lower() == b"bearer"
                and 1 <= len(value) <= 256
            )
            digest = hashlib.sha256(value).hexdigest().encode("ascii") if valid_scheme else b""
            principal = None
            for expected, candidate in self.token_principals:
                matches = hmac.compare_digest(digest, expected)
                if matches:
                    principal = candidate
            if principal is None:
                response = JSONResponse(
                    {"error": {"code": "unauthorized", "message": "Bearer authorization is required"}},
                    status_code=401,
                )
                await response(scope, receive, send)
                return
            scope.setdefault("state", {})["principal"] = principal
            token = _CURRENT_PRINCIPAL.set(principal)
            try:
                await self.app(scope, receive, send)
            finally:
                _CURRENT_PRINCIPAL.reset(token)
            return
        await self.app(scope, receive, send)

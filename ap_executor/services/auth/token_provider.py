"""OIDC client-credentials token provider for authenticating outbound operator calls.

Auth is declared per operator in its manifest (``execution.auth: bearer``); the
credentials are the executor's own and come from its environment. This provider
owns the executor side: mint a ``client_credentials`` token once, cache it, and
refresh shortly before it expires or when an operator rejects it with a 401.

The token's signature is never verified here --- the executor is not its
audience. Only ``exp`` is read, to know when to refresh.
"""
import asyncio
import base64
import json
import os
import time
from typing import Callable, Mapping, Optional

import httpx

# Refresh once the token is within this many seconds of its own ``exp``.
_EXPIRY_SKEW_SECONDS = 30
# Used only if a token carries no readable ``exp`` claim.
_FALLBACK_TTL_SECONDS = 300


class TokenProviderError(RuntimeError):
    """The OIDC token endpoint could not be reached or refused the credentials."""


class TokenProvider:
    """Mints and caches a client-credentials access token.

    ``token()`` returns a cached token until it nears expiry, then refreshes.
    Concurrent refreshes are collapsed under an ``asyncio.Lock`` --- several
    operator activities can start at once and must not each hit Keycloak.
    """

    def __init__(
        self,
        token_url: str,
        client_id: str,
        client_secret: str,
        scope: str = "datagems",
        *,
        http_factory: Callable[[], httpx.AsyncClient] = httpx.AsyncClient,
    ) -> None:
        self._token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._scope = scope
        self._http_factory = http_factory
        self._lock = asyncio.Lock()
        self._token: Optional[str] = None
        self._expires_at: float = 0.0

    @classmethod
    def from_env(
        cls, env: Optional[Mapping[str, str]] = None
    ) -> Optional["TokenProvider"]:
        """Build from ``OIDC_*`` env vars, or return ``None`` if they are absent.

        ``None`` means "the executor has no OIDC credentials"; an operator whose
        manifest asks for ``auth: bearer`` then fails fast rather than emitting a
        401 that reads like an operator fault.
        """
        env = env if env is not None else os.environ
        token_url = env.get("OIDC_TOKEN_URL")
        client_id = env.get("OIDC_CLIENT_ID")
        client_secret = env.get("OIDC_CLIENT_SECRET")
        if not (token_url and client_id and client_secret):
            return None
        return cls(
            token_url,
            client_id,
            client_secret,
            scope=env.get("OIDC_SCOPE", "datagems"),
        )

    async def token(self, *, force_refresh: bool = False) -> str:
        """Return a valid access token.

        ``force_refresh=True`` discards the cached token first --- used by the
        strategies to recover from a 401 (e.g. a token invalidated by a Keycloak
        restart) with a single retry.
        """
        if not force_refresh and self._is_fresh():
            return self._token  # type: ignore[return-value]
        async with self._lock:
            # Another coroutine may have refreshed while we waited for the lock.
            if not force_refresh and self._is_fresh():
                return self._token  # type: ignore[return-value]
            await self._refresh()
            return self._token  # type: ignore[return-value]

    def _is_fresh(self) -> bool:
        return (
            self._token is not None
            and time.time() < self._expires_at - _EXPIRY_SKEW_SECONDS
        )

    async def _refresh(self) -> None:
        async with self._http_factory() as http:
            resp = await http.post(
                self._token_url,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                    "scope": self._scope,
                },
                timeout=10.0,
            )
        if resp.is_error:
            raise TokenProviderError(
                f"OIDC token endpoint returned HTTP {resp.status_code}: {resp.text}"
            )
        body = resp.json()
        self._token = body["access_token"]
        self._expires_at = _read_exp(
            self._token, fallback_ttl=float(body.get("expires_in", _FALLBACK_TTL_SECONDS))
        )


def _read_exp(token: str, *, fallback_ttl: float) -> float:
    """Return the token's ``exp`` (epoch seconds), decoding the JWT payload only.

    No signature check --- the executor is not the audience. Any malformed or
    unreadable token falls back to ``now + fallback_ttl``.
    """
    try:
        payload_segment = token.split(".")[1]
        payload_segment += "=" * (-len(payload_segment) % 4)
        payload = json.loads(base64.urlsafe_b64decode(payload_segment))
        return float(payload["exp"])
    except (IndexError, ValueError, KeyError, TypeError):
        return time.time() + fallback_ttl

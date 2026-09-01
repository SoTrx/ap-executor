"""Shared helper: perform an operator HTTP call, attaching a bearer token when
the operator's manifest declares ``auth: bearer``.

Both HTTP strategies use this so the token handling lives in one place. The
token comes from a caller-supplied provider rather than global state, which
keeps the mock-transport strategy tests trivial (they just pass ``None``).
"""
from typing import Any, Optional

import httpx

from ap_executor.services.auth import TokenProvider


async def authorized_request(
    http: httpx.AsyncClient,
    method: str,
    url: str,
    *,
    auth: str,
    token_provider: Optional[TokenProvider],
    **kwargs: Any,
) -> httpx.Response:
    """Send ``method url`` with the operator's inputs, adding ``Authorization``
    when ``auth == "bearer"``.

    On a 401 the token is refreshed once and the call retried once, so a token
    invalidated by a Keycloak restart self-heals instead of failing the AP.
    """
    if auth != "bearer" or token_provider is None:
        return await http.request(method, url, **kwargs)

    resp: Optional[httpx.Response] = None
    for attempt in range(2):
        token = await token_provider.token(force_refresh=attempt == 1)
        resp = await http.request(
            method, url, headers={"Authorization": f"Bearer {token}"}, **kwargs
        )
        if resp.status_code != 401:
            return resp
    return resp  # type: ignore[return-value]  # loop runs at least once

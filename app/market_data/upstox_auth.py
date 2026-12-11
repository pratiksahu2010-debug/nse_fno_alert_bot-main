"""Minimal Upstox OAuth helpers. Never log or persist client secrets in source control."""
from urllib.parse import urlencode

import httpx

AUTHORIZE_URL = "https://api.upstox.com/v2/login/authorization/dialog"
TOKEN_URL = "https://api.upstox.com/v2/login/authorization/token"


def build_authorization_url(client_id: str, redirect_uri: str, state: str) -> str:
    if not client_id or not redirect_uri or not state:
        raise ValueError("Upstox client ID, redirect URI and state are required")
    return AUTHORIZE_URL + "?" + urlencode({
        "response_type": "code",
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "state": state,
    })


async def exchange_authorization_code(
    client_id: str, client_secret: str, redirect_uri: str, code: str
) -> str:
    if not all((client_id, client_secret, redirect_uri, code)):
        raise ValueError("Upstox OAuth configuration and authorization code are required")
    async with httpx.AsyncClient(timeout=20) as client:
        response = await client.post(
            TOKEN_URL,
            headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
            data={
                "code": code,
                "client_id": client_id,
                "client_secret": client_secret,
                "redirect_uri": redirect_uri,
                "grant_type": "authorization_code",
            },
        )
        response.raise_for_status()
        payload = response.json()
    data = payload.get("data") or {}
    token = data.get("access_token")
    if payload.get("status") == "error" or not token:
        raise RuntimeError("Upstox did not return an access token")
    return token

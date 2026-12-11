from urllib.parse import parse_qs, urlparse

import pytest

from app.market_data.upstox_auth import (
    AUTHORIZE_URL,
    build_authorization_url,
    exchange_authorization_code,
)


def test_build_authorization_url_contains_registered_redirect_and_state():
    url = build_authorization_url(
        "client-key", "https://bot.example/auth/upstox/callback", "random-state"
    )
    parsed = urlparse(url)
    params = parse_qs(parsed.query)
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == AUTHORIZE_URL
    assert params == {
        "response_type": ["code"],
        "client_id": ["client-key"],
        "redirect_uri": ["https://bot.example/auth/upstox/callback"],
        "state": ["random-state"],
    }


@pytest.mark.parametrize(
    "client_id,redirect_uri,state",
    [("", "https://bot.example/callback", "s"), ("key", "", "s"), ("key", "https://bot.example/callback", "")],
)
def test_build_authorization_url_rejects_missing_values(client_id, redirect_uri, state):
    with pytest.raises(ValueError):
        build_authorization_url(client_id, redirect_uri, state)


@pytest.mark.asyncio
async def test_exchange_requires_all_oauth_values():
    with pytest.raises(ValueError):
        await exchange_authorization_code("key", "", "https://bot.example/callback", "code")

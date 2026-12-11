import asyncio

import httpx
import pytest

from app.alerts.telegram import TelegramClient


def test_telegram_request_error_never_exposes_bot_token():
    token = "12345:VERY_SECRET_TEST_TOKEN"
    request = httpx.Request(
        "POST", f"https://api.telegram.org/bot{token}/sendMessage"
    )

    class BrokenHTTP:
        async def post(self, *args, **kwargs):
            raise httpx.ConnectError("connection failed", request=request)

    client = TelegramClient(token, "test-chat")
    client.http = BrokenHTTP()

    with pytest.raises(RuntimeError) as error:
        asyncio.run(client.send("test alert"))

    assert token not in str(error.value)
    assert error.value.__suppress_context__ is True

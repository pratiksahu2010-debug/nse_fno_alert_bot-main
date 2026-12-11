import httpx
import pytest

from app.alerts.telegram import (
    TelegramClient,
    TelegramDeliveryError,
    TelegramRateLimitError,
)


async def client_with_response(handler):
    client = TelegramClient("123456:VERY_SECRET_BOT_TOKEN", "test-chat")
    await client.http.aclose()
    client.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return client


@pytest.mark.asyncio
async def test_transport_error_never_exposes_bot_token():
    async def handler(request):
        raise httpx.ConnectError("connection failed", request=request)

    client = await client_with_response(handler)
    try:
        with pytest.raises(TelegramDeliveryError) as caught:
            await client.send("test alert")
        assert str(caught.value) == "Telegram transport error"
        assert "VERY_SECRET_BOT_TOKEN" not in str(caught.value)
        assert caught.value.__cause__ is None
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_http_error_never_exposes_bot_token():
    async def handler(request):
        return httpx.Response(502, request=request, text="upstream failure")

    client = await client_with_response(handler)
    try:
        with pytest.raises(TelegramDeliveryError) as caught:
            await client.send("test alert")
        assert "status=502" in str(caught.value)
        assert "VERY_SECRET_BOT_TOKEN" not in str(caught.value)
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_rate_limit_preserves_retry_after_without_request_url():
    async def handler(request):
        return httpx.Response(
            429,
            request=request,
            json={"ok": False, "parameters": {"retry_after": 7}},
        )

    client = await client_with_response(handler)
    try:
        with pytest.raises(TelegramRateLimitError) as caught:
            await client.send("test alert")
        assert caught.value.retry_after == 7
        assert "VERY_SECRET_BOT_TOKEN" not in str(caught.value)
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_api_rejection_does_not_echo_response_payload():
    async def handler(request):
        return httpx.Response(
            200,
            request=request,
            json={"ok": False, "description": "sensitive diagnostic"},
        )

    client = await client_with_response(handler)
    try:
        with pytest.raises(TelegramDeliveryError) as caught:
            await client.send("test alert")
        assert str(caught.value) == "Telegram API rejected message"
        assert "sensitive diagnostic" not in str(caught.value)
        assert "VERY_SECRET_BOT_TOKEN" not in str(caught.value)
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_invalid_retry_after_is_bounded():
    async def handler(request):
        return httpx.Response(
            429,
            request=request,
            json={"ok": False, "parameters": {"retry_after": "nan"}},
        )

    client = await client_with_response(handler)
    try:
        with pytest.raises(TelegramRateLimitError) as caught:
            await client.send("test alert")
        assert caught.value.retry_after == 5.0
    finally:
        await client.close()

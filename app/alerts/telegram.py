"""Telegram delivery adapter with credential-safe error reporting."""
import math

import httpx


class TelegramRateLimitError(RuntimeError):
    def __init__(self, message, retry_after):
        super().__init__(message)
        self.retry_after = retry_after


class TelegramDeliveryError(RuntimeError):
    """Safe-to-log delivery failure; never contains request URLs or credentials."""


class TelegramClient:
    def __init__(self, token, chat_id):
        self.token = token
        self.chat_id = chat_id
        self.http = httpx.AsyncClient(timeout=httpx.Timeout(12))

    async def send(self, text):
        if not self.token or not self.chat_id:
            raise TelegramDeliveryError("Telegram credentials not configured")

        url = f"https://api.telegram.org/bot{self.token}/sendMessage"
        try:
            response = await self.http.post(
                url,
                json={"chat_id": self.chat_id, "text": text},
            )
        except httpx.TimeoutException:
            raise TelegramDeliveryError("Telegram request timed out") from None
        except httpx.RequestError:
            # httpx exceptions include the full URL, which embeds the bot token.
            raise TelegramDeliveryError("Telegram transport error") from None

        try:
            data = response.json()
        except (ValueError, TypeError):
            data = {}

        if response.status_code == 429:
            retry = (data.get("parameters") or {}).get("retry_after", 5) if isinstance(data, dict) else 5
            try:
                retry_after = float(retry)
                if not math.isfinite(retry_after):
                    retry_after = 5.0
                retry_after = min(max(retry_after, 1.0), 300.0)
            except (TypeError, ValueError, OverflowError):
                retry_after = 5.0
            raise TelegramRateLimitError("Telegram rate limit reached", retry_after)

        if response.status_code >= 400:
            # Do not call raise_for_status(): HTTPStatusError embeds the token URL.
            raise TelegramDeliveryError(
                f"Telegram HTTP request failed (status={response.status_code})"
            )

        if not isinstance(data, dict) or not data.get("ok"):
            error_code = data.get("error_code") if isinstance(data, dict) else None
            suffix = f" (error_code={error_code})" if isinstance(error_code, int) else ""
            raise TelegramDeliveryError("Telegram API rejected message" + suffix)

        return data

    async def close(self):
        await self.http.aclose()

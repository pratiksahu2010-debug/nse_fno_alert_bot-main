import asyncio
import time

from app.market_data.upstox_client import UpstoxClient


class FakeResponse:
    status_code = 200
    headers = {}

    def raise_for_status(self):
        return None

    def json(self):
        return {"status": "success", "data": {}}


def test_rate_limiter_spaces_request_starts_without_serializing_network_io():
    client = UpstoxClient("test-token")
    starts = []
    active = 0
    peak_active = 0

    async def fake_get(url, params=None):
        nonlocal active, peak_active
        starts.append(time.monotonic())
        active += 1
        peak_active = max(peak_active, active)
        try:
            await asyncio.sleep(0.35)
            return FakeResponse()
        finally:
            active -= 1

    client.client.get = fake_get

    async def run():
        await asyncio.gather(
            client._get("/one"),
            client._get("/two"),
            client._get("/three"),
        )
        await client.close()

    asyncio.run(run())

    assert len(starts) == 3
    assert peak_active >= 2, "HTTP requests should overlap while respecting start spacing"
    assert starts[1] - starts[0] >= 0.18
    assert starts[2] - starts[1] >= 0.18


def test_access_token_can_be_rotated_without_recreating_http_client():
    client = UpstoxClient("old-token")
    original = client.client
    client.set_access_token("fresh-token")
    assert client.client is original
    assert client.client.headers["Authorization"] == "Bearer fresh-token"
    asyncio.run(client.close())

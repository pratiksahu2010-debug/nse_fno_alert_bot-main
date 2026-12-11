from types import SimpleNamespace

from app.market_data.websocket_manager import _handshake_diagnostics


def test_handshake_diagnostics_extracts_safe_response_headers():
    response = SimpleNamespace(
        status_code=403,
        headers={
            "x-request-id": "req-123",
            "server": "upstox-edge",
            "via": "1.1 edge-proxy",
        },
    )

    assert _handshake_diagnostics(response) == (
        403,
        "req-123",
        "upstox-edge",
        "1.1 edge-proxy",
    )


def test_handshake_diagnostics_handles_missing_response_metadata():
    assert _handshake_diagnostics(None) == (
        "unknown",
        "unavailable",
        "unavailable",
        "unavailable",
    )



def test_handshake_metadata_includes_only_safe_headers_and_body_length():
    from app.market_data.websocket_manager import _safe_handshake_metadata

    response = SimpleNamespace(
        status_code=403,
        headers={
            "content-type": "text/plain",
            "retry-after": "60",
            "authorization": "Bearer must-not-appear",
        },
        body=b"opaque-rejection",
    )
    metadata = _safe_handshake_metadata(response)
    assert "content_type=text/plain" in metadata
    assert "body_bytes=16" in metadata
    assert "retry_after=60" in metadata
    assert "must-not-appear" not in metadata


def test_authorized_feed_url_requires_wss_and_rejects_embedded_credentials():
    import pytest
    from app.market_data.websocket_manager import _validate_authorized_websocket_url

    assert _validate_authorized_websocket_url("wss://feed.example/stream?ticket=one-time").startswith("wss://")
    for url in (
        "https://feed.example/stream",
        "ws://feed.example/stream",
        "wss:///missing-host",
        "wss://user:password@feed.example/stream",
        "wss://feed.example/stream#fragment",
        "",
        None,
    ):
        with pytest.raises(ValueError, match="invalid feed URL"):
            _validate_authorized_websocket_url(url)


def test_malformed_protobuf_frame_does_not_crash_websocket_reader():
    import asyncio
    from app.market_data.websocket_manager import WebsocketManager

    manager = WebsocketManager(
        client=None,
        keys=["NSE_EQ|RELIANCE"],
        decoder=lambda _: (_ for _ in ()).throw(ValueError("bad protobuf")),
        on_tick=lambda _: None,
    )
    asyncio.run(manager._handle_payload(b"not-protobuf"))
    assert manager.decode_errors == 1
    assert manager.received_packets == 1

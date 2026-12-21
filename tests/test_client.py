from __future__ import annotations

import json

import httpx
import pytest

from notimux.client import NotimuxClient, NotimuxJsonRpcError
from notimux.protocol import PROTOCOL_VERSION


def _sse_response(frames: list[dict]) -> httpx.Response:
    text = "".join(
        f"data: {json.dumps(frame)}\n\n" for frame in frames
    )
    return httpx.Response(
        200,
        headers={"content-type": "text/event-stream"},
        content=text.encode("utf-8"),
    )


def _transport(handler):
    return httpx.MockTransport(handler)


@pytest.mark.asyncio
async def test_discover_poll_and_required_headers():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        payload = json.loads(request.content.decode("utf-8"))
        if payload["method"] == "server/discover":
            assert request.headers["Mcp-Method"] == "server/discover"
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": payload["id"],
                    "result": {"supportedVersions": [PROTOCOL_VERSION]},
                },
            )
        if payload["method"] == "events/poll":
            assert request.headers["Mcp-Name"] == "github.webhook"
            assert payload["params"]["cursor"] == "cursor-old"
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": payload["id"],
                    "result": {
                        "resultType": "complete",
                        "events": [],
                        "cursor": "cursor-new",
                        "truncated": False,
                        "hasMore": False,
                        "nextPollMs": 1000,
                    },
                },
            )
        raise AssertionError(f"unexpected method {payload['method']}")

    async with httpx.AsyncClient(transport=_transport(handler)) as http:
        client = NotimuxClient(
            "https://hooks.example.test/mcp",
            "ntmx_test",
            client=http,
        )
        await client.discover()
        result = await client.poll(
            event_name="github.webhook",
            stream_id="strm_repo",
            cursor="cursor-old",
        )

    assert result.cursor == "cursor-new"
    poll = requests[-1]
    assert poll.headers["Authorization"] == "Bearer ntmx_test"
    assert poll.headers["Mcp-Protocol-Version"] == PROTOCOL_VERSION
    payload = json.loads(poll.content.decode("utf-8"))
    assert payload["params"]["maxEvents"] == 1
    assert payload["params"]["_meta"][
        "io.modelcontextprotocol/protocolVersion"
    ] == PROTOCOL_VERSION


@pytest.mark.asyncio
async def test_stream_yields_active_event_heartbeat_and_final():
    frames = [
        {
            "jsonrpc": "2.0",
            "method": "notifications/events/active",
            "params": {"cursor": "active-cursor", "heartbeatMs": 1000, "truncated": False},
        },
        {
            "jsonrpc": "2.0",
            "method": "notifications/events/event",
            "params": {
                "eventId": "evt_stream",
                "name": "github.webhook",
                "timestamp": "2026-12-21T00:00:00Z",
                "data": {"body": {"hello": "stream"}},
                "cursor": "event-cursor",
            },
        },
        {
            "jsonrpc": "2.0",
            "method": "notifications/events/heartbeat",
            "params": {"cursor": "event-cursor"},
        },
        {"jsonrpc": "2.0", "id": 2, "result": {"resultType": "complete"}},
    ]

    async with httpx.AsyncClient(
        transport=_transport(lambda request: _sse_response(frames))
    ) as http:
        client = NotimuxClient(
            "https://hooks.example.test/mcp", "ntmx_test", client=http
        )
        received = [frame.kind async for frame in client.stream(
            event_name="github.webhook",
            stream_id="strm_repo",
            cursor=None,
            heartbeat_ms=1000,
        )]

    assert received == ["active", "event", "heartbeat", "final"]


@pytest.mark.asyncio
async def test_jsonrpc_error_is_preserved():
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content.decode("utf-8"))
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": payload["id"],
                "error": {
                    "code": -32024,
                    "message": "Forbidden",
                    "data": {"reason": "no such stream"},
                },
            },
        )

    async with httpx.AsyncClient(transport=_transport(handler)) as http:
        client = NotimuxClient(
            "https://hooks.example.test/mcp", "ntmx_test", client=http
        )
        with pytest.raises(NotimuxJsonRpcError) as excinfo:
            await client.poll(
                event_name="github.webhook",
                stream_id="strm_missing",
                cursor=None,
            )

    assert excinfo.value.code == -32024
    assert excinfo.value.data == {"reason": "no such stream"}

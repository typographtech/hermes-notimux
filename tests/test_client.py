from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from notimux.client import (
    NotimuxClient,
    NotimuxJsonRpcError,
    NotimuxStreamIdleError,
)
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
            assert request.headers["Mcp-Name"] == "webhook.received"
            assert payload["params"]["cursor"] == "cursor-old"
            assert payload["params"]["maxEvents"] == 1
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
            event_name="webhook.received",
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
async def test_list_streams_uses_tools_call_with_name_header():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        payload = json.loads(request.content.decode("utf-8"))
        if payload["method"] == "server/discover":
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": payload["id"],
                    "result": {"supportedVersions": [PROTOCOL_VERSION]},
                },
            )
        assert payload["method"] == "tools/call"
        assert payload["params"]["name"] == "list_streams"
        assert request.headers["Mcp-Method"] == "tools/call"
        assert request.headers["Mcp-Name"] == "list_streams"
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": payload["id"],
                "result": {
                    "resultType": "complete",
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(
                                {
                                    "streams": [
                                        {
                                            "stream_id": "strm_a",
                                            "name": "alpha",
                                            "source": "generic",
                                        }
                                    ]
                                }
                            ),
                        }
                    ],
                    "structuredContent": {
                        "streams": [
                            {
                                "stream_id": "strm_a",
                                "name": "alpha",
                                "source": "generic",
                            }
                        ]
                    },
                },
            },
        )

    async with httpx.AsyncClient(transport=_transport(handler)) as http:
        client = NotimuxClient(
            "https://hooks.example.test/mcp", "ntmx_test", client=http
        )
        await client.discover(force=True)
        streams = await client.list_streams()

    assert [s.stream_id for s in streams] == ["strm_a"]
    assert streams[0].name == "alpha"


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
                "name": "webhook.received",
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
            event_name="webhook.received",
            stream_id="strm_repo",
            cursor=None,
            heartbeat_ms=1000,
        )]

    assert received == ["active", "event", "heartbeat", "final"]


@pytest.mark.asyncio
async def test_stream_idle_past_granted_heartbeat_is_bounded(monkeypatch):
    """A stream that grants a heartbeat and then goes silent must fail
    within twice the granted heartbeat, not hang forever."""

    monkeypatch.setattr("notimux.client.IDLE_SLACK_S", 0.05)

    active_frame = (
        b"event: message\n"
        b'data: {"jsonrpc":"2.0","method":"notifications/events/active",'
        b'"params":{"cursor":"c1","heartbeatMs":1000,"truncated":false}}\n\n'
    )

    async def stall():
        yield active_frame
        await asyncio.sleep(60)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content=stall(),
        )

    async with httpx.AsyncClient(transport=_transport(handler)) as http:
        client = NotimuxClient(
            "https://hooks.example.test/mcp", "ntmx_test", client=http
        )
        with pytest.raises(NotimuxStreamIdleError):
            async for _frame in client.stream(
                event_name="webhook.received",
                stream_id="strm_repo",
                cursor=None,
                heartbeat_ms=1000,
            ):
                pass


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
                event_name="webhook.received",
                stream_id="strm_missing",
                cursor=None,
            )

    assert excinfo.value.code == -32024
    assert excinfo.value.data == {"reason": "no such stream"}
    assert "ntmx_test" not in str(excinfo.value)


@pytest.mark.asyncio
async def test_invalid_token_error_carries_no_credential():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401,
            headers={"content-type": "application/json"},
            content=b'{"error":{"code":-32024,"message":"invalid token"}}',
        )

    async with httpx.AsyncClient(transport=_transport(handler)) as http:
        client = NotimuxClient(
            "https://hooks.example.test/mcp", "ntmx_secret_token", client=http
        )
        with pytest.raises(NotimuxJsonRpcError) as excinfo:
            await client.discover(force=True)

    assert excinfo.value.code == -32024
    assert "ntmx_secret_token" not in str(excinfo.value)

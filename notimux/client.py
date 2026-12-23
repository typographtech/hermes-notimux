"""Async notimux MCP Events client.

The client speaks only the documented Streamable HTTP wire contract used by
notimux: a modern stateless server/discover handshake, then tools/call
(list_streams), events/poll, and events/stream. It opens no listener and makes
only outbound requests to the configured notimux MCP endpoint.

Reliability rules implemented here:

- every poll request uses ``maxEvents=1`` so a response cursor is always a
  single-occurrence admission watermark;
- events/stream reads are bounded by the granted heartbeat: if no frame
  arrives within twice the heartbeat (plus slack), the read fails instead of
  hanging forever, and an idle stream can always be cancelled promptly;
- redirects are never followed, so the bearer token cannot leak into a
  redirect target, and no error path prints the token.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from typing import Any

import httpx

from . import protocol
from .protocol import (
    EventOccurrence,
    PollResult,
    ProtocolError,
    StreamFrame,
    StreamInfo,
)

logger = logging.getLogger(__name__)

# Idle slack added to twice the (requested or granted) heartbeat before an
# SSE read is declared dead.
IDLE_SLACK_S = 10.0


class NotimuxClientError(RuntimeError):
    """Base class for client-side transport failures."""


class NotimuxJsonRpcError(NotimuxClientError):
    """A JSON-RPC error returned by notimux."""

    def __init__(self, code: int, message: str, data: Any = None):
        self.code = code
        self.data = data
        super().__init__(f"notimux JSON-RPC error {code}: {message}")


class NotimuxStreamIdleError(NotimuxClientError):
    """No SSE frame arrived within the heartbeat-bounded read deadline."""


class NotimuxClient:
    """One account connection to one notimux MCP endpoint."""

    def __init__(
        self,
        url: str,
        token: str,
        *,
        client: httpx.AsyncClient | None = None,
        request_timeout_s: float = 30.0,
    ):
        self.url = (url or "").strip()
        self.token = (token or "").strip()
        if not self.url:
            raise NotimuxClientError("notimux MCP URL is required")
        if not self.token:
            raise NotimuxClientError("notimux token is required")
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(request_timeout_s, connect=10.0),
            follow_redirects=False,
            trust_env=True,
        )
        self._next_id = 0
        self._discovered = False

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _next_request_id(self) -> int:
        self._next_id += 1
        return self._next_id

    def _headers(self, method: str, *, event_name: str | None = None) -> dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Mcp-Protocol-Version": protocol.PROTOCOL_VERSION,
            "Mcp-Method": method,
        }
        if event_name is not None:
            headers["Mcp-Name"] = event_name
        return headers

    def _payload(
        self,
        method: str,
        params: dict[str, Any] | None,
        *,
        include_client_info: bool = False,
    ) -> dict[str, Any]:
        meta: dict[str, Any] = {
            "io.modelcontextprotocol/protocolVersion": protocol.PROTOCOL_VERSION,
            "io.modelcontextprotocol/clientCapabilities": {},
        }
        if include_client_info:
            meta["io.modelcontextprotocol/clientInfo"] = {
                "name": protocol.CLIENT_NAME,
                "version": protocol.CLIENT_VERSION,
            }
        request: dict[str, Any] = {
            "jsonrpc": "2.0",
            "id": self._next_request_id(),
            "method": method,
        }
        if params is None:
            params = {}
        params = dict(params)
        params["_meta"] = meta
        request["params"] = params
        return request

    def _error_data(self, response: httpx.Response) -> str:
        try:
            return response.text[:500]
        except Exception:  # pragma: no cover - defensive response read
            return "<unreadable response body>"

    def _decode_single_message(self, response: httpx.Response) -> dict[str, Any]:
        content_type = response.headers.get("content-type", "")
        if content_type.startswith("text/event-stream"):
            for line in response.text.splitlines():
                if line.startswith("data:"):
                    return protocol.parse_sse_data(line[5:].strip())
            raise ProtocolError("SSE response contained no data frame")

        try:
            message = response.json()
        except ValueError as exc:
            raise NotimuxClientError(
                f"notimux returned non-JSON HTTP {response.status_code}: "
                f"{self._error_data(response)}"
            ) from exc
        if not isinstance(message, dict):
            raise ProtocolError("notimux JSON-RPC response must be an object")
        return message

    def _raise_jsonrpc_error(self, message: dict[str, Any]) -> None:
        if "error" not in message:
            return
        error = protocol.jsonrpc_error(message)
        raise NotimuxJsonRpcError(
            error["code"], error["message"], error.get("data")
        )

    async def _request_json(
        self,
        method: str,
        params: dict[str, Any],
        *,
        event_name: str | None = None,
        timeout_s: float | None = None,
        include_client_info: bool = False,
    ) -> dict[str, Any]:
        payload = self._payload(
            method, params, include_client_info=include_client_info
        )
        try:
            response = await self._client.post(
                self.url,
                json=payload,
                headers=self._headers(method, event_name=event_name),
                timeout=timeout_s,
            )
        except httpx.HTTPError as exc:
            raise NotimuxClientError(f"notimux request failed: {exc}") from exc

        if response.status_code != 200:
            try:
                message = self._decode_single_message(response)
                self._raise_jsonrpc_error(message)
            except NotimuxJsonRpcError:
                raise
            except Exception:
                pass
            raise NotimuxClientError(
                f"notimux HTTP {response.status_code}: {self._error_data(response)}"
            )

        message = self._decode_single_message(response)
        self._raise_jsonrpc_error(message)
        return message

    async def discover(self, *, force: bool = False) -> None:
        """Perform the SEP-2575 handshake and negotiate the protocol revision."""

        if self._discovered and not force:
            return
        message = await self._request_json(
            protocol.METHOD_DISCOVER,
            {},
            include_client_info=True,
            timeout_s=15.0,
        )
        result = message.get("result")
        if not isinstance(result, dict):
            raise ProtocolError("server/discover result must be an object")
        versions = result.get("supportedVersions", [])
        if protocol.PROTOCOL_VERSION not in versions:
            raise ProtocolError(
                "notimux does not support MCP protocol revision "
                f"{protocol.PROTOCOL_VERSION}: {versions!r}"
            )
        self._discovered = True

    async def list_streams(self) -> list[StreamInfo]:
        """List the account's streams through the ``list_streams`` tool.

        The tool never returns secret material. Unknown streams discovered
        here are the operator's signal to configure them, never something the
        bridge creates or modifies.
        """

        message = await self._request_json(
            protocol.METHOD_TOOLS_CALL,
            {"name": "list_streams", "arguments": {}},
            event_name="list_streams",
        )
        result = message.get("result")
        if not isinstance(result, dict):
            raise ProtocolError("tools/call result must be an object")
        streams_raw = None
        structured = result.get("structuredContent")
        if isinstance(structured, dict):
            streams_raw = structured.get("streams")
        if streams_raw is None:
            # Older servers mirror the payload as text content only.
            for item in result.get("content", []):
                if isinstance(item, dict) and item.get("type") == "text":
                    try:
                        mirrored = protocol.parse_sse_data(str(item.get("text", "")))
                    except ProtocolError:
                        continue
                    if isinstance(mirrored.get("streams"), list):
                        streams_raw = mirrored["streams"]
                        break
        if not isinstance(streams_raw, list):
            raise ProtocolError("list_streams result has no streams array")
        return [StreamInfo.from_mapping(item) for item in streams_raw]

    async def poll(
        self,
        *,
        event_name: str,
        stream_id: str,
        cursor: str | None,
    ) -> PollResult:
        """Poll exactly one event so the cursor is a single-admission watermark.

        notimux poll occurrences do not carry individual cursors; the response
        cursor belongs to the whole batch. Requesting one event per call keeps
        the bridge's "advance only after accepted delivery" guarantee exact.
        """

        params: dict[str, Any] = {
            "name": event_name,
            "arguments": {"stream": stream_id},
            "maxEvents": 1,
        }
        if cursor is not None and cursor != "":
            params["cursor"] = cursor
        message = await self._request_json(
            protocol.METHOD_EVENTS_POLL,
            params,
            event_name=event_name,
        )
        return PollResult.from_mapping(message)

    async def stream(
        self,
        *,
        event_name: str,
        stream_id: str,
        cursor: str | None,
        heartbeat_ms: int = 30000,
    ) -> AsyncIterator[StreamFrame]:
        """Open one long-lived events/stream request and yield decoded frames.

        Reads are bounded: until the server grants a heartbeat, at most
        ``2 * heartbeat_ms`` (plus slack) may pass without a frame; after the
        ``active`` frame the granted heartbeat sets the deadline. A deadline
        miss raises :class:`NotimuxStreamIdleError` so the caller can fall
        back to polling instead of hanging on a silent connection.
        """

        params: dict[str, Any] = {
            "name": event_name,
            "arguments": {"stream": stream_id},
            "heartbeatMs": max(1000, int(heartbeat_ms)),
        }
        if cursor is not None and cursor != "":
            params["cursor"] = cursor
        payload = self._payload(protocol.METHOD_EVENTS_STREAM, params)

        idle_s = max(15.0, 2.0 * max(1000, int(heartbeat_ms)) / 1000.0 + IDLE_SLACK_S)
        timeout = httpx.Timeout(30.0, connect=10.0, read=None)
        try:
            async with self._client.stream(
                "POST",
                self.url,
                json=payload,
                headers=self._headers(
                    protocol.METHOD_EVENTS_STREAM, event_name=event_name
                ),
                timeout=timeout,
            ) as response:
                if response.status_code != 200:
                    await response.aread()
                    try:
                        message = self._decode_single_message(response)
                        self._raise_jsonrpc_error(message)
                    except NotimuxJsonRpcError:
                        raise
                    except Exception:
                        pass
                    raise NotimuxClientError(
                        f"notimux stream HTTP {response.status_code}: "
                        f"{self._error_data(response)}"
                    )

                content_type = response.headers.get("content-type", "")
                if not content_type.startswith("text/event-stream"):
                    await response.aread()
                    raise ProtocolError(
                        f"notimux stream content type is not SSE: {content_type!r}"
                    )

                line_iter = response.aiter_lines()
                data_lines: list[str] = []
                while True:
                    try:
                        raw_line = await asyncio.wait_for(
                            line_iter.__anext__(), timeout=idle_s
                        )
                    except StopAsyncIteration:
                        break
                    except TimeoutError as exc:
                        raise NotimuxStreamIdleError(
                            f"notimux stream sent no frame for {idle_s:.0f}s "
                            f"(heartbeat {idle_hint(heartbeat_ms)}ms)"
                        ) from exc

                    line = raw_line.rstrip("\r")
                    if line == "":
                        if not data_lines:
                            continue
                        data = "\n".join(data_lines)
                        data_lines = []
                        message = protocol.parse_sse_data(data)
                        frame = protocol.stream_frame_from_message(message)
                        if frame.kind == "active" and frame.heartbeat_ms:
                            granted_s = 2.0 * frame.heartbeat_ms / 1000.0 + IDLE_SLACK_S
                            idle_s = max(idle_s, granted_s)
                        yield frame
                        if frame.kind == "final":
                            return
                        continue
                    if line.startswith(":"):
                        continue
                    if line.startswith("event:"):
                        continue
                    if line.startswith("data:"):
                        data_lines.append(line[5:].lstrip())
                        continue
                    logger.debug("notimux: ignoring SSE line %r", line[:120])

                if data_lines:
                    message = protocol.parse_sse_data("\n".join(data_lines))
                    frame = protocol.stream_frame_from_message(message)
                    if frame.kind != "final":
                        logger.debug("notimux: stream ended after %s frame", frame.kind)
                    yield frame
        except httpx.HTTPError as exc:
            raise NotimuxClientError(f"notimux stream failed: {exc}") from exc


def idle_hint(heartbeat_ms: int) -> int:
    return max(1000, int(heartbeat_ms))


def occurrence_from_stream_event(frame: StreamFrame) -> EventOccurrence:
    if frame.event is None:
        raise ProtocolError("stream frame has no event occurrence")
    return frame.event

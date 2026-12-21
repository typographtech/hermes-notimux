"""Async notimux MCP Events client.

The client speaks only the documented Streamable HTTP wire contract used by
notimux: a modern stateless server/discover handshake, then events/list,
events/poll, and events/stream. It opens no listener and makes only outbound
requests to the configured notimux MCP endpoint.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from typing import Any

import httpx

from . import protocol
from .protocol import (
    EventOccurrence,
    EventTypeInfo,
    PollResult,
    ProtocolError,
    StreamFrame,
)

logger = logging.getLogger(__name__)


class NotimuxClientError(RuntimeError):
    """Base class for client-side transport failures."""


class NotimuxJsonRpcError(NotimuxClientError):
    """A JSON-RPC error returned by notimux."""

    def __init__(self, code: int, message: str, data: Any = None):
        self.code = code
        self.data = data
        super().__init__(f"notimux JSON-RPC error {code}: {message}")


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
            except (NotimuxJsonRpcError, ProtocolError):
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

    async def list_events(self) -> list[EventTypeInfo]:
        message = await self._request_json(
            protocol.METHOD_EVENTS_LIST, {}, timeout_s=15.0
        )
        result = message.get("result")
        if not isinstance(result, dict) or result.get("resultType") != "complete":
            raise ProtocolError("events/list did not return a complete result")
        events_raw = result.get("events", [])
        if not isinstance(events_raw, list):
            raise ProtocolError("events/list events must be an array")
        events: list[EventTypeInfo] = []
        for item in events_raw:
            if not isinstance(item, dict):
                raise ProtocolError("events/list entry must be an object")
            name = item.get("name")
            description = item.get("description", "")
            delivery_raw = item.get("delivery", [])
            if not isinstance(name, str):
                raise ProtocolError("events/list entry has no name")
            if not isinstance(description, str):
                description = str(description)
            if not isinstance(delivery_raw, list):
                delivery: tuple[str, ...] = ()
            else:
                delivery = tuple(str(value) for value in delivery_raw)
            events.append(
                EventTypeInfo(
                    name=name, description=description, delivery=delivery
                )
            )
        return events

    async def poll(
        self,
        *,
        event_name: str,
        stream_id: str,
        cursor: str | None,
        max_events: int = 1,
    ) -> PollResult:
        """Poll one event at a time so each cursor is an admission watermark.

        notimux poll occurrences do not carry individual cursors; the response
        cursor belongs to the whole batch. Requesting one event per call keeps
        the plugin's "advance only after accepted delivery" guarantee exact.
        """

        params: dict[str, Any] = {
            "name": event_name,
            "arguments": {"stream": stream_id},
            "maxEvents": max(1, int(max_events)),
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
        """Open one long-lived events/stream request and yield decoded frames."""

        params: dict[str, Any] = {
            "name": event_name,
            "arguments": {"stream": stream_id},
            "heartbeatMs": max(1000, int(heartbeat_ms)),
        }
        if cursor is not None and cursor != "":
            params["cursor"] = cursor
        payload = self._payload(protocol.METHOD_EVENTS_STREAM, params)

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
                    except (NotimuxJsonRpcError, ProtocolError):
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

                data_lines: list[str] = []
                async for raw_line in response.aiter_lines():
                    line = raw_line.rstrip("\r")
                    if line == "":
                        if not data_lines:
                            continue
                        data = "\n".join(data_lines)
                        data_lines = []
                        message = protocol.parse_sse_data(data)
                        frame = protocol.stream_frame_from_message(message)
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


def occurrence_from_stream_event(frame: StreamFrame) -> EventOccurrence:
    if frame.event is None:
        raise ProtocolError("stream frame has no event occurrence")
    return frame.event

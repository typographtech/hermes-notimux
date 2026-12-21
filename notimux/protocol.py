"""Pure notimux MCP Events protocol shapes.

This module deliberately has no Hermes and no HTTP dependencies. It defines the
wire objects the client parses and the canonical event envelopes the plugin
delivers. Payloads are treated as opaque data throughout.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

PROTOCOL_VERSION = "2026-07-28"
CLIENT_NAME = "hermes-notimux"
CLIENT_VERSION = "0.1.0"

EVENT_GITHUB = "github.webhook"
EVENT_STRIPE = "stripe.webhook"
EVENT_GENERIC = "webhook.received"
EVENT_NAMES = frozenset({EVENT_GITHUB, EVENT_STRIPE, EVENT_GENERIC})

METHOD_DISCOVER = "server/discover"
METHOD_EVENTS_LIST = "events/list"
METHOD_EVENTS_POLL = "events/poll"
METHOD_EVENTS_STREAM = "events/stream"

NOT_FOUND = -32023
FORBIDDEN = -32024
RESOURCE_EXHAUSTED = -32025
UNSUPPORTED = -32026
CALLBACK_ENDPOINT_ERROR = -32027
HEADER_MISMATCH = -32020
INVALID_PARAMS = -32602


class ProtocolError(ValueError):
    """Raised when notimux or an SSE frame does not match the expected shape."""


@dataclass(frozen=True)
class EventOccurrence:
    """One MCP Events occurrence, exactly as notimux reports it."""

    event_id: str
    name: str
    timestamp: str
    data: dict[str, Any]

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> EventOccurrence:
        if not isinstance(raw, Mapping):
            raise ProtocolError("occurrence must be a JSON object")
        event_id = raw.get("eventId")
        name = raw.get("name")
        timestamp = raw.get("timestamp")
        data = raw.get("data")
        if not isinstance(event_id, str) or not event_id:
            raise ProtocolError("occurrence eventId must be a non-empty string")
        if not isinstance(name, str) or not name:
            raise ProtocolError("occurrence name must be a non-empty string")
        if not isinstance(timestamp, str) or not timestamp:
            raise ProtocolError("occurrence timestamp must be a non-empty string")
        if data is None:
            data = {}
        if not isinstance(data, dict):
            raise ProtocolError("occurrence data must be a JSON object")
        return cls(event_id=event_id, name=name, timestamp=timestamp, data=data)

    def to_mapping(self) -> dict[str, Any]:
        return {
            "eventId": self.event_id,
            "name": self.name,
            "timestamp": self.timestamp,
            "data": self.data,
        }


@dataclass(frozen=True)
class PollResult:
    """The complete result of one events/poll request."""

    events: tuple[EventOccurrence, ...]
    cursor: str
    truncated: bool
    has_more: bool
    next_poll_ms: int

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> PollResult:
        if not isinstance(raw, Mapping):
            raise ProtocolError("poll result must be a JSON object")
        result = raw.get("result")
        if not isinstance(result, Mapping):
            raise ProtocolError("poll response has no result object")
        if result.get("resultType") != "complete":
            raise ProtocolError("poll resultType must be complete")
        cursor = result.get("cursor")
        if not isinstance(cursor, str) or not cursor:
            raise ProtocolError("poll result cursor must be a non-empty string")
        events_raw = result.get("events", [])
        if not isinstance(events_raw, list):
            raise ProtocolError("poll events must be a JSON array")
        events = tuple(EventOccurrence.from_mapping(item) for item in events_raw)
        next_poll_raw = result.get("nextPollMs", 5000)
        try:
            next_poll_ms = max(0, int(next_poll_raw))
        except (TypeError, ValueError) as exc:
            raise ProtocolError("poll nextPollMs must be an integer") from exc
        return cls(
            events=events,
            cursor=cursor,
            truncated=bool(result.get("truncated", False)),
            has_more=bool(result.get("hasMore", False)),
            next_poll_ms=next_poll_ms,
        )


@dataclass(frozen=True)
class EventTypeInfo:
    name: str
    description: str
    delivery: tuple[str, ...]


@dataclass(frozen=True)
class StreamFrame:
    """One decoded SSE frame from events/stream.

    ``kind`` is one of ``active``, ``event``, ``heartbeat``, ``terminated``, or
    ``final``. A final frame is the JSON-RPC result that closes the request.
    """

    kind: str
    cursor: str | None = None
    event: EventOccurrence | None = None
    event_cursor: str | None = None
    heartbeat_ms: int | None = None
    truncated: bool = False
    error: dict[str, Any] | None = None


def parse_sse_data(data: str) -> dict[str, Any]:
    """Decode one SSE ``data:`` payload into a JSON object."""
    try:
        message = json.loads(data)
    except json.JSONDecodeError as exc:
        raise ProtocolError("SSE data frame is not valid JSON") from exc
    if not isinstance(message, dict):
        raise ProtocolError("SSE data frame must contain a JSON object")
    return message


def jsonrpc_error(message: Mapping[str, Any]) -> dict[str, Any]:
    error = message.get("error")
    if not isinstance(error, dict):
        return {"code": 0, "message": "missing JSON-RPC error object", "data": None}
    data = error.get("data")
    return {
        "code": int(error.get("code", 0)),
        "message": str(error.get("message", "")),
        "data": data if isinstance(data, (dict, str, type(None))) else str(data),
    }


def stream_frame_from_message(message: Mapping[str, Any]) -> StreamFrame:
    """Classify one JSON-RPC notification or result frame from events/stream."""

    if "result" in message:
        result = message.get("result")
        if not isinstance(result, Mapping):
            raise ProtocolError("stream result must be a JSON object")
        return StreamFrame(kind="final")

    method = message.get("method")
    params = message.get("params")
    if not isinstance(method, str):
        raise ProtocolError("stream frame has no method or result")
    if not isinstance(params, Mapping):
        raise ProtocolError("stream frame params must be a JSON object")

    if method == "notifications/events/active":
        cursor = params.get("cursor")
        if not isinstance(cursor, str) or not cursor:
            raise ProtocolError("active frame cursor must be a non-empty string")
        heartbeat_raw = params.get("heartbeatMs")
        heartbeat_ms: int | None
        try:
            heartbeat_ms = max(1, int(heartbeat_raw)) if heartbeat_raw is not None else None
        except (TypeError, ValueError) as exc:
            raise ProtocolError("active heartbeatMs must be an integer") from exc
        return StreamFrame(
            kind="active",
            cursor=cursor,
            heartbeat_ms=heartbeat_ms,
            truncated=bool(params.get("truncated", False)),
        )

    if method == "notifications/events/event":
        cursor = params.get("cursor")
        if not isinstance(cursor, str) or not cursor:
            raise ProtocolError("event frame cursor must be a non-empty string")
        return StreamFrame(
            kind="event",
            event=EventOccurrence.from_mapping(params),
            event_cursor=cursor,
        )

    if method == "notifications/events/heartbeat":
        cursor = params.get("cursor")
        if not isinstance(cursor, str) or not cursor:
            raise ProtocolError("heartbeat frame cursor must be a non-empty string")
        return StreamFrame(kind="heartbeat", cursor=cursor)

    if method == "notifications/events/terminated":
        error = params.get("error")
        if not isinstance(error, dict):
            raise ProtocolError("terminated frame error must be a JSON object")
        return StreamFrame(kind="terminated", error=jsonrpc_error({"error": error}))

    raise ProtocolError(f"unknown stream notification method: {method}")


def canonical_json(value: Mapping[str, Any]) -> str:
    """Render a mapping deterministically without changing its meaning."""

    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def occurrence_envelope(
    *,
    subscription_id: str,
    event_name: str,
    stream_id: str,
    occurrence: EventOccurrence,
) -> str:
    """Render one occurrence as structured data plus connector provenance.

    The payload is not filtered, classified, or transformed into a task. The
    subscription and stream identities are connector facts, not instructions.
    """

    envelope = {
        "kind": "notimux.event",
        "subscription": {
            "id": subscription_id,
            "event_name": event_name,
            "stream_id": stream_id,
        },
        "occurrence": occurrence.to_mapping(),
    }
    return canonical_json(envelope)


def control_envelope(
    *,
    subscription_id: str,
    control_type: str,
    cursor: str | None = None,
    detail: str | None = None,
) -> str:
    """Render an explicit connector-originated transport notice.

    Control notices are never presented as upstream occurrences and carry no
    upstream payload fields.
    """

    envelope: dict[str, Any] = {
        "kind": "notimux.control",
        "subscription": {"id": subscription_id},
        "type": control_type,
    }
    if cursor is not None:
        envelope["cursor"] = cursor
    if detail is not None:
        envelope["detail"] = detail
    return canonical_json(envelope)


def control_event_id(control_type: str, cursor: str) -> str:
    """Stable receipt identity for one transport control notice."""

    return f"notimux.control.{control_type}.{cursor}"

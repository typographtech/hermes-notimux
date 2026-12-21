"""Agent-facing tools for local notimux subscriptions.

The tools manage *local consumption* only: event source, explicit delivery
target, transport preference, and cursor retention. They do not create or
configure upstream notimux streams and they never inspect occurrence content.
"""

from __future__ import annotations

import json
from typing import Any

from . import protocol
from .adapter import active_adapters
from .state import StateError
from .targets import normalize_target


def _result(payload: dict[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True)


def _error(message: str, **extra: Any) -> str:
    payload = {"success": False, "error": message}
    payload.update(extra)
    return _result(payload)


def _adapter_for(kwargs: dict[str, Any]):
    adapters = active_adapters()
    if not adapters:
        return None, (
            "notimux platform is not connected; start the Hermes gateway with "
            "the platform enabled"
        )
    profile = str(kwargs.get("profile") or "").strip()
    if profile:
        matches = [
            adapter
            for adapter in adapters
            if str(getattr(adapter, "_owner_profile", "") or "") == profile
        ]
        if len(matches) == 1:
            return matches[0], None
        if not matches:
            return None, f"notimux is not connected for profile {profile}"
    if len(adapters) == 1:
        return adapters[0], None
    return None, "multiple notimux adapters are connected; pass an explicit profile"


SUBSCRIBE_SCHEMA = {
    "name": "notimux_subscribe",
    "description": (
        "Subscribe this Hermes profile to one notimux event stream and choose "
        "where occurrences are delivered. Targets are explicit and durable: "
        "an existing Hermes session, the session invoking this tool, or a "
        "dedicated notimux session."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "subscription_id": {
                "type": "string",
                "pattern": "^[a-z][a-z0-9_-]{0,63}$",
                "description": (
                    "Stable local subscription ID. Reusing an ID updates that "
                    "subscription while preserving its cursor unless reset_cursor "
                    "is true."
                ),
            },
            "stream_id": {
                "type": "string",
                "description": "notimux stream ID returned by create_stream",
            },
            "event_name": {
                "type": "string",
                "enum": sorted(protocol.EVENT_NAMES),
                "description": "notimux event catalog name",
                "default": protocol.EVENT_GENERIC,
            },
            "target_kind": {
                "type": "string",
                "enum": ["session", "current_session", "dedicated_session"],
                "description": (
                    "Explicit delivery target. current_session resolves once, to "
                    "the session invoking this tool."
                ),
            },
            "target": {
                "type": "string",
                "description": (
                    "Existing Hermes session_key for target_kind=session, or a "
                    "dedicated session label for target_kind=dedicated_session"
                ),
            },
            "transport": {
                "type": "string",
                "enum": ["auto", "stream", "poll"],
                "description": "Preferred local transport (default: adapter setting)",
            },
            "description": {
                "type": "string",
                "description": "Optional human/agent-readable subscription note",
            },
            "reset_cursor": {
                "type": "boolean",
                "description": "Discard this subscription's cursor and receipts",
                "default": False,
            },
        },
        "required": ["subscription_id", "stream_id", "target_kind"],
    },
}


UNSUBSCRIBE_SCHEMA = {
    "name": "notimux_unsubscribe",
    "description": (
        "Stop a local notimux subscription. Pause retains the row and cursor for "
        "a later resubscribe; remove deletes the row, cursor, and receipts."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "subscription_id": {"type": "string"},
            "action": {
                "type": "string",
                "enum": ["pause", "remove"],
                "default": "pause",
            },
        },
        "required": ["subscription_id"],
    },
}


LIST_SCHEMA = {
    "name": "notimux_list_subscriptions",
    "description": "List local notimux subscriptions, targets, status, and cursor state.",
    "parameters": {"type": "object", "properties": {}},
}


STATUS_SCHEMA = {
    "name": "notimux_status",
    "description": "Report notimux connection, transport, worker, and subscription status.",
    "parameters": {"type": "object", "properties": {}},
}


async def _notimux_subscribe(params: dict[str, Any], **kwargs: Any) -> str:
    adapter, adapter_error = _adapter_for(kwargs)
    if adapter is None:
        return _error(adapter_error or "notimux adapter unavailable")
    if adapter.state is None or adapter.supervisor is None:
        return _error("notimux adapter is not fully connected")

    subscription_id = str(params.get("subscription_id") or "").strip()
    stream_id = str(params.get("stream_id") or "").strip()
    target_kind = str(params.get("target_kind") or "").strip()
    target_ref = str(params.get("target") or "").strip()
    event_name = str(params.get("event_name") or protocol.EVENT_GENERIC).strip()
    transport = str(params.get("transport") or adapter.default_transport).strip().lower()
    description = params.get("description")
    if description is not None:
        description = str(description)
    reset_cursor = bool(params.get("reset_cursor", False))

    if event_name not in protocol.EVENT_NAMES:
        return _error(
            "event_name must be one of: " + ", ".join(sorted(protocol.EVENT_NAMES))
        )

    try:
        target = normalize_target(
            target_kind=target_kind,
            target_ref=target_ref,
            current_session_key=kwargs.get("session_key"),
        )
        record = adapter.state.upsert_subscription(
            subscription_id=subscription_id,
            event_name=event_name,
            stream_id=stream_id,
            target_kind=target.kind,
            target_ref=target.ref,
            transport=transport,
            description=description,
            reset_cursor=reset_cursor,
        )
    except StateError as exc:
        return _error(str(exc))

    if record.subscription_id not in {
        row.subscription_id for row in adapter.state.list_subscriptions()
    }:  # pragma: no cover - upsert always returns the row
        return _error("subscription was not persisted")

    if adapter.state.active_count() > adapter.max_subscriptions:
        # Roll back the row we just added rather than silently exceeding the cap.
        await adapter.supervisor.remove_subscription(record.subscription_id)
        return _error(
            "local subscription cap reached",
            limit=adapter.max_subscriptions,
        )

    await adapter.supervisor.reload_subscription(record)
    return _result(
        {
            "success": True,
            "subscription": record.to_mapping(),
            "note": (
                "A null cursor starts from now. Once an event is accepted by the "
                "target, restarts resume from the last accepted cursor."
            ),
        }
    )


async def _notimux_unsubscribe(params: dict[str, Any], **kwargs: Any) -> str:
    adapter, adapter_error = _adapter_for(kwargs)
    if adapter is None:
        return _error(adapter_error or "notimux adapter unavailable")
    if adapter.state is None or adapter.supervisor is None:
        return _error("notimux adapter is not fully connected")

    subscription_id = str(params.get("subscription_id") or "").strip()
    action = str(params.get("action") or "pause").strip().lower()
    if action not in {"pause", "remove"}:
        return _error("action must be pause or remove")

    if action == "pause":
        await adapter.supervisor.pause_subscription(subscription_id)
        return _result(
            {
                "success": True,
                "subscription_id": subscription_id,
                "action": "pause",
                "cursor_retained": True,
            }
        )

    removed = await adapter.supervisor.remove_subscription(subscription_id)
    if not removed:
        return _error(f"unknown subscription: {subscription_id}")
    return _result(
        {
            "success": True,
            "subscription_id": subscription_id,
            "action": "remove",
            "cursor_retained": False,
        }
    )


async def _notimux_list_subscriptions(params: dict[str, Any], **kwargs: Any) -> str:
    del params
    adapter, adapter_error = _adapter_for(kwargs)
    if adapter is None:
        return _error(adapter_error or "notimux adapter unavailable")
    if adapter.state is None:
        return _error("notimux adapter is not fully connected")
    records = [record.to_mapping() for record in adapter.state.list_subscriptions()]
    return _result({"success": True, "subscriptions": records})


async def _notimux_status(params: dict[str, Any], **kwargs: Any) -> str:
    del params
    adapter, adapter_error = _adapter_for(kwargs)
    if adapter is None:
        return _error(adapter_error or "notimux adapter unavailable")
    status = adapter.status()
    status["success"] = True
    if adapter.state is not None:
        status["records"] = [
            record.to_mapping() for record in adapter.state.list_subscriptions()
        ]
    return _result(status)


def register_tools(ctx: Any) -> None:
    """Register notimux subscription tools through the public plugin API."""

    ctx.register_tool(
        name="notimux_subscribe",
        toolset="notimux",
        schema=SUBSCRIBE_SCHEMA,
        handler=_notimux_subscribe,
    )
    ctx.register_tool(
        name="notimux_unsubscribe",
        toolset="notimux",
        schema=UNSUBSCRIBE_SCHEMA,
        handler=_notimux_unsubscribe,
    )
    ctx.register_tool(
        name="notimux_list_subscriptions",
        toolset="notimux",
        schema=LIST_SCHEMA,
        handler=_notimux_list_subscriptions,
    )
    ctx.register_tool(
        name="notimux_status",
        toolset="notimux",
        schema=STATUS_SCHEMA,
        handler=_notimux_status,
    )

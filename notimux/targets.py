"""Explicit delivery targets for notimux subscriptions.

The plugin is routing-neutral: every subscription names one target. Existing
Hermes sessions receive occurrences through the documented plugin injection
rail; dedicated sessions receive them through the normal platform-adapter
message path. The target layer never inspects occurrence content.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from .state import VALID_DEDICATED_REF, StateError

logger = logging.getLogger(__name__)

TARGET_SESSION = "session"
TARGET_CURRENT_SESSION = "current_session"
TARGET_DEDICATED_SESSION = "dedicated_session"
TARGET_KINDS = frozenset({TARGET_SESSION, TARGET_CURRENT_SESSION, TARGET_DEDICATED_SESSION})


class DeliveryResult(StrEnum):
    ACCEPTED = "accepted"
    RETRY = "retry"
    TERMINAL = "terminal"


@dataclass(frozen=True)
class DeliveryTarget:
    kind: str
    ref: str

    def to_mapping(self) -> dict[str, str]:
        return {"kind": self.kind, "ref": self.ref}


def normalize_target(
    *,
    target_kind: str,
    target_ref: str | None,
    current_session_key: str | None,
) -> DeliveryTarget:
    """Resolve an explicit target request into a durable concrete target.

    ``current_session`` is a creation-time shorthand only. It resolves to the
    session that created the subscription and is then stored as an ordinary
    session target; later calls from other sessions never redirect it.
    """

    kind = (target_kind or "").strip()
    if kind not in TARGET_KINDS:
        raise StateError(
            "target_kind must be one of: session, current_session, dedicated_session"
        )

    if kind == TARGET_CURRENT_SESSION:
        session_key = (current_session_key or "").strip()
        if not session_key:
            raise StateError(
                "current_session target requires a live session_key from Hermes"
            )
        return DeliveryTarget(kind=TARGET_SESSION, ref=session_key)

    ref = (target_ref or "").strip()
    if not ref:
        raise StateError(f"{kind} target requires a non-empty target value")
    if kind == TARGET_DEDICATED_SESSION and not VALID_DEDICATED_REF.fullmatch(ref):
        raise StateError(
            "dedicated session label must match ^[a-z][a-z0-9_-]{0,63}$"
        )
    return DeliveryTarget(kind=kind, ref=ref)


async def deliver_to_target(
    *,
    adapter: Any,
    plugin_ctx: Any,
    target: DeliveryTarget,
    text: str,
    message_id: str,
    raw_message: dict[str, Any],
) -> DeliveryResult:
    """Deliver one rendered envelope and return its admission result."""

    if target.kind == TARGET_SESSION:
        if plugin_ctx is None:
            return DeliveryResult.RETRY
        try:
            accepted = bool(
                plugin_ctx.inject_message(text, role="user", session_key=target.ref)
            )
        except Exception as exc:
            logger.warning(
                "notimux: session target %s delivery failed: %s",
                target.ref[:32],
                exc,
            )
            return DeliveryResult.RETRY
        return DeliveryResult.ACCEPTED if accepted else DeliveryResult.RETRY

    if target.kind == TARGET_DEDICATED_SESSION:
        if adapter is None:
            return DeliveryResult.RETRY
        try:
            source = adapter.build_source(
                chat_id=f"notimux:{target.ref}",
                chat_name=f"notimux/{target.ref}",
                chat_type="channel",
                user_id="notimux",
                user_name="Notimux",
            )
            # Imported lazily: this module must stay importable outside Hermes.
            from gateway.platforms.event import MessageEvent, MessageType

            event = MessageEvent(
                text=text,
                message_type=MessageType.TEXT,
                source=source,
                raw_message=raw_message,
                message_id=message_id,
                internal=True,
                allow_gateway_control=False,
            )
            await adapter.handle_message(event)
            accepted = getattr(event, "_gateway_accepted", False) is True
            return DeliveryResult.ACCEPTED if accepted else DeliveryResult.RETRY
        except Exception as exc:
            logger.warning(
                "notimux: dedicated target %s delivery failed: %s", target.ref, exc
            )
            return DeliveryResult.RETRY

    # Unreachable when targets are created through normalize_target.
    return DeliveryResult.TERMINAL
